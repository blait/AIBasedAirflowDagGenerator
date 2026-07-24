"""JOBPASS → MWAA DAG 포팅 에이전트 웹 시스템 (FastAPI).

업로드(run) 단위 워크플로우:
  엑셀 업로드 → run 생성 → job 분석/질문 → DAG 생성(변환 매핑 확인) → S3 배포(+실행 검증) → 레포트
run 별로 uploads/<run_id>/ 에 원본·생성 DAG·상태를 보관, dag_id 에 run prefix 를 부여해 MWAA 에서도 구분.
"""
from __future__ import annotations

import json
import re
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path

from fastapi import FastAPI, HTTPException, UploadFile, File
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))

from jobpass_parser import parse_excel
from analyzer import analyze_job, dag_id_for
import reporter

BASE = Path(__file__).resolve().parent.parent
UPLOADS = BASE / "uploads"
UPLOADS.mkdir(exist_ok=True)

app = FastAPI(title="JOBPASS → MWAA Porting Agent")

_RUNS_CACHE: dict[str, dict] = {}  # run_id → {jobs: {name: Job}, meta}


def _run_dir(run_id: str) -> Path:
    p = UPLOADS / run_id
    if not p.exists():
        raise HTTPException(404, f"run {run_id} not found")
    return p


def _run_meta(run_id: str) -> dict:
    return json.loads((_run_dir(run_id) / "meta.json").read_text(encoding="utf-8"))


def _save_meta(run_id: str, meta: dict):
    (_run_dir(run_id) / "meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=1), encoding="utf-8")


def _jobs_of(run_id: str) -> dict:
    if run_id not in _RUNS_CACHE:
        d = _run_dir(run_id)
        meta = _run_meta(run_id)
        jobs = parse_excel(d / meta["excel"])
        _RUNS_CACHE[run_id] = {j.name: j for j in jobs}
    return _RUNS_CACHE[run_id]


# ---------- 마이그레이션: 기존 단일-엑셀 상태를 run 0 으로 노출 ----------
def _bootstrap_legacy():
    legacy = BASE / "JOBPASS_샘플_백업.xlsx"
    run_id = "r0legacy"
    d = UPLOADS / run_id
    if legacy.exists() and not d.exists():
        d.mkdir()
        import shutil
        shutil.copy(legacy, d / legacy.name)
        (d / "meta.json").write_text(json.dumps({
            "run_id": run_id, "excel": legacy.name, "label": "초기 샘플 (JOBPASS_샘플_백업.xlsx)",
            "created_at": "2026-07-20T19:39:00", "prefix": "",  # 기존 dag_id 유지 위해 prefix 없음
        }, ensure_ascii=False, indent=1), encoding="utf-8")


_bootstrap_legacy()


# ---------- Runs ----------
@app.post("/api/runs")
async def create_run(file: UploadFile = File(...), label: str = ""):
    if not file.filename or not re.search(r"\.(xlsx|xlsm)$", file.filename, re.I):
        raise HTTPException(400, "xlsx 파일만 업로드 가능합니다")
    run_id = datetime.now().strftime("r%m%d%H%M%S")
    d = UPLOADS / run_id
    d.mkdir()
    dest = d / Path(file.filename).name
    dest.write_bytes(await file.read())
    try:
        jobs = parse_excel(dest)
    except Exception as e:
        import shutil
        shutil.rmtree(d)
        raise HTTPException(400, f"엑셀 파싱 실패: {e}")
    if not jobs:
        import shutil
        shutil.rmtree(d)
        raise HTTPException(400, "JOB 행을 찾지 못했습니다. JOBPASS 백업 형식(gubun/parent_dir/... 헤더)인지 확인하세요")
    meta = {"run_id": run_id, "excel": dest.name, "label": label or dest.name,
            "created_at": datetime.now().isoformat(timespec="seconds"), "prefix": run_id}
    _save_meta(run_id, meta)
    _RUNS_CACHE.pop(run_id, None)
    return {"run_id": run_id, "jobs": len(jobs)}


@app.get("/api/runs")
def list_runs():
    out = []
    for d in sorted(UPLOADS.iterdir(), reverse=True):
        mf = d / "meta.json"
        if not mf.exists():
            continue
        meta = json.loads(mf.read_text(encoding="utf-8"))
        try:
            jobs = _jobs_of(meta["run_id"])
        except Exception:
            jobs = {}
        reps = reporter.list_reports(run_id=meta["run_id"])
        by_dag: dict[str, str] = {}
        for r in reversed(reps):
            if r.get("dag_id"):
                by_dag[r["dag_id"]] = r["kind"]
        n_success = sum(1 for k in by_dag.values() if k == "success")
        out.append({**meta, "jobs": len(jobs),
                    "ported_success": n_success,
                    "ported_failure": sum(1 for k in by_dag.values() if k == "failure")})
    return out


@app.get("/api/runs/{run_id}/jobs")
def run_jobs(run_id: str):
    meta = _run_meta(run_id)
    prefix = meta.get("prefix", "")
    jobs = _jobs_of(run_id)
    latest: dict[str, dict] = {}
    for r in reversed(reporter.list_reports(run_id=run_id)):
        if r.get("dag_id"):
            latest[r["dag_id"]] = r
    out = []
    for j in jobs.values():
        dag_id = dag_id_for(j, prefix)
        rep = latest.get(dag_id)
        out.append({"name": j.name, "path": j.path, "tasks": len(j.tasks), "active": j.active,
                    "types": sorted({t.task_type for t in j.tasks}), "dag_id": dag_id,
                    "port_status": rep["kind"] if rep else None,
                    "port_time": rep["created_at"] if rep else None,
                    "port_report": rep["file"] if rep else None})
    return {"meta": meta, "jobs": out}


@app.get("/api/runs/{run_id}/jobs/{job_name}/analysis")
def run_job_analysis(run_id: str, job_name: str):
    meta = _run_meta(run_id)
    job = _jobs_of(run_id).get(job_name)
    if not job:
        raise HTTPException(404, "job not found")
    return analyze_job(job, meta.get("prefix", ""))


@app.get("/api/runs/{run_id}/jobs/{job_name}/mapping")
def run_job_mapping(run_id: str, job_name: str):
    """엑셀 원본 태스크 ↔ DAG 태스크 변환 매핑 (변환 확인 UI용)."""
    meta = _run_meta(run_id)
    job = _jobs_of(run_id).get(job_name)
    if not job:
        raise HTTPException(404, "job not found")
    a = analyze_job(job, meta.get("prefix", ""))
    plan_by_name = {p["task_name"]: p for p in a["task_plan"]}
    rows = []
    for t in job.tasks:
        p = plan_by_name.get(t.task_name, {})
        src = {k: v for k, v in t.raw.items() if v and k not in ("gubun", "parent_dir", "name")}
        rows.append({
            "task_name": t.task_name, "task_type": t.task_type,
            "task_id": p.get("task_id"), "mapping": p.get("mapping"),
            "issues": p.get("issues", []),
            "relations": t.relations,
            "source_fields": src,
        })
    return {"dag_id": a["dag_id"], "schedule": a["schedule"], "warnings": a["warnings"], "tasks": rows}


# 미리보기도 배포도 전부 LangGraph 그래프를 탄다 — do_deploy 플래그만 다르다.


# ---------- LangGraph 포팅 에이전트 (배포는 전부 이 그래프를 탄다) ----------
AGENT_SESSIONS: dict[str, dict] = {}  # session_id → {status, stage, history, question, ...}


class AgentReq(BaseModel):
    job_name: str
    answers: dict
    do_deploy: bool = True
    trigger_run: bool = True


class AgentResumeReq(BaseModel):
    # 객관식 선택: patch (answers 병합값) / 자연어: free_text (LLM 이 해석)
    patch: dict | None = None
    free_text: str | None = None


def _agent_worker(session_id: str, run_id: str, init: dict | None, resume_value: dict | None):
    """LangGraph 를 interrupt 까지(또는 끝까지) 실행. interrupt 시 질문을 세션에 기록."""
    sess = AGENT_SESSIONS[session_id]
    from langgraph.types import Command
    import porting_agent as pa
    try:
        def on_progress(percent, label):
            sess.update(progress=percent, progress_label=label)
        def on_feed(kind, title, detail):
            feed = sess.setdefault("feed", [])
            feed.append({"seq": len(feed), "kind": kind, "title": title, "detail": detail,
                         "ts": time.strftime("%H:%M:%S")})
        cfg = {"configurable": {"thread_id": session_id, "jobs": _jobs_of(run_id),
                                "progress": on_progress, "feed": on_feed}}
        stream_input = Command(resume=resume_value) if resume_value is not None else init
        for ev in pa.GRAPH.stream(stream_input, cfg, stream_mode="values"):
            sess.update(stage=ev.get("stage", sess.get("stage")),
                        attempt=ev.get("attempt", sess.get("attempt", 1)),
                        history=ev.get("history", sess.get("history", [])),
                        dag_id=ev.get("dag_id", sess.get("dag_id")),
                        code=ev.get("code", sess.get("code")),
                        decisions=ev.get("decisions", sess.get("decisions", [])),
                        outcome=ev.get("outcome", ""))
            last_state = ev
        # interrupt 여부 확인
        snap = pa.GRAPH.get_state(cfg)
        if snap.next and any(t.interrupts for t in snap.tasks):
            iv = next(i.value for t in snap.tasks for i in t.interrupts)
            sess.update(status="waiting_human", question=iv,
                        progress=-1, progress_label="사람 답변 대기 중")
            return
        # 종료 → 생성 코드 보관 + 레포트 (미리보기(preview)는 레포트 생략)
        outcome = last_state.get("outcome") or "failure"
        job_name = last_state["job_name"]
        if last_state.get("dag_id") and last_state.get("code"):
            gen_dir = UPLOADS / run_id / "generated"
            gen_dir.mkdir(exist_ok=True)
            (gen_dir / f"{last_state['dag_id']}.py").write_text(last_state["code"], encoding="utf-8")
        if not last_state.get("do_deploy"):
            sess.update(status="done", outcome=outcome, report=None, progress=100, progress_label="완료")
            return
        payload = {
            "stage": "agent_loop", "run_id": run_id,
            "attempts": last_state.get("attempt", 1),
            "history": last_state.get("history", []),
            "decisions": last_state.get("decisions", []),
            "answers": last_state.get("answers", {}),
        }
        if outcome == "failure":
            diag = last_state.get("diagnosis", {})
            payload["reason"] = last_state.get("error", "")
            payload["root_cause"] = diag.get("cause", "")
        else:
            payload["run"] = (last_state.get("final_report") or {}).get("run")
        rep = reporter.write_report(outcome, job_name, last_state.get("dag_id", "?"), payload)
        sess.update(status="done", outcome=outcome, report=rep["file"], progress=100, progress_label="완료")
    except Exception as e:
        import traceback as tb
        sess.update(status="error", error=str(e)[:800], trace=tb.format_exc()[-1000:])


@app.post("/api/runs/{run_id}/agent")
def agent_start(run_id: str, req: AgentReq):
    meta = _run_meta(run_id)
    if req.job_name not in _jobs_of(run_id):
        raise HTTPException(404, "job not found")
    # 같은 job 에 진행 중(사람 대기 포함) 세션이 있으면 중복 실행 차단
    for sid, s in AGENT_SESSIONS.items():
        if (s.get("run_id") == run_id and s.get("job_name") == req.job_name
                and s.get("status") in ("running", "waiting_human")):
            raise HTTPException(409, f"이 job 은 이미 진행 중입니다 (세션 {sid}, 상태 {s['status']}). "
                                     "완료를 기다리거나 질문에 답한 뒤 다시 시도하세요.")
    session_id = uuid.uuid4().hex[:10]
    AGENT_SESSIONS[session_id] = {"status": "running", "run_id": run_id, "job_name": req.job_name,
                                  "stage": "start", "attempt": 0, "history": [], "question": None,
                                  "outcome": "", "report": None, "dag_id": None,
                                  "code": None, "decisions": [], "preview": not req.do_deploy,
                                  "progress": 0, "progress_label": "대기 중", "feed": []}
    init = {"run_id": run_id, "job_name": req.job_name, "answers": req.answers,
            "prefix": meta.get("prefix", ""), "do_deploy": req.do_deploy,
            "trigger_run": req.trigger_run, "attempt": 0, "history": []}
    threading.Thread(target=_agent_worker, args=(session_id, run_id, init, None), daemon=True).start()
    return {"session_id": session_id}


@app.post("/api/agent/{session_id}/resume")
def agent_resume(session_id: str, req: AgentResumeReq):
    sess = AGENT_SESSIONS.get(session_id)
    if not sess:
        raise HTTPException(404)
    if sess.get("status") != "waiting_human":
        raise HTTPException(400, "사람 입력 대기 상태가 아닙니다")
    sess.update(status="running", question=None)
    resume_value = {"patch": req.patch, "free_text": req.free_text}
    threading.Thread(target=_agent_worker,
                     args=(session_id, sess["run_id"], None, resume_value), daemon=True).start()
    return {"ok": True}


@app.get("/api/agent/{session_id}")
def agent_status(session_id: str):
    sess = AGENT_SESSIONS.get(session_id)
    if not sess:
        raise HTTPException(404)
    return sess


@app.get("/api/runs/{run_id}/jobs/{job_name}/session")
def job_latest_session(run_id: str, job_name: str):
    """해당 job 의 가장 최근 에이전트 세션 — 페이지 재진입 시 피드/상태 복원용."""
    latest = None
    for sid, s in AGENT_SESSIONS.items():
        if s.get("run_id") == run_id and s.get("job_name") == job_name:
            latest = sid  # dict 는 삽입순 유지 → 마지막 매치가 최신
    return {"session_id": latest}


class AgentAskReq(BaseModel):
    text: str  # 사용자가 에이전트에게 되묻는 질문


@app.post("/api/agent/{session_id}/ask")
def agent_ask(session_id: str, req: AgentAskReq):
    """waiting_human 상태에서 사용자의 질문에 즉답. 그래프는 계속 답변 대기 상태 유지."""
    sess = AGENT_SESSIONS.get(session_id)
    if not sess:
        raise HTTPException(404)
    if sess.get("status") != "waiting_human":
        raise HTTPException(400, "사람 입력 대기 상태가 아닙니다")
    import porting_agent as pa
    chat = sess.setdefault("chat", [])
    chat.append({"role": "user", "text": req.text})
    answer = pa.answer_user_question(req.text, sess.get("question") or {}, chat)
    chat.append({"role": "agent", "text": answer})
    return {"answer": answer, "chat": chat}


# ---------- 공통 ----------
_ENV_CACHE = {"t": 0.0, "v": None}


@app.get("/api/env")
def api_env():
    if time.time() - _ENV_CACHE["t"] < 30 and _ENV_CACHE["v"]:
        return _ENV_CACHE["v"]
    try:
        import mwaa_client as mc
        v = mc.env_status()
    except Exception as e:
        v = {"status": "ERROR", "error": str(e)}
    _ENV_CACHE.update(t=time.time(), v=v)
    return v


@app.get("/api/mwaa-login")
def api_mwaa_login():
    try:
        import mwaa_client as mc
        return {"url": mc.web_login_url()}
    except Exception as e:
        raise HTTPException(500, f"로그인 토큰 생성 실패: {e}")


@app.get("/api/reports")
def api_reports(run_id: str | None = None):
    return reporter.list_reports(run_id=run_id)


@app.get("/api/reports/{fname}")
def api_report(fname: str):
    try:
        return reporter.get_report(fname)
    except FileNotFoundError:
        raise HTTPException(404)


@app.get("/", response_class=HTMLResponse)
def index():
    return (Path(__file__).parent / "ui.html").read_text(encoding="utf-8")
