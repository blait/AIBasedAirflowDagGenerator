"""LangGraph 기반 포팅 에이전트: 검증-진단-수리 루프 + human-in-the-loop.

그래프:
  generate → local_validate ─fail→ diagnose (LLM 로그 분석)
                │ok                 │ 고칠 수 있음        │ 사람만 아는 값
                ▼                   ▼                    ▼
             deploy → run_verify  repair (자동 수리)   ask_human (interrupt)
                │ok        │fail    │                    │ 답변
                ▼          └→ diagnose ←─ 재시도 ────────┘
             success
횟수 상한 없음. 단 같은 수정을 반복 제안하면(진전 없음) 사람에게 넘긴다.
근본 제약(give_up)이면 failure 레포트.
"""
from __future__ import annotations

import json
import re
from typing import Annotated, Any, Literal, TypedDict

from langchain_aws import ChatBedrockConverse
from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, StateGraph
from langgraph.types import Command, interrupt

from dag_generator import generate_dag
from validator import validate_dag_code

MODEL_ID = "global.anthropic.claude-sonnet-4-6"

_llm = None


def llm():
    global _llm
    if _llm is None:
        _llm = ChatBedrockConverse(model=MODEL_ID, region_name="us-east-1", temperature=0, max_tokens=4000)
    return _llm


class PortState(TypedDict, total=False):
    # 입력
    run_id: str
    job_name: str
    answers: dict            # 사람이 채운 값 (승인된 수정안이 병합됨)
    prefix: str
    do_deploy: bool          # False 면 local_validate 까지만
    trigger_run: bool
    # 진행 상태
    attempt: int
    dag_id: str
    code: str
    decisions: list
    stage: str               # 현재 단계 (UI 표시용)
    history: Annotated[list, lambda a, b: a + b]  # 시도 이력 (append)
    # 진단 결과
    diagnosis: dict          # {cause, fix_type: answers|code|human|give_up, patch, question}
    error: str
    # ask_human 라우팅 플래그
    _user_abort: bool
    _code_patched: bool
    # 루프 방지: 이미 시도한 수정안 시그니처 (같은 패치 반복 제안 시 사람에게 에스컬레이션)
    tried_patches: list
    # 결과
    outcome: Literal["success", "failure", ""]
    final_report: dict


def _hist(state: PortState, event: str, detail: Any = "") -> dict:
    return {"history": [{"attempt": state.get("attempt", 1), "event": event,
                         "detail": str(detail)[:1500]}]}


def _prog(config, percent: float, label: str):
    """세션에 진행률 보고 (UI 프로그레스 바). percent=-1 은 indeterminate. 콜백 없으면 무시."""
    cb = config["configurable"].get("progress")
    if cb:
        try:
            cb(-1 if percent == -1 else min(99, max(0, round(percent))), label)
        except Exception:
            pass


def _feed(config, kind: str, title: str, detail: str = ""):
    """실시간 활동 피드. kind: 'action'(수행 — 잘 보이게) | 'think'(생각 — 접을 수 있게)."""
    cb = config["configurable"].get("feed")
    if cb:
        try:
            cb(kind, title, str(detail)[:4000])
        except Exception:
            pass


# 단계별 진행률 구간: (시작%, 끝%) — do_deploy 여부에 따라 스케일이 다름
STAGE_SPAN = {
    True:  {"generate": (0, 8), "local_validate": (8, 20), "deploy": (20, 55),
            "run_verify": (55, 95), "diagnose": (None, None), "repair": (None, None)},
    False: {"generate": (0, 35), "local_validate": (35, 90)},
}


def _span(state: PortState, stage: str) -> tuple:
    return STAGE_SPAN[bool(state.get("do_deploy"))].get(stage) or (0, 0)


# ---------- nodes ----------

def node_generate(state: PortState, config) -> dict:
    a, b = _span(state, "generate")
    _prog(config, a, "DAG 코드 생성 중")
    attempt = state.get("attempt", 0) + 1
    _feed(config, "action", f"⚙️ DAG 코드 생성 (시도 {attempt})",
          f"job: {state['job_name']}\nanswers: {json.dumps(state.get('answers', {}), ensure_ascii=False)[:500]}")
    jobs = config["configurable"]["jobs"]
    job = jobs[state["job_name"]]
    g = generate_dag(job, state["answers"], state.get("prefix", ""))
    _prog(config, b, "DAG 코드 생성 완료")
    n_lines = g["code"].count("\n") + 1
    _feed(config, "action", f"✅ 생성 완료 — {g['dag_id']} ({n_lines}줄)",
          "변환 결정:\n" + ("\n".join(f"· {d}" for d in g["decisions"][:15]) or "(특이사항 없음)"))
    return {"stage": "generate", "dag_id": g["dag_id"], "code": g["code"],
            "decisions": g["decisions"], "attempt": attempt,
            **_hist(state, "generate", f"dag_id={g['dag_id']} attempt={attempt}")}


def node_local_validate(state: PortState, config) -> dict:
    a, b = _span(state, "local_validate")
    _prog(config, a, "로컬 Airflow 파싱 검증 중")
    _feed(config, "action", "🔍 로컬 Airflow 파싱 검증 (MWAA 동일 버전 2.11)")
    v = validate_dag_code(state["code"], f"{state['dag_id']}.py")
    _prog(config, b, "로컬 검증 완료")
    if v["ok"]:
        info = list(v["dags"].values())[0] if v.get("dags") else {}
        _feed(config, "action", "✅ 로컬 검증 통과",
              f"태스크 {info.get('tasks','?')}개 · 스케줄 {info.get('schedule','-')}")
        return {"stage": "local_validate", "error": "",
                **_hist(state, "local_validate", "ok")}
    err = json.dumps(v["import_errors"], ensure_ascii=False)[:1500]
    _feed(config, "action", "❌ 로컬 검증 실패", err)
    return {"stage": "local_validate", "error": f"local_validation: {err}",
            **_hist(state, "local_validate_fail", err)}


def node_deploy(state: PortState, config) -> dict:
    import mwaa_client as mc
    a, b = _span(state, "deploy")
    _prog(config, a, "MWAA 환경 확인 중")
    env = mc.env_status()
    if env["status"] != "AVAILABLE":
        return {"stage": "deploy", "error": f"deploy: MWAA {env['status']}",
                **_hist(state, "deploy_fail", f"MWAA {env['status']}")}
    _prog(config, a + 3, "S3 업로드 중")
    s3uri = mc.upload_dag(state["dag_id"], state["code"])
    _feed(config, "action", "📤 S3 업로드 완료", s3uri)
    _feed(config, "action", "⏳ MWAA DAG 등록 대기 (스케줄러 파싱, 보통 1~4분)")
    reg_timeout = 420
    reg = mc.wait_dag_registered(
        state["dag_id"], timeout_sec=reg_timeout,
        on_tick=lambda el: _prog(config, a + 5 + (b - a - 5) * el / reg_timeout,
                                 f"MWAA DAG 등록 대기 중 ({int(el)}초 경과)"))
    if not reg.get("registered"):
        _feed(config, "action", "❌ MWAA 등록 실패", reg.get("import_error", "")[:800])
        return {"stage": "deploy", "error": f"register: {reg.get('import_error', '')[:1200]}",
                **_hist(state, "register_fail", reg.get("import_error", ""))}
    _prog(config, b, "MWAA 등록 완료")
    _feed(config, "action", "✅ MWAA 에 DAG 등록됨", state["dag_id"])
    return {"stage": "deploy", "error": "", **_hist(state, "deploy", "registered")}


def node_run_verify(state: PortState, config) -> dict:
    import time as _time
    import mwaa_client as mc
    a, b = _span(state, "run_verify")
    _prog(config, a, "DAG 트리거 중")
    # DAG 재등록 직후엔 MWAA API 가 수 분간 트리거를 거부할 수 있음 → 최대 ~5분 재시도
    # (스케줄 소급 run 은 start_date 를 생성시점으로 두어 원천 차단 — dag_generator 참조)
    rid = None
    last_err = None
    for i in range(10):
        try:
            mc.unpause(state["dag_id"])
            rid = mc.trigger(state["dag_id"])
            break
        except Exception as e:
            last_err = e
            _prog(config, a, f"트리거 재시도 {i+1}/10 — DAG 등록 안정화 대기 (MWAA API 오류)")
            _time.sleep(30)
    if rid is None:
        return {"stage": "run_verify", "error": f"trigger: {str(last_err)[:600]}",
                **_hist(state, "trigger_fail", str(last_err))}

    RUN_TIMEOUT = 36000  # 10시간 — 상한일 뿐, run 이 끝나면 즉시 판정

    def tick(run_state, elapsed, done, total):
        mins = int(elapsed // 60)
        if total:
            # 태스크 완료 비율 기반 진행률 (경과시간 하한 제거 — 긴 run 에서 과대표시 방지)
            frac = done / total if total else 0
            _prog(config, a + (b - a) * frac,
                  f"실행 중 ({run_state}) — 태스크 {done}/{total} 완료 · {mins}분 경과")
        else:
            _prog(config, a, f"실행 대기 중 ({run_state}) · {mins}분 경과")

    _feed(config, "action", "▶️ DAG 트리거 — 실행 검증 시작", f"run_id: {rid} (대기 한도 10시간)")
    rr = mc.wait_run(state["dag_id"], rid, timeout_sec=RUN_TIMEOUT, on_tick=tick)
    if rr["state"] == "success":
        tasks_summary = "\n".join(f"· {t['task_id']}: {t['state']}" for t in rr.get("tasks", [])[:20])
        _feed(config, "action", "✅ 실행 성공 — 전체 태스크 완료", tasks_summary)
        return {"stage": "run_verify", "error": "", "final_report": {"run": rr},
                **_hist(state, "run_verify", "success")}
    if rr["state"] == "timeout":
        # 대기 한도 초과 — run 은 MWAA 에서 계속 돌고 있을 수 있음. 실패 진단이 아니라 정직하게 보고
        still = [t for t in rr.get("tasks", []) if t["state"] in ("running", "queued", "scheduled")]
        _feed(config, "action", "⏰ 실행 검증 대기 한도(10시간) 초과",
              f"run 은 MWAA 에서 계속 실행 중일 수 있습니다. 미완료 태스크 {len(still)}개\n"
              "Airflow UI 에서 직접 확인하세요.")
        return {"stage": "run_verify",
                "error": f"run: 대기 한도 초과 (MWAA 에서 계속 실행 중일 수 있음, run_id={rid})",
                "diagnosis": {"cause": "실행이 대기 한도(10시간) 내에 끝나지 않음 — 실패가 아니라 미완료. "
                                       "Airflow UI 에서 run 상태를 확인하세요.", "fix_type": "give_up"},
                **_hist(state, "run_timeout", f"run_id={rid}")}
    failed = [t for t in rr.get("tasks", []) if t["state"] not in ("success", "skipped", None)]
    _feed(config, "action", f"❌ 실행 {rr['state']} — 실패 태스크 {len(failed)}개",
          "\n".join(f"· {t['task_id']} ({t['state']})" for t in failed[:10]))
    # 실패 태스크 로그 수집 (진단용)
    _feed(config, "action", "📥 실패 태스크의 CloudWatch 실행 로그 수집",
          ", ".join(t["task_id"] for t in failed[:3]))
    logs = {}
    for t in failed[:3]:
        logs[t["task_id"]] = mc.task_log(state["dag_id"], rid, t["task_id"], t.get("try") or 1)
    return {"stage": "run_verify",
            "error": f"run: state={rr['state']} failed={[t['task_id'] for t in failed][:5]}",
            "diagnosis": {"_logs": logs},
            **_hist(state, "run_fail", {"failed": [t["task_id"] for t in failed], "state": rr["state"]})}


DIAGNOSE_PROMPT = """당신은 JOBPASS→Airflow(MWAA) 포팅 전문가입니다. 아래 실패를 진단하세요.

## 실패 정보
단계: {stage}
오류: {error}

## 현재 answers (사람이 채운 설정)
{answers}

## 생성된 DAG 코드 (일부)
{code}

## 실패 태스크 로그 (있으면)
{logs}

## 지시
JSON 만 출력하세요:
{{
 "cause": "근본 원인 한두 문장 (한국어)",
 "fix_type": "answers | code_patch | human | give_up",
 "patch": {{...answers 에 병합할 키/값...}} 또는 {{"old": "찾을 코드", "new": "바꿀 코드"}},
 "question": "fix_type=human 일 때 사람에게 물을 질문 (필요한 값 명시)",
 "options": [
   {{"label": "짧은 선택지 라벨", "description": "이 선택의 의미/영향 한 줄", "patch": {{...선택 시 answers 에 병합할 키/값...}}}}
 ],
 "confidence": 0.0~1.0
}}
- fix_type=human 이면 options 에 가장 가능성 높은 선택지 2~4개를 제시하라 (예: 등록되어 있을 법한
  conn_id 후보, simulate 모드로 전환 등). 각 patch 는 그 선택을 answers 에 반영하는 값이어야 한다.
  사람은 선택지 외에 자연어로 직접 답할 수도 있다.
- answers 수정으로 해결되면 fix_type=answers (예: 잘못된 conn_id, cron, 매핑)
- 생성 코드의 국소 수정으로 해결되면 fix_type=code_patch (old 는 코드에 실제 존재하는 문자열)
- 실 인프라 정보가 없어 사람만 아는 값이면 fix_type=human
- Airflow 로 표현 불가한 근본 제약이면 fix_type=give_up
- ModuleNotFoundError (airflow.providers.* 등 패키지 미설치)는 검증/실행 **환경** 문제다.
  코드 패치로 우회하지 말고 fix_type=give_up 으로 하고, cause 에 "환경에 XXX 패키지 설치 필요
  (pip install ...)" 를 명시하라. 이것이 레포트의 해결 가이드가 된다.
"""


def node_diagnose(state: PortState, config) -> dict:
    _prog(config, -1, "실패 진단 중 (LLM 로그 분석)")
    logs = (state.get("diagnosis") or {}).get("_logs", {})
    logs_txt = "\n\n".join(f"### {k}\n{v[-2500:]}" for k, v in logs.items()) or "(없음)"
    _feed(config, "think", "🧠 실패 원인 분석 시작",
          f"검토 자료: 오류 메시지 + 생성 코드 + 실패 태스크 로그 {len(logs)}건\n"
          f"오류: {state.get('error', '')[:400]}")
    if logs:
        for k, v in list(logs.items())[:3]:
            _feed(config, "think", f"🧠 로그 검토: {k}", v[-1500:])
    prompt = DIAGNOSE_PROMPT.format(
        stage=state.get("stage", "?"), error=state.get("error", "")[:1200],
        answers=json.dumps(state.get("answers", {}), ensure_ascii=False),
        code=state.get("code", "")[:4000], logs=logs_txt[:6000])
    try:
        out = llm().invoke(prompt).content
        if isinstance(out, list):
            out = "".join(c.get("text", "") for c in out if isinstance(c, dict))
        diag = None
        m = re.search(r"\{.*\}", out, re.S)
        if m:
            try:
                diag = json.loads(m.group(0))
            except json.JSONDecodeError:
                # 응답이 잘렸을 때: cause 필드만이라도 건져서 레포트에 남긴다
                cm = re.search(r'"cause"\s*:\s*"((?:[^"\\]|\\.)*)"', out)
                diag = {"cause": (cm.group(1) if cm else out[:400]),
                        "fix_type": "give_up",
                        "_note": "진단 JSON 파싱 실패 — cause 만 복구"}
        if diag is None:
            diag = {"cause": out[:400], "fix_type": "give_up"}
    except Exception as e:
        diag = {"cause": f"진단 LLM 호출 실패: {e}", "fix_type": "give_up"}
    ft = diag.get("fix_type", "?")
    ft_desc = {"answers": "설정값 수정으로 자동 수리 가능", "code_patch": "코드 국소 수정으로 자동 수리 가능",
               "human": "사람만 아는 값 필요 → 질문", "give_up": "근본 제약 → 실패 레포트"}.get(ft, ft)
    _feed(config, "think", f"🧠 진단 결론: {ft_desc}",
          f"원인: {diag.get('cause','')}\n"
          + (f"수정안: {json.dumps(diag.get('patch'), ensure_ascii=False)[:300]}" if diag.get("patch") else "")
          + (f"\n확신도: {diag.get('confidence')}" if diag.get("confidence") is not None else ""))
    return {"stage": "diagnose", "diagnosis": diag,
            **_hist(state, "diagnose", diag)}


def _patch_sig(diag: dict) -> str:
    """수정안의 동일성 비교용 시그니처."""
    return json.dumps({"ft": diag.get("fix_type"), "patch": diag.get("patch")},
                      ensure_ascii=False, sort_keys=True)


def node_repair(state: PortState, config) -> dict:
    """진단이 낸 수정안을 자동 적용. 같은 수정안 반복이면 적용하지 않음(라우팅이 사람에게 넘김)."""
    _prog(config, -1, "자동 수리 적용 중")
    diag = state.get("diagnosis", {})
    ft = diag.get("fix_type")
    tried = list(state.get("tried_patches") or [])
    tried.append(_patch_sig(diag))
    if ft == "answers":
        new_answers = {**state.get("answers", {}), **(diag.get("patch") or {})}
        _feed(config, "action", "🔧 자동 수리: 설정값 변경 후 재시도",
              json.dumps(diag.get("patch"), ensure_ascii=False)[:400])
        return {"stage": "repair", "answers": new_answers, "error": "",
                "tried_patches": tried, "_code_patched": False,
                **_hist(state, "repair_answers", diag.get("patch"))}
    if ft == "code_patch":
        p = diag.get("patch") or {}
        old, new = p.get("old", ""), p.get("new", "")
        if old and old in state.get("code", ""):
            _feed(config, "action", "🔧 자동 수리: DAG 코드 패치 후 재검증",
                  f"- {old[:150]}\n+ {new[:150]}")
            return {"stage": "repair", "code": state["code"].replace(old, new, 1), "error": "",
                    "tried_patches": tried, "_code_patched": True,
                    **_hist(state, "repair_code", f"{old[:80]} → {new[:80]}")}
        _feed(config, "think", "🧠 패치 대상 코드를 찾지 못함 → 전체 재생성으로 진행")
        return {"stage": "repair", "error": "", "tried_patches": tried, "_code_patched": False,
                **_hist(state, "repair_code_miss", "패치 대상 코드를 찾지 못해 재생성으로 진행")}
    return {"stage": "repair", "error": "", "tried_patches": tried, "_code_patched": False,
            **_hist(state, "repair_noop", ft)}


FREETEXT_PROMPT = """사람의 자연어 답변을 answers 에 병합할 JSON 으로 변환하라.

에이전트 질문: {q}
현재 answers: {answers}
answers 키 설명: schedule_cron(cron식), execution_mode(simulate|live),
agent_conn_map("HOST=conn_id,.."), db_conn_map("DB=conn_id,.."), trigger_dag_map("경로일부=dag_id,..")

사람 답변: {text}

JSON 객체만 출력 (answers 에 병합할 키/값). 기존 값을 유지해야 하는 키는 포함하지 마라.
변환할 수 없으면 {{}} 를 출력하라."""


def _freetext_to_patch(text: str, q: str, answers: dict) -> dict:
    try:
        out = llm().invoke(FREETEXT_PROMPT.format(
            q=q, answers=json.dumps(answers, ensure_ascii=False), text=text)).content
        if isinstance(out, list):
            out = "".join(c.get("text", "") for c in out if isinstance(c, dict))
        m = re.search(r"\{.*\}", out, re.S)
        return json.loads(m.group(0)) if m else {}
    except Exception:
        return {}


ASK_PROMPT = """당신은 JOBPASS→MWAA 포팅 에이전트입니다. 지금 사람에게 질문을 던지고 답변을
기다리는 중인데, 사람이 결정을 내리기 전에 당신에게 되물었습니다.
아래 컨텍스트를 바탕으로 한국어로 간결하고 구체적으로 답하세요.
- 특정 선택지를 추천할 근거가 있으면 추천과 이유를 명확히 밝히세요.
- 모르는 것은 모른다고 하고, 확인 방법을 알려주세요.
- 답변은 문단 1~2개, 필요시 짧은 목록.

## 에이전트가 던진 질문
{q}

## 실패 원인 진단
{cause}

## 제시한 선택지
{options}

## 현재 answers 설정
{answers}

## 마지막 오류
{error}

## MWAA 에 실제 등록된 Airflow Connections
{connections}

## 이전 문답
{chat}

## 사람의 질문
{user_q}
"""


def answer_user_question(user_q: str, question_ctx: dict, chat: list) -> str:
    """waiting_human 상태에서 사용자의 되묻는 질문에 즉답 (그래프는 계속 대기)."""
    # 실제 등록된 Connection 목록 조회 (선택에 실질적 도움)
    try:
        import mwaa_client as mc
        conns = mc._rest("/connections", query={"limit": "100"}).get("connections", [])
        conn_txt = "\n".join(f"- {c.get('connection_id')} ({c.get('conn_type')})" for c in conns) or "(없음)"
    except Exception as e:
        conn_txt = f"(조회 실패: {e})"
    chat_txt = "\n".join(f"[{m['role']}] {m['text']}" for m in chat[-6:]) or "(없음)"
    prompt = ASK_PROMPT.format(
        q=question_ctx.get("question", ""), cause=question_ctx.get("cause", ""),
        options=json.dumps(question_ctx.get("options", []), ensure_ascii=False),
        answers=json.dumps(question_ctx.get("current_answers", {}), ensure_ascii=False),
        error=question_ctx.get("error", "")[:1200],
        connections=conn_txt, chat=chat_txt, user_q=user_q)
    out = llm().invoke(prompt).content
    if isinstance(out, list):
        out = "".join(c.get("text", "") for c in out if isinstance(c, dict))
    return out.strip()


def node_ask_human(state: PortState, config) -> dict:
    diag = state.get("diagnosis", {})
    ft = diag.get("fix_type")
    q = diag.get("question") or "추가 정보가 필요합니다. answers 를 수정해 주세요."
    options = list(diag.get("options") or [])
    # 자동 수리가 진전 없이 같은 수정을 반복해 에스컬레이션된 경우: 수정안을 옵션으로 제시
    if ft in ("answers", "code_patch") and diag.get("patch"):
        q = diag.get("question") or (
            "같은 수정안이 반복 제안되어 자동 수리를 멈췄습니다. 어떻게 진행할까요?")
        options.insert(0, {"label": "✔ 에이전트 수정안으로 한 번 더 재시도",
                           "description": diag.get("cause", "")[:150],
                           "patch": diag["patch"] if ft == "answers" else {"_apply_code_patch": True}})
    if not any(o.get("label", "").startswith("중단") for o in options):
        options.append({"label": "중단 (실패 레포트 작성)",
                        "description": "재시도하지 않고 원인을 레포트로 남깁니다",
                        "patch": {"_abort": True}})
    _feed(config, "action", "🙋 사람에게 질문 — 답변 대기", q[:300])
    # interrupt: 웹 UI 가 객관식+자연어 질문을 보여주고, 사람이 답하면 resume
    human = interrupt({"question": q, "cause": diag.get("cause", ""),
                       "options": options, "current_answers": state.get("answers", {}),
                       "error": state.get("error", "")})
    patch, how = {}, "none"
    if isinstance(human, dict):
        if human.get("patch"):                # 객관식 선택 or JSON 직접 입력
            patch, how = human["patch"], "option"
        elif human.get("free_text"):          # 자연어 → LLM 변환
            _prog(config, -1, "자연어 답변 해석 중")
            _feed(config, "think", "🧠 자연어 답변 해석", human["free_text"][:300])
            patch = _freetext_to_patch(human["free_text"], q, state.get("answers", {}))
            how = f"free_text: {human['free_text'][:120]}"
    # 특수 선택 처리 (라우팅 플래그는 매번 명시적으로 리셋)
    if patch.get("_abort"):
        return {"stage": "ask_human", "error": state.get("error", "사용자 중단"),
                "diagnosis": {**diag, "fix_type": "give_up"},
                "_user_abort": True, "_code_patched": False,
                **_hist(state, "human_abort", "사용자가 중단 선택")}
    if patch.get("_apply_code_patch"):
        p = diag.get("patch") or {}
        old, new = p.get("old", ""), p.get("new", "")
        code = state.get("code", "")
        if old and old in code:
            return {"stage": "ask_human", "code": code.replace(old, new, 1), "error": "",
                    "_user_abort": False, "_code_patched": True,
                    **_hist(state, "human_approved_code_patch", f"{old[:80]} → {new[:80]}")}
        return {"stage": "ask_human", "error": "",
                "_user_abort": False, "_code_patched": False,
                **_hist(state, "code_patch_miss", "패치 대상 미발견 → 재생성")}
    _feed(config, "action", "💬 사람 답변 접수 — 반영 후 재시도",
          json.dumps(patch, ensure_ascii=False)[:300])
    new_answers = {**state.get("answers", {}), **patch}
    return {"stage": "ask_human", "answers": new_answers, "error": "",
            "_user_abort": False, "_code_patched": False,
            **_hist(state, "human_answered", {"how": how, "patch": patch})}


def node_success(state: PortState, config) -> dict:
    _prog(config, 99, "완료 처리 중")
    _feed(config, "action", "🎉 포팅 성공", f"dag_id: {state.get('dag_id','')} · 시도 {state.get('attempt',1)}회")
    return {"outcome": "success", "stage": "done", **_hist(state, "success")}


def node_failure(state: PortState, config) -> dict:
    _prog(config, 99, "실패 레포트 작성 중")
    _feed(config, "action", "📝 실패 확정 — 사유 레포트 작성",
          (state.get("diagnosis") or {}).get("cause", state.get("error", ""))[:400])
    return {"outcome": "failure", "stage": "done", **_hist(state, "failure", state.get("error", ""))}


# ---------- edges ----------

def after_local_validate(state: PortState) -> str:
    if state.get("error"):
        return "diagnose"
    return "deploy" if state.get("do_deploy") else "success"


def after_deploy(state: PortState) -> str:
    if state.get("error"):
        return "diagnose"
    return "run_verify" if state.get("trigger_run") else "success"


def after_run_verify(state: PortState) -> str:
    if not state.get("error"):
        return "success"
    # 대기 한도 초과는 실패 원인 분석 대상이 아님 — 미완료로 정직하게 레포트
    if "대기 한도 초과" in state.get("error", ""):
        return "failure"
    return "diagnose"


def after_diagnose(state: PortState) -> str:
    diag = state.get("diagnosis") or {}
    ft = diag.get("fix_type")
    if ft == "give_up":
        return "failure"
    if ft == "human":
        return "ask_human"
    # 자동 수리 가능(answers/code_patch) — 단 같은 수정안을 이미 시도했다면
    # 진전이 없는 것이므로 사람에게 에스컬레이션 (횟수 상한 대신 진전 검사)
    if _patch_sig(diag) in (state.get("tried_patches") or []):
        return "ask_human"
    return "repair"


def after_repair(state: PortState) -> str:
    # 코드 패치 성공 시 재생성 없이 바로 검증, 그 외엔 재생성
    return "local_validate" if state.get("_code_patched") else "generate"


def after_ask_human(state: PortState) -> str:
    if state.get("_user_abort"):
        return "failure"
    if state.get("_code_patched"):
        return "local_validate"  # 승인된 코드 패치는 재생성 없이 바로 검증
    return "generate"


def _safe(fn):
    """노드 예외를 그래프 종료가 아니라 error 상태로 변환 → diagnose 루프로 흘림."""
    def wrapper(state, config):
        try:
            return fn(state, config)
        except Exception as e:
            import traceback as tb
            return {"stage": fn.__name__.replace("node_", ""),
                    "error": f"{fn.__name__}: {str(e)[:600]}",
                    **_hist(state, "node_exception", tb.format_exc()[-800:])}
    return wrapper


def build_graph():
    g = StateGraph(PortState)
    g.add_node("generate", _safe(node_generate))
    g.add_node("local_validate", _safe(node_local_validate))
    g.add_node("deploy", _safe(node_deploy))
    g.add_node("run_verify", _safe(node_run_verify))
    g.add_node("diagnose", node_diagnose)
    g.add_node("repair", node_repair)
    g.add_node("ask_human", node_ask_human)
    g.add_node("success", node_success)
    g.add_node("failure", node_failure)

    g.set_entry_point("generate")
    g.add_edge("generate", "local_validate")
    g.add_conditional_edges("local_validate", after_local_validate,
                            {"diagnose": "diagnose", "deploy": "deploy", "success": "success"})
    g.add_conditional_edges("deploy", after_deploy,
                            {"diagnose": "diagnose", "run_verify": "run_verify", "success": "success"})
    g.add_conditional_edges("run_verify", after_run_verify,
                            {"diagnose": "diagnose", "success": "success", "failure": "failure"})
    g.add_conditional_edges("diagnose", after_diagnose,
                            {"repair": "repair", "ask_human": "ask_human", "failure": "failure"})
    g.add_conditional_edges("repair", after_repair,
                            {"generate": "generate", "local_validate": "local_validate"})
    g.add_conditional_edges("ask_human", after_ask_human,
                            {"generate": "generate", "local_validate": "local_validate",
                             "failure": "failure"})
    g.add_edge("success", END)
    g.add_edge("failure", END)
    return g


CHECKPOINTER = MemorySaver()
GRAPH = build_graph().compile(checkpointer=CHECKPOINTER)
