"""전 job MWAA 일괄 배포+실행 검증: 업로드 전체 → 등록 폴링 → 트리거 → 결과 수집 → 레포트."""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE / "app"))

from jobpass_parser import parse_excel
from analyzer import analyze_job
from dag_generator import generate_dag
import mwaa_client as mc
import reporter

jobs = parse_excel(BASE / "JOBPASS_샘플_백업.xlsx")
gen = {}
for job in jobs:
    a = analyze_job(job)
    answers = {q["key"]: q.get("default", "") for q in a["questions"]}
    g = generate_dag(job, answers)
    gen[g["dag_id"]] = {"job": job.name, "g": g, "a": a}
    mc.upload_dag(g["dag_id"], g["code"])
    print(f"uploaded {g['dag_id']}")

# 등록 폴링 (전체, 최대 10분)
pending = set(gen)
deadline = time.time() + 600
reg_fail = {}
while pending and time.time() < deadline:
    time.sleep(20)
    for dag_id in list(pending):
        try:
            r = mc._rest(f"/dags/{dag_id}")
            if r.get("dag_id") == dag_id:
                pending.discard(dag_id)
                print(f"registered {dag_id}")
        except Exception:
            pass
# import error 확인
try:
    errs = mc._rest("/importErrors").get("import_errors", [])
except Exception:
    errs = []
for e in errs:
    fn = e.get("filename") or ""
    for dag_id in gen:
        if dag_id in fn:
            reg_fail[dag_id] = e.get("stack_trace", "")[:1500]
            pending.discard(dag_id)
for dag_id in pending:
    reg_fail.setdefault(dag_id, "등록 타임아웃(10분)")

# 트리거
runs = {}
for dag_id in gen:
    if dag_id in reg_fail:
        continue
    mc.unpause(dag_id)
    run_id = mc.trigger(dag_id)
    runs[dag_id] = run_id
    print(f"triggered {dag_id} run={run_id}")

# 실행 결과 폴링 (최대 25분)
deadline = time.time() + 1500
states = {}
while runs and time.time() < deadline:
    time.sleep(30)
    for dag_id, run_id in list(runs.items()):
        st = mc.run_status(dag_id, run_id)
        if st.get("state") in ("success", "failed"):
            states[dag_id] = {**st, "tasks": mc.task_states(dag_id, run_id)}
            del runs[dag_id]
            print(f"finished {dag_id} → {st['state']}")
for dag_id, run_id in runs.items():
    states[dag_id] = {"state": "timeout", "tasks": mc.task_states(dag_id, run_id)}

# 레포트
summary = []
for dag_id, info in gen.items():
    job_name, g, a = info["job"], info["g"], info["a"]
    if dag_id in reg_fail:
        reporter.write_report("failure", job_name, dag_id, {
            "stage": "mwaa_register", "reason": reg_fail[dag_id],
            "decisions": g["decisions"], "warnings": a["warnings"]}, use_llm=False)
        summary.append({"dag_id": dag_id, "result": "REGISTER_FAIL"})
        continue
    st = states.get(dag_id, {"state": "?"})
    if st["state"] == "success":
        reporter.write_report("success", job_name, dag_id, {
            "stage": "mwaa_run_verified", "run": st,
            "decisions": g["decisions"], "warnings": a["warnings"]}, use_llm=False)
        summary.append({"dag_id": dag_id, "result": "SUCCESS"})
    else:
        failed = [t for t in st.get("tasks", []) if t["state"] not in ("success", "skipped", None)]
        reporter.write_report("failure", job_name, dag_id, {
            "stage": "mwaa_run", "reason": f"state={st['state']}", "failed_tasks": failed,
            "decisions": g["decisions"], "warnings": a["warnings"]}, use_llm=False)
        summary.append({"dag_id": dag_id, "result": st["state"].upper(), "failed_tasks": [t["task_id"] for t in failed][:8]})

print("\n=== RESULT ===")
for s in summary:
    print(json.dumps(s, ensure_ascii=False))
ok = sum(1 for s in summary if s["result"] == "SUCCESS")
print(f"{ok}/{len(summary)} SUCCESS")
