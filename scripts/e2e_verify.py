"""전 job E2E 검증 루프: 분석→질문 기본값→생성→로컬검증→MWAA 배포→실행→레포트.

사용: .venv/bin/python scripts/e2e_verify.py [--deploy]
--deploy 없으면 로컬 검증까지만.
"""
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
from validator import validate_dag_code
import reporter

DEPLOY = "--deploy" in sys.argv

jobs = parse_excel(BASE / "JOBPASS_샘플_백업.xlsx")
results = []

for job in jobs:
    a = analyze_job(job)
    answers = {q["key"]: q.get("default", "") for q in a["questions"]}
    g = generate_dag(job, answers)
    dag_id = g["dag_id"]
    (BASE / "generated_dags" / f"{dag_id}.py").write_text(g["code"], encoding="utf-8")

    v = validate_dag_code(g["code"], f"{dag_id}.py")
    row = {"job": job.name, "dag_id": dag_id, "local_valid": v["ok"]}
    if not v["ok"]:
        row["error"] = json.dumps(v["import_errors"], ensure_ascii=False)[:500]
        reporter.write_report("failure", job.name, dag_id, {
            "stage": "local_validation", "reason": row["error"], "decisions": g["decisions"]}, use_llm=False)
        results.append(row)
        continue

    if DEPLOY:
        import mwaa_client as mc
        env = mc.env_status()
        if env["status"] != "AVAILABLE":
            row["deploy"] = f"MWAA {env['status']}"
            results.append(row)
            continue
        mc.upload_dag(dag_id, g["code"])
        reg = mc.wait_dag_registered(dag_id, timeout_sec=420)
        if not reg.get("registered"):
            row["deploy"] = "register_failed"
            row["error"] = reg.get("import_error", "")[:500]
            reporter.write_report("failure", job.name, dag_id, {
                "stage": "mwaa_register", "reason": row["error"], "decisions": g["decisions"]}, use_llm=False)
            results.append(row)
            continue
        mc.unpause(dag_id)
        run_id = mc.trigger(dag_id)
        rr = mc.wait_run(dag_id, run_id, timeout_sec=1200)
        row["run_state"] = rr["state"]
        if rr["state"] == "success":
            reporter.write_report("success", job.name, dag_id, {
                "stage": "run_verified", "run": rr, "decisions": g["decisions"],
                "warnings": a["warnings"]}, use_llm=False)
        else:
            failed = [t for t in rr.get("tasks", []) if t["state"] not in ("success", "skipped", None)]
            row["failed_tasks"] = failed[:10]
            reporter.write_report("failure", job.name, dag_id, {
                "stage": "mwaa_run", "reason": f"run state={rr['state']}", "failed_tasks": failed,
                "decisions": g["decisions"]}, use_llm=False)
    results.append(row)
    print(json.dumps(row, ensure_ascii=False))

ok = sum(1 for r in results if r.get("local_valid") and r.get("run_state", "success") == "success")
print(f"\n=== {ok}/{len(results)} 통과 ===")
Path(BASE / "reports" / "_last_e2e.json").write_text(json.dumps(results, ensure_ascii=False, indent=1))
