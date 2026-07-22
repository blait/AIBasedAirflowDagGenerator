"""생성된 DAG 파일을 로컬 Airflow(2.11, MWAA 동일 버전)로 파싱 검증."""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from pathlib import Path

VENV_PY = Path(__file__).resolve().parent.parent / ".venv" / "bin" / "python"
AIRFLOW_HOME = Path(__file__).resolve().parent.parent / ".airflow_home"

CHECK_SNIPPET = """
import sys, json, warnings
warnings.filterwarnings("ignore")
from airflow.models.dagbag import DagBag
bag = DagBag(dag_folder=sys.argv[1], include_examples=False)
errs = {k: str(v)[:2000] for k, v in bag.import_errors.items()}
dags = {}
for dag_id, dag in bag.dags.items():
    try:
        dag.validate()
        cycle_err = None
    except Exception as e:
        cycle_err = str(e)[:500]
    dags[dag_id] = {
        "tasks": len(dag.tasks),
        "schedule": str(dag.schedule_interval),
        "validate_error": cycle_err,
    }
print(json.dumps({"import_errors": errs, "dags": dags}, ensure_ascii=False))
"""


def validate_dag_code(code: str, filename: str = "dag_under_test.py") -> dict:
    """returns {ok, import_errors, dags, stderr}"""
    import json as _json
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / filename
        p.write_text(code, encoding="utf-8")
        env = dict(os.environ)
        env["AIRFLOW_HOME"] = str(AIRFLOW_HOME)
        env["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
        env["AIRFLOW__LOGGING__LOGGING_LEVEL"] = "ERROR"
        proc = subprocess.run(
            [str(VENV_PY), "-c", CHECK_SNIPPET, td],
            capture_output=True, text=True, timeout=120, env=env,
        )
        out = proc.stdout.strip().splitlines()
        result = {"ok": False, "import_errors": {}, "dags": {}, "stderr": proc.stderr[-1500:] if proc.returncode else ""}
        for line in reversed(out):
            if line.startswith("{"):
                data = _json.loads(line)
                result["import_errors"] = data["import_errors"]
                result["dags"] = data["dags"]
                break
        validate_errs = [d.get("validate_error") for d in result["dags"].values() if d.get("validate_error")]
        result["ok"] = (proc.returncode == 0 and not result["import_errors"]
                        and not validate_errs and bool(result["dags"]))
        if validate_errs:
            result["import_errors"]["__validate__"] = "; ".join(validate_errs)
        return result


if __name__ == "__main__":
    code = Path(sys.argv[1]).read_text()
    import json
    print(json.dumps(validate_dag_code(code), ensure_ascii=False, indent=1))
