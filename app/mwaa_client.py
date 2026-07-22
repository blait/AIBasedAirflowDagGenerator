"""MWAA 배포/실행 클라이언트: S3 업로드 + Airflow REST API 호출."""
from __future__ import annotations

import json
import time

import boto3

REGION = "us-east-1"
ENV_NAME = "mwaa-jobpass-poc"
BUCKET = "mwaa-jobpass-poc-986930576673"
DAG_PREFIX = "dags"

_s3 = boto3.client("s3", region_name=REGION)
_mwaa = boto3.client("mwaa", region_name=REGION)


def env_status() -> dict:
    try:
        e = _mwaa.get_environment(Name=ENV_NAME)["Environment"]
        return {"status": e["Status"], "webserver": e.get("WebserverUrl", ""), "version": e.get("AirflowVersion", "")}
    except Exception as ex:
        return {"status": "NOT_FOUND", "error": str(ex)}


def upload_dag(dag_id: str, code: str, subdir: str = "") -> str:
    key = f"{DAG_PREFIX}/{subdir}/{dag_id}.py" if subdir else f"{DAG_PREFIX}/{dag_id}.py"
    _s3.put_object(Bucket=BUCKET, Key=key, Body=code.encode("utf-8"))
    return f"s3://{BUCKET}/{key}"


def web_login_url() -> str:
    """MWAA 웹 UI 원클릭 로그인 링크 (약 60초 유효)."""
    t = _mwaa.create_web_login_token(Name=ENV_NAME)
    return f"https://{t['WebServerHostname']}/aws_mwaa/aws-console-sso?login=true#{t['WebToken']}"


def _rest(path: str, method: str = "GET", body: dict | None = None, query: dict | None = None) -> dict:
    kw = {"Name": ENV_NAME, "Path": path, "Method": method}
    if body is not None:
        kw["Body"] = body
    if query is not None:
        kw["QueryParameters"] = query
    r = _mwaa.invoke_rest_api(**kw)
    return r.get("RestApiResponse", {})


def wait_dag_registered(dag_id: str, timeout_sec: int = 300) -> dict:
    """S3 업로드 후 MWAA 가 DAG 를 인식할 때까지 대기."""
    deadline = time.time() + timeout_sec
    last = {}
    while time.time() < deadline:
        try:
            last = _rest(f"/dags/{dag_id}")
            if last.get("dag_id") == dag_id:
                # import error 확인
                errs = _rest("/importErrors").get("import_errors", [])
                mine = [e for e in errs if dag_id in (e.get("filename") or "")]
                if mine:
                    return {"registered": False, "import_error": mine[0].get("stack_trace", "")[:2000]}
                return {"registered": True, "is_paused": last.get("is_paused", True)}
        except Exception:
            pass
        time.sleep(15)
    # 등록 실패 시 import error 라도 반환
    try:
        errs = _rest("/importErrors").get("import_errors", [])
        mine = [e for e in errs if dag_id in (e.get("filename") or "")]
        if mine:
            return {"registered": False, "import_error": mine[0].get("stack_trace", "")[:2000]}
    except Exception:
        pass
    return {"registered": False, "import_error": f"timeout {timeout_sec}s — DAG 미등록", "last": last}


def unpause(dag_id: str):
    return _rest(f"/dags/{dag_id}", "PATCH", {"is_paused": False})


def trigger(dag_id: str) -> str:
    r = _rest(f"/dags/{dag_id}/dagRuns", "POST", {"conf": {}})
    return r.get("dag_run_id", "")


def run_status(dag_id: str, run_id: str) -> dict:
    r = _rest(f"/dags/{dag_id}/dagRuns/{run_id}")
    return {"state": r.get("state"), "start": str(r.get("start_date")), "end": str(r.get("end_date"))}


def task_states(dag_id: str, run_id: str) -> list[dict]:
    r = _rest(f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances", query={"limit": "200"})
    return [{"task_id": t.get("task_id"), "state": t.get("state"), "try": t.get("try_number")}
            for t in r.get("task_instances", [])]


def task_log(dag_id: str, run_id: str, task_id: str, attempt: int = 1, tail: int = 60) -> str:
    """CloudWatch 에서 해당 태스크 시도의 로그 tail 을 가져온다 (diagnose 용)."""
    logs = boto3.client("logs", region_name=REGION)
    safe_run = run_id.replace(":", "_")
    stream = f"dag_id={dag_id}/run_id={safe_run}/task_id={task_id}/attempt={attempt}.log"
    try:
        r = logs.get_log_events(
            logGroupName=f"airflow-{ENV_NAME}-Task",
            logStreamName=stream, limit=200, startFromHead=False)
        msgs = [e["message"] for e in r.get("events", [])]
        return "\n".join(msgs)[-8000:] if msgs else "(로그 없음)"
    except Exception as e:
        return f"(로그 조회 실패: {e})"


def wait_run(dag_id: str, run_id: str, timeout_sec: int = 900) -> dict:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        st = run_status(dag_id, run_id)
        if st.get("state") in ("success", "failed"):
            return {**st, "tasks": task_states(dag_id, run_id)}
        time.sleep(20)
    return {"state": "timeout", "tasks": task_states(dag_id, run_id)}
