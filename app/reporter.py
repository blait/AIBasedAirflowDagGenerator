"""포팅 결과 레포트 생성 (성공/실패). Bedrock Claude 로 서술 요약, 실패 시 폴백."""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

REPORT_DIR = Path(__file__).resolve().parent.parent / "reports"
REPORT_DIR.mkdir(exist_ok=True)

BEDROCK_MODEL = "global.anthropic.claude-sonnet-4-6"


def _llm_summary(payload: dict) -> str:
    try:
        import boto3
        rt = boto3.client("bedrock-runtime", region_name="us-east-1")
        prompt = (
            "당신은 JOBPASS→MWAA(Airflow) 포팅 전문가입니다. 아래 포팅 결과 JSON을 보고 "
            "한국어로 간결한 요약을 작성하세요. 성공이면 핵심 변환 결정과 운영 시 주의점을, "
            "실패면 실패 원인과 해결 방법을 구체적으로 서술하세요. 마크다운 소제목 없이 문단 2~4개.\n\n"
            + json.dumps(payload, ensure_ascii=False, default=str)[:12000]
        )
        r = rt.converse(
            modelId=BEDROCK_MODEL,
            messages=[{"role": "user", "content": [{"text": prompt}]}],
            inferenceConfig={"maxTokens": 1200},
        )
        return r["output"]["message"]["content"][0]["text"]
    except Exception as e:
        return f"(자동 요약 생략: {e})"


def write_report(kind: str, job_name: str, dag_id: str, payload: dict, use_llm: bool = True) -> dict:
    """kind: success | failure. returns report dict (also saved to reports/)."""
    now = datetime.now()
    report = {
        "kind": kind,
        "job_name": job_name,
        "dag_id": dag_id,
        "created_at": now.isoformat(timespec="seconds"),
        "summary": _llm_summary({"kind": kind, "job": job_name, **payload}) if use_llm else "",
        **payload,
    }
    fname = f"{now.strftime('%Y%m%d_%H%M%S')}_{kind}_{dag_id}.json"
    (REPORT_DIR / fname).write_text(json.dumps(report, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    report["file"] = fname
    return report


def list_reports(run_id: str | None = None) -> list[dict]:
    out = []
    for p in sorted(REPORT_DIR.glob("*.json"), reverse=True):
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
            # run_id 없는 과거 레포트는 초기 샘플 run(r0legacy) 소속으로 간주
            if run_id and d.get("run_id", "r0legacy") != run_id:
                continue
            out.append({"file": p.name, "kind": d.get("kind"), "job_name": d.get("job_name"),
                        "dag_id": d.get("dag_id"), "created_at": d.get("created_at"),
                        "run_id": d.get("run_id")})
        except Exception:
            continue
    return out


def get_report(fname: str) -> dict:
    p = REPORT_DIR / Path(fname).name
    return json.loads(p.read_text(encoding="utf-8"))
