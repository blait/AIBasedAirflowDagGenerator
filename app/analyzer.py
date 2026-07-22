"""Job 분석기: DAG 포팅 가능성 진단, 필요한 질문 도출, 순환/제약 검출."""
from __future__ import annotations

import hashlib
import re

from jobpass_parser import Job, Task, parse_schedule

# 태스크 유형별 Airflow 매핑 전략
TYPE_MAPPING = {
    "Starter": "EmptyOperator (시작 노드)",
    "RunProgram": "BashOperator(시뮬레이션) / SSHOperator(실 서버)",
    "RunScript": "BashOperator 인라인 스크립트 / SSHOperator",
    "SQL": "SQLExecuteQueryOperator (Airflow Connection 필요)",
    "StoredProcedure": "SQLExecuteQueryOperator CALL (Connection 필요)",
    "ExecuteJob": "TriggerDagRunOperator (대상 DAG 매핑 필요)",
    "Schedule": "DAG schedule(cron) 로 변환",
    "Sleep": "BashOperator sleep (시뮬레이션 시 압축)",
    "Hold": "Variable 승인 대기 센서 (JOBPASS 수동승인 대체)",
    "ProcessCheck": "BashOperator 프로세스 체크 (실서버는 SSH)",
    "WebCheck": "PythonOperator HTTP 체크",
    "Condition": "BranchPythonOperator 분기",
}


def dag_id_for(job: Job, prefix: str = "") -> str:
    """한글 job명 → 유효한 dag_id (ascii + 해시). prefix로 업로드(run) 구분."""
    ascii_part = re.sub(r"[^A-Za-z0-9_]", "_", job.name)
    ascii_part = re.sub(r"_+", "_", ascii_part).strip("_")[:48]
    h = hashlib.md5((job.path + job.name).encode()).hexdigest()[:6]
    p = f"{prefix}_" if prefix else ""
    return f"jobpass_{p}{ascii_part}_{h}".lower()


def task_id_for(name: str, used: set) -> str:
    """유효한 python 식별자이자 airflow task_id 생성 (한글명은 해시 접미로 안정화)."""
    t = re.sub(r"[^A-Za-z0-9_]", "_", name)
    t = re.sub(r"_+", "_", t).strip("_")
    if not t or not re.match(r"[A-Za-z_]", t):
        h = hashlib.md5(name.encode()).hexdigest()[:6]
        t = f"t_{t}_{h}" if t else f"t_{h}"
    base, i = t, 1
    while t in used:
        i += 1
        t = f"{base}_{i}"
    used.add(t)
    return t


def find_cycles(job: Job) -> list[list[str]]:
    """relations 그래프에서 순환 검출 (Airflow는 순환 불가)."""
    graph = {t.task_name: [r["target"] for r in t.relations] for t in job.tasks}
    cycles, state = [], {}  # 0=unvisited 1=in-stack 2=done

    def dfs(node, path):
        state[node] = 1
        for nxt in graph.get(node, []):
            if nxt not in graph:
                continue
            if state.get(nxt, 0) == 1:
                cycles.append(path[path.index(nxt):] + [nxt])
            elif state.get(nxt, 0) == 0:
                dfs(nxt, path + [nxt])
        state[node] = 2

    for n in graph:
        if state.get(n, 0) == 0:
            dfs(n, [n])
    return cycles


def analyze_job(job: Job, prefix: str = "") -> dict:
    """job → {dag_id, schedule, questions[], warnings[], blockers[], task_plan[]}"""
    questions, warnings, blockers = [], [], []
    task_plan = []

    # 1. 스케줄 분석
    sched_tasks = [t for t in job.tasks if t.task_type == "Schedule"]
    schedule = {"cron": None, "notes": []}
    if sched_tasks:
        schedule = parse_schedule(sched_tasks[0])
        for n in schedule["notes"]:
            warnings.append(f"[스케줄] {n}")
        if len(sched_tasks) > 1:
            warnings.append(f"[스케줄] Schedule 태스크가 {len(sched_tasks)}개 — 첫 번째만 DAG schedule로 사용")
    questions.append({
        "key": "schedule_cron",
        "type": "text",
        "question": "DAG 스케줄 (cron). JOBPASS 스케줄에서 자동 도출한 값을 확인/수정하세요. 비우면 수동 트리거 전용.",
        "default": schedule.get("cron") or "",
    })

    # 2. 실행 모드
    questions.append({
        "key": "execution_mode",
        "type": "choice",
        "choices": ["simulate", "live"],
        "question": "실행 모드: simulate=원격서버/DB 없이 동작 검증(에코+압축sleep), live=실제 SSH/DB 연결 사용",
        "default": "simulate",
    })

    # 3. 유형별 필요 정보
    types = {t.task_type for t in job.tasks}
    agents = sorted({t.raw.get("col1", "") for t in job.tasks
                     if t.task_type in ("RunProgram", "RunScript", "ProcessCheck") and t.raw.get("col1")})
    if agents:
        # POC 기본: 모든 배치서버를 jobpass-poc-NUBLBAT01 EC2 로 매핑 (Connection: ssh_nublbat01 등)
        default_agent_map = ",".join(f"{a}=ssh_{a.lower()}" for a in agents)
        questions.append({
            "key": "agent_conn_map",
            "type": "text",
            "question": f"에이전트 호스트 {agents} → SSH Connection ID 매핑 (live 모드용, 'HOST=conn_id,...' 형식). simulate면 무시됩니다.",
            "default": default_agent_map,
        })
    dbs = sorted({t.raw.get("col1", "") for t in job.tasks
                  if t.task_type in ("SQL", "StoredProcedure") and t.raw.get("col1")})
    if dbs:
        default_db_map = ",".join(f"{d}=db_{d.lower()}" for d in dbs)
        questions.append({
            "key": "db_conn_map",
            "type": "text",
            "question": f"DB {dbs} → Airflow Connection ID 매핑 ('DB=conn_id,...' 형식). simulate면 무시됩니다.",
            "default": default_db_map,
        })
        warnings.append(f"[DB] Oracle 전용 SQL 포함 가능 — 대상 DB({', '.join(dbs)}) Connection 을 live 모드 전 등록 필요")

    exec_targets = sorted({t.raw.get("col1", "") for t in job.tasks
                           if t.task_type == "ExecuteJob" and t.raw.get("col1")})
    if exec_targets:
        missing = [x for x in exec_targets]
        warnings.append(f"[ExecuteJob] 대상 작업 {len(missing)}건이 이 백업에 없음 → 시뮬레이션 스텁 또는 DAG ID 매핑 필요")
        questions.append({
            "key": "trigger_dag_map",
            "type": "text",
            "question": f"ExecuteJob 대상({len(exec_targets)}건) → 기존 DAG ID 매핑 ('대상경로일부=dag_id,...'). 비우면 시뮬레이션 스텁 처리.",
            "default": "",
        })

    if "Hold" in types:
        warnings.append("[Hold] JOBPASS 수동승인 → Airflow Variable 승인 센서로 대체 (simulate: 자동승인)")
    if "WebCheck" in types:
        urls = [t.raw.get("col2", "") for t in job.tasks if t.task_type == "WebCheck"]
        warnings.append(f"[WebCheck] 내부 URL({urls}) 은 MWAA VPC에서 접근 불가할 수 있음 — simulate 모드에서 체크 로직만 검증")

    # 4. 순환 검출
    cycles = find_cycles(job)
    for cyc in cycles:
        warnings.append(
            f"[순환] {' → '.join(cyc)} : Airflow DAG는 순환 불가 → 마지막 역방향 엣지를 제거하고 "
            f"체크 태스크의 retries+retry_delay(sleep 시간)로 자동 변환함. 의미가 동일한지 확인 필요."
        )

    # 5. 태스크 계획
    used = set()
    for t in job.tasks:
        tid = task_id_for(t.task_name, used)
        issues = []
        if t.task_type not in TYPE_MAPPING:
            issues.append(f"미지원 태스크 유형 '{t.task_type}'")
            blockers.append(f"태스크 '{t.task_name}': 미지원 유형 '{t.task_type}' — 수동 포팅 필요")
        if t.task_flag in ("I",):
            issues.append("비활성(I) → DAG에서 제외")
        if t.task_flag == "S":
            issues.append("스킵(S) 플래그 → EmptyOperator 로 대체")
        if t.task_flag == "H":
            issues.append("홀드(H) 플래그 → 생성은 하되 리포트에 명시")
        task_plan.append({
            "task_name": t.task_name, "task_id": tid, "type": t.task_type,
            "mapping": TYPE_MAPPING.get(t.task_type, "?"), "issues": issues,
        })

    # 6. sysdate 매크로
    macro_tasks = [t.task_name for t in job.tasks if "$[S=SYSDATE" in (t.params or "") + (t.raw.get("col9") or "")]
    if macro_tasks:
        warnings.append(f"[매크로] $[S=SYSDATE..]$ 날짜 매크로 {len(macro_tasks)}개 태스크 → Airflow 실행일 기반 헬퍼로 변환")

    return {
        "dag_id": dag_id_for(job, prefix),
        "job_name": job.name,
        "job_path": job.path,
        "active": job.active,
        "schedule": schedule,
        "task_count": len(job.tasks),
        "types": sorted(types),
        "questions": questions,
        "warnings": warnings,
        "blockers": blockers,
        "cycles": cycles,
        "task_plan": task_plan,
    }
