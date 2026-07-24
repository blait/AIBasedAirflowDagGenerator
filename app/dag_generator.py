"""JOBPASS Job → Airflow DAG 코드 생성기.

- simulate 모드: 원격 서버/DB 없이 MWAA 에서 구조·분기·스케줄 검증 (에코, sleep 압축, 자동승인)
- live 모드: SSH/DB Connection 매핑을 받아 실제 실행 코드 생성
- 순환 엣지는 제거 후 retries 로 변환, 모든 변환 결정은 decisions 리스트로 반환 → 리포트에 기록
"""
from __future__ import annotations

import datetime as _dt
import json
import re

from jobpass_parser import Job, Task
from analyzer import analyze_job, task_id_for

MAX_SIM_SLEEP = 10  # simulate 모드에서 Sleep 상한(초)


def _macro_to_jinja(text: str) -> str:
    """JOBPASS 날짜 매크로 → Airflow Jinja.

    $[S=SYSDATE.YYYYMM]$          → {{ ds_nodash[:6] }}
    $[S=SYSDATE.M.-1.YYYYMM]$     → 1개월 전 YYYYMM
    $[S=SYSDATE.M.0.YYYYMMDD]$    → 당일 YYYYMMDD
    """
    def repl(m):
        spec = m.group(1)
        parts = spec.split(".")
        if len(parts) == 2:  # SYSDATE.FMT
            fmt = parts[1]
        elif len(parts) == 4:  # SYSDATE.M.-1.FMT
            unit, off, fmt = parts[1], int(parts[2]), parts[3]
            if unit == "M":
                pyfmt = fmt.replace("YYYY", "%Y").replace("MM", "%m").replace("DD", "%d")
                return f"{{{{ (data_interval_end.subtract(months={-off}) if {off} < 0 else data_interval_end.add(months={off})).strftime('{pyfmt}') }}}}"
            if unit == "D":
                return f"{{{{ macros.ds_format(macros.ds_add(ds, {off}), '%Y-%m-%d', '{fmt.replace('YYYY','%Y').replace('MM','%m').replace('DD','%d')}') }}}}"
            fmt = parts[3]
        else:
            return m.group(0)
        if fmt == "YYYYMM":
            return "{{ ds_nodash[:6] }}"
        if fmt == "YYYYMMDD":
            return "{{ ds_nodash }}"
        if fmt == "YYYY":
            return "{{ ds_nodash[:4] }}"
        return m.group(0)

    out = re.sub(r"\$\[S=(SYSDATE[^\]]*)\]\$", repl, text or "")
    # $[P=태스크명.LastLine]$ 등 선행 태스크 결과 참조 → XCom pull
    out = re.sub(
        r"\$\[P=([^.\]]+)\.[^\]]*\]\$",
        lambda m: f"{{{{ ti.xcom_pull(task_ids='{m.group(1)}') }}}}",
        out,
    )
    return out


def _pyq(s: str) -> str:
    """python triple-quoted 안전 문자열."""
    return (s or "").replace("\\", "\\\\").replace('"""', '\\"\\"\\"')


def _conn_map(raw: str) -> dict:
    out = {}
    for pair in (raw or "").split(","):
        if "=" in pair:
            k, v = pair.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def generate_dag(job: Job, answers: dict, prefix: str = "") -> dict:
    """returns {dag_id, code, decisions[], skipped_tasks[], edges[]}"""
    analysis = analyze_job(job, prefix)
    dag_id = analysis["dag_id"]
    mode = answers.get("execution_mode", "simulate")
    simulate = mode != "live"
    cron = (answers.get("schedule_cron") or "").strip() or None
    agent_conns = _conn_map(answers.get("agent_conn_map", ""))
    db_conns = _conn_map(answers.get("db_conn_map", ""))
    trigger_map = _conn_map(answers.get("trigger_dag_map", ""))

    decisions: list[str] = []
    skipped: list[str] = []

    # answers 의 sql_override_<태스크명> = SQL — 해당 태스크의 SQL 을 교체 (진단 수리용)
    sql_overrides = {k[len("sql_override_"):]: v for k, v in answers.items()
                     if k.startswith("sql_override_") and v}

    # --- 태스크 id 매핑 (analyzer 와 동일 순서로 재계산) ---
    used: set = set()
    tid_of: dict[str, str] = {}
    for t in job.tasks:
        tid_of[t.task_name] = task_id_for(t.task_name, used)

    # --- 엣지 수집 + 순환 제거 ---
    edges: list[tuple[str, str, str]] = []  # (src, dst, cond)
    for t in job.tasks:
        for rel in t.relations:
            if rel["target"] in tid_of:
                edges.append((t.task_name, rel["target"], rel["condition"]))
            else:
                decisions.append(f"'{t.task_name}' → 미존재 태스크 '{rel['target']}' 엣지 무시")

    # DFS로 back-edge 검출 → 제거
    graph: dict[str, list] = {}
    for s, d, c in edges:
        graph.setdefault(s, []).append(d)
    state: dict[str, int] = {}
    back_edges: set[tuple[str, str]] = set()

    def dfs(node):
        state[node] = 1
        for nxt in graph.get(node, []):
            st = state.get(nxt, 0)
            if st == 1:
                back_edges.add((node, nxt))
            elif st == 0:
                dfs(nxt)
        state[node] = 2

    for t in job.tasks:
        if state.get(t.task_name, 0) == 0:
            dfs(t.task_name)
    if back_edges:
        for s, d in back_edges:
            decisions.append(f"[순환제거] '{s}' → '{d}' 역방향 엣지 제거, '{d}' 태스크에 retries 3 부여로 재시도 의미 보존")
        edges = [(s, d, c) for s, d, c in edges if (s, d) not in back_edges]
    retry_boost = {d for _, d in back_edges}

    # Schedule 태스크는 DAG 스케줄로 흡수 → 노드 제외, 후행은 루트로
    sched_names = {t.task_name for t in job.tasks if t.task_type == "Schedule"}
    inactive = {t.task_name for t in job.tasks if t.task_flag == "I"}
    for n in inactive:
        skipped.append(n)
        decisions.append(f"'{n}' taskflag=I(비활성) → DAG에서 제외")
    excluded = sched_names | inactive
    for n in sched_names:
        decisions.append(f"Schedule 태스크 '{n}' → DAG schedule 로 흡수 (노드 제외)")

    # branch(Condition) 태스크 — 분기 선택은 BranchPythonOperator 가 담당하므로
    # Condition 발 ERROR 엣지는 trigger_rule 변환 대상에서 제외
    branch_tasks = {t.task_name for t in job.tasks if t.task_type == "Condition"}

    # ERROR/ALL 조건 → trigger_rule
    has_error_edge_to: dict[str, list] = {}
    for s, d, c in edges:
        if c in ("ERROR", "ALL") and s not in branch_tasks:
            has_error_edge_to.setdefault(d, []).append((s, c))

    # --- 코드 생성 ---
    L: list[str] = []
    A = L.append
    A('"""')
    A(f"Auto-generated from JOBPASS job: {job.path}{job.name}")
    A(f"mode={mode}")
    A('"""')
    A("from datetime import datetime, timedelta")
    A("import time")
    A("from airflow import DAG")
    A("from airflow.operators.empty import EmptyOperator")
    A("from airflow.operators.bash import BashOperator")
    A("from airflow.operators.python import PythonOperator, BranchPythonOperator")
    A("from airflow.models import Variable")
    A("")
    A("DEFAULT_ARGS = {'owner': 'jobpass-port', 'retries': 0}")
    A("")
    A(f"with DAG(")
    A(f"    dag_id={dag_id!r},")
    A(f"    description={_pyq(job.name)[:200]!r},")
    A(f"    schedule={cron!r}," if cron else "    schedule=None,")
    # start_date 를 생성 시점(정적 리터럴)으로 — 과거 스케줄 구간이 없어야
    # unpause 시 Airflow 가 소급(catchup) run 을 만들지 않는다
    now = _dt.datetime.now()
    A(f"    start_date=datetime({now.year}, {now.month}, {now.day}, {now.hour}, {now.minute}),")
    A("    catchup=False,")
    A(f"    tags=['jobpass', {mode!r}],")
    A("    default_args=DEFAULT_ARGS,")
    max_active = "1" if str(job.dup_check) == "1" else "16"
    A(f"    max_active_runs={max_active},")
    if str(job.dup_check) == "1":
        decisions.append("JOB 중복실행 불가(1) → max_active_runs=1")
    A(") as dag:")

    body_written = False
    for t in job.tasks:
        if t.task_name in excluded:
            continue
        tid = tid_of[t.task_name]
        retries = max(t.retry_count, 3 if t.task_name in retry_boost else 0)
        retry_kw = f", retries={retries}, retry_delay=timedelta(seconds={max(t.retry_delay_sec, 30)})" if retries else ""
        tr = ""
        if t.task_name in has_error_edge_to:
            conds = {c for _, c in has_error_edge_to[t.task_name]}
            if "ERROR" in conds:
                tr = ", trigger_rule='all_failed'"
                decisions.append(f"'{t.task_name}' 는 ERROR 연결선 후행 → trigger_rule=all_failed")
            elif "ALL" in conds:
                tr = ", trigger_rule='all_done'"
                decisions.append(f"'{t.task_name}' 는 ALL 연결선 후행 → trigger_rule=all_done")
        # 상류가 branch 면 skipped 전파를 위해 none_failed_min_one_success
        elif any(s in branch_tasks for s, d, _ in edges if d == t.task_name):
            tr = ", trigger_rule='none_failed_min_one_success'"

        ttype = t.task_type
        if t.task_flag == "S":
            A(f"    {tid} = EmptyOperator(task_id={tid!r})  # taskflag=S(스킵)")
            decisions.append(f"'{t.task_name}' taskflag=S → EmptyOperator")
            body_written = True
            continue

        if ttype == "Starter":
            A(f"    {tid} = EmptyOperator(task_id={tid!r})")
        elif ttype == "RunProgram":
            prog = _macro_to_jinja(t.raw.get("col2", ""))
            params = _macro_to_jinja(t.params)
            host = t.raw.get("col1", "")
            if simulate:
                cmd = f"echo '[SIM RunProgram host={host}] {_pyq(prog)}'; echo 'params: {_pyq(params)[:500]}'; exit 0"
                A(f"    {tid} = BashOperator(task_id={tid!r}, bash_command=\"\"\"{cmd}\"\"\"{retry_kw}{tr})")
            else:
                conn = agent_conns.get(host, f"ssh_{host.lower()}")
                A(f"    # live: SSHOperator 사용 — conn_id={conn}")
                A(f"    from airflow.providers.ssh.operators.ssh import SSHOperator as _SSH_{tid}")
                A(f"    {tid} = _SSH_{tid}(task_id={tid!r}, ssh_conn_id={conn!r}, command=\"\"\"{_pyq(prog)} '{_pyq(params)}'\"\"\"{retry_kw}{tr})")
        elif ttype == "RunScript":
            script = _macro_to_jinja(t.raw.get("col9", ""))
            host = t.raw.get("col1", "")
            if simulate:
                A(f"    {tid} = BashOperator(task_id={tid!r}, bash_command=\"\"\"echo '[SIM RunScript host={host}] script below runs on real host:'; cat << 'JOBPASS_EOF'\n{_pyq(script)}\nJOBPASS_EOF\nexit 0\"\"\"{retry_kw}{tr})")
            else:
                conn = agent_conns.get(host, f"ssh_{host.lower()}")
                A(f"    from airflow.providers.ssh.operators.ssh import SSHOperator as _SSH_{tid}")
                A(f"    {tid} = _SSH_{tid}(task_id={tid!r}, ssh_conn_id={conn!r}, command=\"\"\"{_pyq(script)}\"\"\"{retry_kw}{tr})")
        elif ttype in ("SQL", "StoredProcedure"):
            db = t.raw.get("col1", "")
            if ttype == "SQL":
                sql = _macro_to_jinja(t.raw.get("col2", ""))
            else:
                sp = t.raw.get("col6") or t.raw.get("col5") or ""
                owner = t.raw.get("col3", "")
                pkg = t.raw.get("col5", "") if t.raw.get("col4") == "P" else ""
                target = ".".join(x for x in [owner, pkg, sp] if x)
                sql = f"CALL {target}()"
            ov = sql_overrides.get(t.task_name) or sql_overrides.get(tid)
            if ov:
                sql = ov
                decisions.append(f"'{t.task_name}' SQL 을 answers 의 sql_override 로 교체: {ov[:100]}")
            if simulate:
                A(f"    {tid} = BashOperator(task_id={tid!r}, bash_command=\"\"\"echo '[SIM {ttype} db={db}] SQL below runs on real DB:'; cat << 'JOBPASS_EOF'\n{_pyq(sql)[:1500]}\nJOBPASS_EOF\nexit 0\"\"\"{retry_kw}{tr})")
            else:
                conn = db_conns.get(db, f"db_{db.lower()}")
                A(f"    from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator as _SQL_{tid}")
                A(f"    {tid} = _SQL_{tid}(task_id={tid!r}, conn_id={conn!r}, sql=\"\"\"{_pyq(sql)}\"\"\"{retry_kw}{tr})")
        elif ttype == "ExecuteJob":
            target = t.raw.get("col1", "")
            mapped = next((v for k, v in trigger_map.items() if k and k in target), None)
            if mapped:
                A(f"    from airflow.operators.trigger_dagrun import TriggerDagRunOperator as _TRG_{tid}")
                A(f"    {tid} = _TRG_{tid}(task_id={tid!r}, trigger_dag_id={mapped!r}, wait_for_completion=True{retry_kw}{tr})")
            else:
                A(f"    {tid} = BashOperator(task_id={tid!r}, bash_command=\"echo '[SIM ExecuteJob] target: {_pyq(target)[:180]}'\"{retry_kw}{tr})  # 대상 DAG 미매핑 → 스텁")
                decisions.append(f"'{t.task_name}' ExecuteJob 대상 미매핑 → 에코 스텁 (대상: {target[:80]})")
        elif ttype == "Sleep":
            sec = int(t.delay_time or 0)
            eff = min(sec, MAX_SIM_SLEEP) if simulate else sec
            if simulate and sec > MAX_SIM_SLEEP:
                decisions.append(f"'{t.task_name}' Sleep {sec}s → simulate 모드 {eff}s 로 압축")
            A(f"    {tid} = BashOperator(task_id={tid!r}, bash_command='sleep {eff}'{tr})")
        elif ttype == "Hold":
            timeout_min = int(t.raw.get("col1") or 0)
            action = t.raw.get("col2", "Error")
            if simulate:
                A(f"    {tid} = BashOperator(task_id={tid!r}, bash_command=\"echo '[SIM Hold] auto-approved (원래: 최대 {timeout_min}분 대기, 초과시 {action})'\"{tr})")
                decisions.append(f"'{t.task_name}' Hold → simulate 자동승인 (원래 최대 {timeout_min}분, 초과시 {action})")
            else:
                A(f"    def _hold_{tid}(**ctx):")
                A(f"        # Variable 'approve_{dag_id}_{tid}' 값이 'yes' 가 될 때까지 대기")
                A(f"        import time as _t")
                A(f"        deadline = _t.time() + {max(timeout_min,1)}*60")
                A(f"        while _t.time() < deadline:")
                A(f"            if Variable.get('approve_{dag_id}_{tid}', default_var='no') == 'yes':")
                A(f"                return")
                A(f"            _t.sleep(30)")
                A(f"        raise RuntimeError('Hold timeout — JOBPASS action: {action}')")
                A(f"    {tid} = PythonOperator(task_id={tid!r}, python_callable=_hold_{tid}{tr})")
        elif ttype == "ProcessCheck":
            pat = t.raw.get("col2", "")
            host = t.raw.get("col1", "")
            if simulate:
                A(f"    {tid} = BashOperator(task_id={tid!r}, bash_command=\"echo '[SIM ProcessCheck host={host}] pattern: {_pyq(pat)}'; exit 0\"{retry_kw}{tr})")
            else:
                conn = agent_conns.get(host, f"ssh_{host.lower()}")
                A(f"    from airflow.providers.ssh.operators.ssh import SSHOperator as _SSH_{tid}")
                A(f"    {tid} = _SSH_{tid}(task_id={tid!r}, ssh_conn_id={conn!r}, command=\"pgrep -f '{_pyq(pat)}'\"{retry_kw}{tr})")
        elif ttype == "WebCheck":
            url = t.raw.get("col2", "")
            code = t.raw.get("col5", "0")
            if simulate:
                A(f"    {tid} = BashOperator(task_id={tid!r}, bash_command=\"echo '[SIM WebCheck] GET {_pyq(url)} expect={code}'\"{retry_kw}{tr})")
            else:
                A(f"    def _web_{tid}(**ctx):")
                A(f"        import urllib.request")
                A(f"        r = urllib.request.urlopen({url!r}, timeout=30)")
                A(f"        assert r.status < 400, f'WebCheck failed: {{r.status}}'")
                A(f"    {tid} = PythonOperator(task_id={tid!r}, python_callable=_web_{tid}{retry_kw}{tr})")
        elif ttype == "Condition":
            # ok_conditions: '조건SQL#LastLine#==#0##Y;' → 선행 결과 기반 분기.
            ok_targets = [tid_of[r["target"]] for r in t.relations if r["condition"] == "OK" and r["target"] in tid_of and r["target"] not in excluded]
            err_targets = [tid_of[r["target"]] for r in t.relations if r["condition"] == "ERROR" and r["target"] in tid_of and r["target"] not in excluded]
            cond_desc = _pyq(t.ok_conditions)
            A(f"    def _branch_{tid}(**ctx):")
            A(f"        # JOBPASS 정상조건: {cond_desc!r}")
            A(f"        # simulate: Variable 'cond_{dag_id}_{tid}' (기본 'ok') 로 분기 제어")
            A(f"        v = Variable.get('cond_{dag_id}_{tid}', default_var='ok')")
            A(f"        return {ok_targets!r} if v == 'ok' else {err_targets!r}")
            A(f"    {tid} = BranchPythonOperator(task_id={tid!r}, python_callable=_branch_{tid})")
            decisions.append(f"'{t.task_name}' Condition → BranchPythonOperator (조건: {t.ok_conditions[:60]} / simulate 는 Variable 제어)")
        else:
            A(f"    {tid} = EmptyOperator(task_id={tid!r})  # 미지원 유형 {ttype}")
            decisions.append(f"'{t.task_name}' 미지원 유형 {ttype} → EmptyOperator 플레이스홀더")
        body_written = True

    if not body_written:
        A("    noop = EmptyOperator(task_id='noop')")

    # --- 의존성 ---
    A("")
    A("    # dependencies")
    dep_lines = set()
    for s, d, c in edges:
        if s in excluded or d in excluded:
            continue
        if s in branch_tasks and c == "ERROR":
            continue  # branch 는 python_callable 로 분기 — 엣지는 OK/ERROR 모두 연결
        dep_lines.add(f"    {tid_of[s]} >> {tid_of[d]}")
    # branch 태스크는 ERROR 엣지도 연결 필요
    for s, d, c in edges:
        if s in branch_tasks and s not in excluded and d not in excluded:
            dep_lines.add(f"    {tid_of[s]} >> {tid_of[d]}")
    for line in sorted(dep_lines):
        A(line)

    code = "\n".join(L) + "\n"
    return {
        "dag_id": dag_id,
        "code": code,
        "decisions": decisions,
        "skipped_tasks": skipped,
        "edge_count": len(dep_lines),
        "analysis": analysis,
    }
