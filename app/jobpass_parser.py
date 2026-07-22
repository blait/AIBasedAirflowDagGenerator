"""JOBPASS 백업 엑셀 → 구조화된 Job/Task 모델 파서.

엑셀 구조:
- row1 빈행, row2 한글설명 헤더, row3 영문 필드명, row4~ 데이터
- gubun: DIR(폴더) / JOB(작업) / 빈값(TASK)
- 컬럼 의미는 행 유형·태스크 유형(errorincharge_taskgubun)에 따라 달라짐
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field, asdict
from pathlib import Path

import openpyxl

FIELDS = [
    "gubun", "parent_dir", "name", "task_name", "description", "sort_order",
    "errorincharge_taskgubun", "workinterval_delaytime", "searchgroup_taskduration",
    "jobalias_backgroundmode", "activegubun_applyerrorstatus", "jobduration_createperson",
    "priority_taskflag", "dupcheck_retrycount", "syscd_delaybetween", "errorincharges_checktype",
    "servertype_errorgroupandor", "include_and_or", "exclude_and_or", "initparam_groupconditions",
    "overtime_failconditions", "overtimekill_okconditions", "params", "relations",
] + [f"col{i}" for i in range(1, 25)]

# JOBPASS 셀 내 특수문자 이스케이프
ESCAPES = {"_D2LF_": "\n", "_D2SHARP_": "#", "_D2SCOL_": ";"}


def decode_text(v: str | None) -> str:
    if not v:
        return ""
    for k, r in ESCAPES.items():
        v = v.replace(k, r)
    return v


def parse_relations(raw: str | None) -> list[dict]:
    """'후행태스크#OK;후행#ERROR;' → [{target, condition}]"""
    out = []
    for part in (raw or "").split(";"):
        part = part.strip()
        if not part:
            continue
        if "#" in part:
            target, cond = part.rsplit("#", 1)
            out.append({"target": target.strip(), "condition": cond.strip().upper() or "OK"})
        else:
            out.append({"target": part, "condition": "OK"})
    return out


@dataclass
class Task:
    task_name: str
    task_type: str  # errorincharge_taskgubun
    description: str = ""
    relations: list = field(default_factory=list)  # [{target, condition}]
    retry_count: int = 0
    retry_delay_sec: int = 0
    delay_time: str = ""     # H열: Sleep 대기초 / SQL 선행후 대기초
    max_duration: str = ""   # I열: SQL 최대실행시간(분)
    task_flag: str = "A"     # A:활성 S:스킵 H:홀드 I:비활성
    fail_conditions: str = ""
    ok_conditions: str = ""
    params: str = ""
    raw: dict = field(default_factory=dict)  # 원본 필드 전체 (디코딩됨)


@dataclass
class Job:
    name: str
    path: str
    active: str  # A / I
    dup_check: str = "0"
    expected_duration_sec: str = "0"
    deadline: str = ""      # AL열 작업종료 제한시간
    notify: str = ""        # P열 SMS 통보
    tasks: list = field(default_factory=list)
    raw: dict = field(default_factory=dict)

    def to_dict(self):
        d = asdict(self)
        return d


def parse_excel(path: str | Path) -> list[Job]:
    wb = openpyxl.load_workbook(path, data_only=True)
    ws = wb[wb.sheetnames[0]]

    jobs: list[Job] = []
    by_name: dict[str, Job] = {}

    for r in range(4, ws.max_row + 1):
        row = {}
        for c, f in enumerate(FIELDS, start=1):
            v = ws.cell(row=r, column=c).value
            if v is not None and str(v).strip() != "":
                row[f] = str(v).strip()
        if not row:
            continue
        gubun = row.get("gubun", "")
        if gubun == "DIR":
            continue
        if gubun == "JOB":
            job = Job(
                name=row.get("name", ""),
                path=row.get("parent_dir", ""),
                active=row.get("activegubun_applyerrorstatus", "A"),
                dup_check=row.get("dupcheck_retrycount", "0"),
                expected_duration_sec=row.get("jobduration_createperson", "0"),
                deadline=row.get("col14", ""),
                notify=row.get("errorincharges_checktype", ""),
                raw=row,
            )
            jobs.append(job)
            by_name[job.name] = job
            continue
        # TASK row
        job = by_name.get(row.get("name", ""))
        if job is None:
            continue
        decoded = {k: decode_text(v) for k, v in row.items()}
        task = Task(
            task_name=row.get("task_name", ""),
            task_type=row.get("errorincharge_taskgubun", ""),
            description=row.get("description", ""),
            relations=parse_relations(row.get("relations")),
            retry_count=int(row.get("dupcheck_retrycount") or 0),
            retry_delay_sec=int(row.get("syscd_delaybetween") or 0),
            delay_time=row.get("workinterval_delaytime", ""),
            max_duration=row.get("searchgroup_taskduration", ""),
            task_flag=row.get("priority_taskflag", "A"),
            fail_conditions=decode_text(row.get("overtime_failconditions")),
            ok_conditions=decode_text(row.get("overtimekill_okconditions")),
            params=decode_text(row.get("params")),
            raw=decoded,
        )
        job.tasks.append(task)

    return jobs


def parse_schedule(task: Task) -> dict:
    """Schedule 태스크 → cron 표현 후보 도출.

    col7: 'HH:MM~HH:MM#간격분;'  col9: 요일별(1:월..7:일)  col10: 요일+주별(2W5)
    col11: 날짜별(일;)  col12: 지정날짜  col13: 영업일별
    """
    raw = task.raw
    info = {
        "daily_flag": raw.get("col3", ""),        # Y: 매일 / U: 사용자정의
        "start_date": raw.get("col4", ""),
        "end_date": raw.get("col5", ""),
        "time_spec": raw.get("col7", ""),
        "weekdays": raw.get("col9", ""),
        "week_of_month": raw.get("col10", ""),
        "days_of_month": raw.get("col11", ""),
        "specific_dates": raw.get("col12", ""),
        "business_days": raw.get("col13", ""),
    }
    cron = None
    note = []
    m = re.match(r"(\d{2}):(\d{2})~(\d{2}):(\d{2})#(\d+)", info["time_spec"] or "")
    if m:
        h1, m1, h2, m2, interval = m.groups()
        interval = int(interval)
        if interval == 0 or (h1, m1) == (h2, m2):
            cron = f"{int(m1)} {int(h1)} * * *"
        else:
            note.append(f"{h1}:{m1}~{h2}:{m2} 사이 {interval}분 간격 반복")
            if h1 == "00" and h2 == "23":
                cron = f"*/{interval} * * * *"
            else:
                cron = f"*/{interval} {int(h1)}-{int(h2)} * * *"
    if info["days_of_month"]:
        dom = ",".join(x for x in info["days_of_month"].replace(";", " ").split() if x.isdigit())
        if cron and dom:
            parts = cron.split()
            parts[2] = dom
            cron = " ".join(parts)
            note.append(f"매월 {dom}일 실행")
        elif dom:
            cron = f"0 0 {dom} * *"
    if info["weekdays"]:
        wd = ",".join(x for x in info["weekdays"].replace(";", " ").split() if x.isdigit())
        if cron and wd:
            parts = cron.split()
            parts[4] = wd  # JOBPASS 1=월 → cron 1=월 (양쪽 동일 가정, 리포트에 명시)
            cron = " ".join(parts)
            note.append(f"요일별({wd}) 실행 — JOBPASS 요일코드(1=월) 기준 매핑 확인 필요")
    if info["week_of_month"]:
        note.append(f"N째주 요일({info['week_of_month']}) 스케줄은 cron 미지원 → timetable 커스텀 필요")
    if info["business_days"]:
        note.append(f"영업일 달력({info['business_days']}) 스케줄은 Airflow 기본 미지원 → 커스텀 timetable 필요")
    if info["specific_dates"]:
        note.append(f"지정날짜 실행({info['specific_dates']}) 별도 처리 필요")
    return {"cron": cron, "info": info, "notes": note}


if __name__ == "__main__":
    import sys
    jobs = parse_excel(sys.argv[1] if len(sys.argv) > 1 else "JOBPASS_샘플_백업.xlsx")
    print(json.dumps([j.to_dict() for j in jobs], ensure_ascii=False, indent=1)[:3000])
    print(f"... total {len(jobs)} jobs, {sum(len(j.tasks) for j in jobs)} tasks")
