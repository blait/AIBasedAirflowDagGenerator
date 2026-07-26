# JOBPASS → MWAA DAG 포팅 에이전트

JOBPASS 워크플로우 솔루션의 job(엑셀 백업)을 Amazon MWAA(Managed Airflow) DAG로 변환·배포·검증하는
웹 기반 AI 에이전트입니다. 엑셀을 올리면 에이전트가 DAG를 만들고, 부족한 값은 사람에게 묻고,
MWAA에서 실제로 돌려본 뒤, 실패하면 로그를 읽고 스스로 고치거나 질문하며, 결과를 레포트로 남깁니다.

- **접속**: https://d3ei25xefhnf6m.cloudfront.net (CloudFront → EC2)
- **소스**: https://github.com/blait/AIBasedAirflowDagGenerator

---

## 1. 5분 시작 가이드

처음이라면 이 순서대로 한 번 해보세요. 외부에 아무 영향 없는 안전한 경로입니다.

1. 웹 접속 → 첫 화면의 점선 박스에 **JOBPASS 백업 엑셀(.xlsx)을 드래그** → run 이 생성되고 job 목록으로 이동
2. 태스크 수가 적은 job (예: `CopyOfConditionTest`, 5개) **클릭**
3. 질문 폼은 **기본값 그대로** 두고 (`execution_mode: simulate` 확인) → **[DAG 생성 & 검증 (미리보기)]** 클릭
   - 오른쪽 "실시간 활동"에 생성→검증 과정이 흐르고, 생성된 DAG 코드와 변환 결정을 확인할 수 있습니다
   - 이 단계는 **아무것도 배포하지 않습니다**
4. 코드가 마음에 들면 → **[🚀 배포 + 실행 검증]** 클릭
   - S3 업로드 → MWAA 등록(1~4분) → 실제 실행 → 성공/실패 판정까지 자동 진행
5. 완료되면 상태줄의 **[📄 레포트 보기]** 클릭 — 무엇이 어떻게 변환됐고 실행 결과가 어땠는지 기록
6. 상단 **[🔗 MWAA Airflow UI 열기]** — 로그인 없이 Airflow 화면이 열립니다. 방금 배포한 DAG 를 직접 확인해보세요

---

## 2. 핵심 개념

### 포팅 에이전트 그래프 — 실제 실행 흐름

모든 버튼은 아래 LangGraph 그래프(`app/porting_agent.py`)를 실행합니다. 진행률 % 는 순탄한
경로 기준이고, 실제로는 **어느 단계든 실패하면 CloudWatch 로그를 수집해 진단 루프로** 들어갑니다.

```
             [generate]  DAG 코드 생성 (~8%)
                  │
             [local_validate]  로컬 Airflow 파싱 검증 (~20%)
                  │ 통과                        │ 실패 ─────────────┐
                  ▼ (미리보기는 여기서 종료✅)                        │
             [deploy]  S3 업로드 + MWAA 등록 (~55%)                 │
                  │ 등록됨                      │ 실패 ─────────────┤
                  ▼ (S3 배포는 여기서 종료✅)                        │
             [run_verify]  트리거 → 실행 완주 대기 (~95%)            │
                  │ success     │ failed: 실패 태스크의             │
                  │             │ CloudWatch Task 로그 수집 ────────┤
                  │             │ (10시간 초과: 미완료로 레포트 ❌)   │
                  ▼             ▼                                  ▼
             ✅ success    [diagnose]  LLM이 오류+코드+CW로그 분석
                                │
                ┌───────────────┼──────────────────┬───────────────┐
                │ 자동수리 가능    │ 같은 수정안 반복    │ 사람만 아는 값   │ 근본 제약
                ▼               ▼ (진전 없음)       ▼               ▼
             [repair]        [ask_human] 질문(선택지+자연어+되묻기)  ❌ failure
             설정값/코드 수정      │ 답변 │ 중단──────────────────→ (사유 레포트)
                │                │      
                └──→ [generate] 재생성 ──→ 다시 검증부터 (횟수 제한 없음)
                     (코드 패치만 승인된 경우엔 local_validate 로 바로)
```

코드 기준 정확한 분기 규칙:

| 단계에서 | 조건 | 다음 |
|---|---|---|
| local_validate / deploy / run_verify | 실패 (run_verify 는 실패 태스크 CW 로그 첨부) | diagnose |
| run_verify | 10시간 대기 초과 | failure (진단 없이 "미완료" 레포트) |
| diagnose | 수정안 있음 (설정값/코드) | repair → 재시도 |
| diagnose | **이미 시도한 수정안과 동일** (무한루프 방지) | ask_human 으로 에스컬레이션 |
| diagnose | 사람만 아는 값 (fix_type=human) | ask_human |
| diagnose | 근본 제약 (fix_type=give_up) | failure |
| ask_human | 답변/수정안 승인 | generate 재시도 (코드패치는 local_validate 직행) |
| ask_human | 중단 선택 | failure |

### Run = 엑셀 업로드 1회

엑셀을 올릴 때마다 독립된 run 이 생깁니다. run 별로 job 목록·레포트·생성 DAG가 분리되고,
DAG ID에도 run ID가 붙어 (`jobpass_r0724xxxx_...`) MWAA에서도 어느 업로드분인지 구분됩니다.
같은 엑셀을 다시 올리면 새 run — 이전 기록은 그대로 남습니다.

### simulate vs live — 가장 중요한 선택

| | simulate (기본값) | live |
|---|---|---|
| 검증하는 것 | DAG 구조·의존성·분기·스케줄이 MWAA에서 도는가 | + 실제 SSH 접속, 실제 DB 쿼리까지 |
| RunProgram/RunScript | 명령을 **에코만** 하고 성공 처리 | SSH로 원격 서버에서 **실제 실행** |
| SQL/StoredProcedure | 쿼리를 에코만 | DB에 **실제 실행** |
| Sleep | 10초로 압축 | 원본 시간 그대로 |
| Hold (수동승인) | 자동 승인 | Variable 기반 대기 |
| 필요한 사전 준비 | 없음 | Airflow Connection (SSH/DB 접속정보) 등록 |
| 부작용 | 없음 | **원격 서버/DB를 실제로 건드림** |

> ⚠️ live 모드의 "실행 검증"은 진짜로 명령이 나갑니다. 대상이 운영 서버라면 반드시 확인 후 진행하세요.
> 현재 POC 환경은 대역 서버(스텁 스크립트)와 테스트 RDS라 안전합니다.

### 세 개의 버튼 = 같은 파이프라인, 다른 종착점

셋 다 동일한 에이전트 그래프(생성→검증→배포→실행)를 타고, 어디까지 가느냐만 다릅니다.

| 버튼 | 진행 범위 | 레포트 |
|---|---|---|
| DAG 생성 & 검증 (미리보기) | 코드 생성 + 로컬 파싱 검증까지. **외부 영향 없음** | 안 남김 |
| 🚀 S3 배포 | + S3 업로드 + MWAA 등록 확인까지. 실행은 안 함 | 남김 |
| 🚀 배포 + 실행 검증 | + 실제 트리거 + 완주 확인까지 | 남김 |

### 검증 3단계의 의미

1. **로컬 검증** — 서버에 설치된 MWAA 동일 버전(Airflow 2.11)으로 DAG 파일을 로드해 문법·import·순환을 몇 초 만에 검사
2. **MWAA 등록** — 진짜 MWAA 스케줄러가 파일을 받아들이는지 확인 (1~4분)
3. **실행 검증** — DAG를 1회 트리거해 모든 태스크가 성공(또는 의도된 스킵)으로 완주하는지 확인.
   **1회 완주 = 성공**입니다. 대기 한도는 10시간이며, run이 끝나면 즉시 판정됩니다

---

## 3. 에이전트 질문 폼 읽는 법

job을 클릭하면 에이전트가 엑셀에서 도출한 값 + 사람이 확인해야 할 값을 질문 폼으로 보여줍니다.
**기본값이 미리 채워져 있으므로, simulate 검증이라면 그대로 진행해도 됩니다.**

| 질문 | 의미 | 언제 바꾸나 |
|---|---|---|
| `schedule_cron` | DAG 스케줄. 엑셀의 Schedule 태스크에서 자동 도출된 cron | 비우면 수동 트리거 전용. 시간대 주의(아래 제약 참조) |
| `execution_mode` | simulate / live (위 표 참조) | 실제 실행 검증이 필요할 때만 live |
| `agent_conn_map` | JOBPASS 호스트 별칭 → Airflow SSH Connection ID (`NUBLBAT01=ssh_nublbat01,...`) | live 모드에서 실제 Connection 이름이 다를 때 |
| `db_conn_map` | DB 별칭 → Connection ID (`PNUPB1=db_pnupb1,...`) | live 모드에서 실제 Connection 이름이 다를 때 |
| `trigger_dag_map` | ExecuteJob(다른 job 호출) 대상 → 이미 포팅된 DAG ID 매핑 | **보통 비워둡니다** — 대상 job이 이 엑셀에 없으면 호출 흉내(스텁)로 처리됨. 대상을 이미 DAG로 포팅했고 실제 트리거하고 싶을 때만 `경로일부=dag_id` 로 지정 |
| `sql_override_<태스크명>` | 특정 태스크의 SQL을 통째로 교체 | Oracle 문법을 대상 DB 방언으로 바꿀 때 (주로 에이전트가 수리 과정에서 제안) |

폼 위의 ⚠️ 경고는 "이 job에 이런 특이사항이 있어 이렇게 변환한다"는 사전 고지입니다 (순환 구조, 커스텀 달력 등).

---

## 4. 실행 중 화면 읽는 법

- **프로그레스 바** — 생성(~8%) → 로컬 검증(~20%) → 배포/등록(~55%) → 실행(~95%) → 완료.
  실행 구간은 실제 태스크 완료 수 기준입니다. **트리거 직후 1~2분간 "0/N 완료"는 정상**입니다
  (MWAA 스케줄러가 첫 태스크를 워커에 배정하는 데 시간이 걸리고, 워커 1대라 순차 처리)
- **실시간 활동** — 에이전트의 **수행**(파란 카드: 생성/업로드/트리거/수리)과 **생각**(보라 접힘: 로그 검토,
  진단 결론)이 흐릅니다. 우상단 토글로 생각을 숨길 수 있고, 페이지를 떠났다 와도 복원됩니다
- **같은 job 중복 실행은 차단**됩니다 — 진행 중일 때 버튼을 또 누르면 안내가 뜹니다

---

## 5. 실패했을 때 — 에이전트가 하는 일과 사람이 할 일

실패하면 에이전트가 **실패 태스크의 CloudWatch 실행 로그를 읽고 원인을 진단**한 뒤 세 갈래로 갑니다:

1. **스스로 고칠 수 있으면** (잘못된 설정값, 코드 국소 수정) → 자동 수리 후 재시도. 횟수 제한은 없지만,
   같은 수정을 반복 제안하면(진전 없음) 사람에게 넘깁니다
2. **사람만 아는 값이면** → 화면에 질문이 뜹니다:
   - **선택지 카드** 클릭 한 번으로 적용+재개 (에이전트가 후보를 만들어줌)
   - **자연어 입력** — "PNUPB1은 db_pnupb1 커넥션 써줘" 처럼 쓰면 에이전트가 해석해 적용
   - **💬 되묻기** — 결정이 어려우면 먼저 물어보세요. "등록된 커넥션 목록 보여줘", "어떤 걸 추천해?" —
     에이전트가 실제 MWAA 설정을 조회해 근거 있는 추천을 합니다. 몇 번을 물어도 진행은 대기 상태로 유지
   - **중단** — 재시도 없이 원인을 레포트로 남기고 종료
3. **근본적으로 불가능하면** (예: 환경에 패키지 누락, Airflow로 표현 불가) → 원인과 해결 가이드를
   담은 **실패 레포트**를 작성하고 종료

레포트는 두 곳에서 봅니다: 상태줄의 **[📄 레포트 보기]** (즉시), run 페이지의 **레포트 목록** (누적).
성공 레포트에는 변환 결정·실행 결과가, 실패 레포트에는 원인·시도 이력·답변 내역이 담깁니다.

---

## 6. 알아두면 좋은 변환 규칙 (JOBPASS → Airflow)

| JOBPASS | Airflow 변환 |
|---|---|
| Starter | EmptyOperator (시작점) |
| RunProgram / RunScript | simulate: 에코 BashOperator / live: SSHOperator |
| SQL / StoredProcedure | simulate: 에코 / live: SQLExecuteQueryOperator |
| ExecuteJob (타 job 호출) | 매핑 시 TriggerDagRunOperator / 미매핑 시 스텁 |
| Schedule | 태스크가 아니라 DAG의 `schedule`(cron)으로 흡수 |
| Sleep / Hold / ProcessCheck / WebCheck / Condition | sleep / 승인대기 / pgrep / HTTP 체크 / BranchPythonOperator |
| 연결선 `#OK` / `#ERROR` / `#ALL` | 의존성 / trigger_rule=all_failed / all_done |
| **순환 구조** (체크↔Sleep 폴링 루프) | Airflow는 순환 불가 → 역방향 엣지 제거 + retries로 재시도 의미 보존 |
| 중복실행 불가(1) | `max_active_runs=1` |
| taskflag I(비활성) / S(스킵) | DAG에서 제외 / EmptyOperator |
| 날짜 매크로 `$[S=SYSDATE...]$` | Airflow Jinja (`{{ ds_nodash }}` 등) |
| 선행 결과 참조 `$[P=태스크.LastLine]$` | XCom pull |

모든 변환 결정은 미리보기의 "변환 결정 사항"과 레포트에 그대로 기록됩니다.
job 페이지 오른쪽 **변환 매핑 테이블**에서 엑셀 원본 필드 ↔ 생성 태스크를 나란히 대조할 수 있습니다.

### 알려진 제약 (정직한 한계)

- **타임존**: JOBPASS 시간은 KST 암묵 가정이지만 MWAA 기본은 UTC — 스케줄이 9시간 어긋날 수 있습니다.
  운영 적용 전 cron 을 UTC 로 환산하거나 환경 타임존 설정 필요 (개선 예정 항목)
- **N째주 요일 / 영업일 달력** 스케줄은 cron 표현 불가 → 경고 표시, 커스텀 timetable 필요
- **Oracle 전용 SQL**(dbms_random 등)은 MySQL 테스트 DB에서 실행 불가 → 진단이 안내하며,
  `sql_override_*` 로 교체하거나 실 Oracle 연결 시 해소
- **ERROR 분기용 태스크의 failed 는 의도된 동작**일 수 있습니다 (예: ProcessCheck 실패 → 재실행 경로).
  Airflow UI에서 태스크 failed 가 보여도 run 이 success 면 분기 설계상 정상일 수 있으니 레포트의 변환 결정을 확인하세요

---

## 7. 자주 묻는 질문

**Q. 배포했는데 Airflow에 안 보여요** — MWAA 스케줄러가 S3 파일을 읽는 데 1~4분 걸립니다. 시스템이 등록 확인까지 대기하니 화면 진행률을 보세요.

**Q. "0/35 완료"에서 한참 머물러요** — 정상입니다. 워커 배정 지연 + 순차 처리 때문이며, 20초 간격으로 갱신됩니다.

**Q. 실행 검증이 실패로 떴는데 Airflow에서는 성공이에요** — 과거엔 20분 대기 한도 때문에 있었던 현상으로, 지금은 한도가 10시간이라 발생하지 않습니다. 오래된 세션이라면 레포트의 판정 시점을 확인하세요.

**Q. MWAA 링크가 만료됐대요** — 로그인 토큰이 60초 유효입니다. 버튼을 다시 누르면 새 토큰으로 열립니다.

**Q. 같은 job을 다시 포팅하고 싶어요** — 진행 중인 세션이 끝난 뒤 버튼을 다시 누르면 됩니다. 같은 run 안에서는 같은 DAG ID로 덮어써집니다.

---

## 8. 운영/개발자 참고

### 로컬 실행

```bash
.venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8899   # → http://127.0.0.1:8899
```

### EC2 배포 반영

```bash
# EC2(jobpass-agent-web)에서
cd /opt/app && git pull && sudo systemctl restart porting-agent
```

### 코드 구성

| 경로 | 역할 |
|------|------|
| `app/jobpass_parser.py` | 엑셀 → Job/Task 모델 (인코딩 `_D2LF_` 등, relations, 날짜매크로) |
| `app/analyzer.py` | 포팅 가능성 진단, 질문/경고 도출, 순환 검출, dag_id 규칙 |
| `app/dag_generator.py` | DAG 코드 생성 (simulate/live, sql_override, 변환 결정 기록) |
| `app/validator.py` | 로컬 Airflow DagBag 파싱 검증 |
| `app/mwaa_client.py` | S3 업로드, MWAA REST(등록/트리거/상태/로그), 웹 로그인 토큰 |
| `app/porting_agent.py` | **LangGraph 그래프** (생성→검증→배포→실행→진단→수리/질문), 활동 피드 |
| `app/reporter.py` | 성공/실패 레포트 (Bedrock Claude 요약) |
| `app/main.py` / `app/ui.html` | FastAPI API + 웹 UI |
| `analysis/JOBPASS_ANALYSIS.md` | 엑셀 구조·컬럼 다중의미·유형별 매핑 상세 분석 |

### AWS 리소스 (계정 986930576673 / us-east-1)

| 리소스 | 이름 | 용도 |
|---|---|---|
| MWAA | `mwaa-jobpass-poc` (mw1.micro, Airflow 2.11.0) | DAG 실행 환경. **시간당 과금 — POC 종료 시 삭제 권장** |
| S3 | `mwaa-jobpass-poc-986930576673` | DAG 저장 (`dags/`) |
| EC2 | `jobpass-agent-web` (t3.small) | 웹앱 (systemd `porting-agent`) |
| EC2 | `jobpass-poc-NUBLBAT01` (t3.micro) | 배치서버 대역 — JOBPASS 호스트 7종의 스텁 스크립트 보유 |
| RDS | `jobpass-poc-db` (MySQL, db.t3.micro) | DB 대역 — SP 스텁 포함 |
| CloudFront | `E2N8RV7150GSJX` | HTTPS 도메인. EC2 8899 포트는 CloudFront 에서만 접근 허용 |
| Airflow Connections | ssh 7종 (`ssh_nublbat01` 등) + mysql 3종 (`db_pnupb1` 등) | live 모드용 — 전부 위 대역 서버/DB 를 가리킴 |

> ⚠️ 웹 도메인에 인증이 없습니다. URL을 아는 누구나 배포까지 가능하므로 POC 시연 용도로만 사용하세요.
