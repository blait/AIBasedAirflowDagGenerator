# JOBPASS → MWAA DAG 포팅 에이전트 (POC)

JOBPASS 워크플로우 솔루션의 job(엑셀 백업)을 Amazon MWAA(Airflow 2.11) DAG로 포팅하는 웹 기반 에이전트 시스템.

## 무엇을 하나

1. **엑셀 분석** — `JOBPASS_샘플_백업.xlsx` 의 8개 job / 202개 태스크(12개 유형)를 파싱
2. **에이전트 질문** — DAG 생성에 부족한 값(스케줄 cron, 실행모드, SSH/DB Connection, Trigger 대상 DAG 매핑)을 사람에게 질문
3. **DAG 생성** — 유형별 매핑(RunProgram→Bash/SSH, SQL→SQLExecuteQuery, ExecuteJob→TriggerDagRun, Condition→Branch, 순환→retries 변환 등)으로 Airflow 코드 생성
4. **검증** — 로컬 Airflow 2.11(MWAA 동일 버전) DagBag 파싱 + `dags test` 실행 검증
5. **배포** — S3 업로드 → MWAA 등록 확인 → unpause → 트리거 → 실행 결과 확인
6. **레포트** — 성공/실패(사유 포함) 레포트를 Bedrock Claude 요약과 함께 저장, 웹 UI에서 조회

## 실행

```bash
.venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8899
# → http://127.0.0.1:8899
```

## 구성

| 경로 | 역할 |
|------|------|
| `app/jobpass_parser.py` | 엑셀 → Job/Task 모델 (인코딩 `_D2LF_` 등, relations, 날짜매크로) |
| `app/analyzer.py` | 포팅 가능성 진단, 질문/경고/블로커 도출, 순환 검출 |
| `app/dag_generator.py` | DAG 코드 생성 (simulate/live 모드, 변환 결정 기록) |
| `app/validator.py` | 로컬 Airflow DagBag 파싱 검증 |
| `app/mwaa_client.py` | S3 업로드 + MWAA invoke-rest-api (등록/트리거/상태) |
| `app/reporter.py` | 성공/실패 레포트 생성 (Bedrock 요약) |
| `app/porting_agent.py` | LangGraph 에이전트 루프 (검증→진단→수리, human-in-the-loop interrupt) |
| `app/main.py`, `app/ui.html` | FastAPI + 웹 UI |
| `analysis/JOBPASS_ANALYSIS.md` | 엑셀 구조/유형별 매핑 분석 문서 |
| `generated_dags/` | 생성된 DAG 파일 |
| `reports/` | 포팅 레포트(JSON) |

## AWS 리소스 (계정 986930576673 / us-east-1)

- MWAA: `mwaa-jobpass-poc` (mw1.micro, Airflow 2.11.0, PUBLIC_ONLY)
- S3: `mwaa-jobpass-poc-986930576673` (`dags/`)
- IAM: `mwaa-jobpass-poc-exec`
- 네트워크: 기존 VPC `vpc-001dae1eabbb99ac8` 프라이빗 서브넷 2개 + SG `sg-069082f2dbeec3619`

## 실행 모드

- **simulate** (기본): 원격 배치서버/Oracle DB 없이 DAG 구조·분기·스케줄을 MWAA에서 검증.
  RunProgram/SQL 등은 원본 명령을 에코, Sleep 은 10초로 압축, Hold 는 자동 승인.
- **live**: 질문으로 받은 Connection 매핑으로 SSHOperator/SQLExecuteQueryOperator 실제 실행 코드 생성.
  (실 서버·DB 접근 정보가 필요하므로 POC 검증은 simulate 로 수행)

## 알려진 변환 규칙/제약

- JOBPASS 순환(예: ProcessCheck↔Sleep 폴링 루프)은 Airflow에서 불가 → back-edge 제거 + 대상 태스크 retries 로 의미 보존 (레포트에 기록)
- ExecuteJob 대상 job 이 백업에 없으면 스텁 처리(질문으로 dag_id 매핑 가능)
- Schedule 태스크는 DAG `schedule`(cron) 로 흡수. N째주/영업일 달력은 커스텀 timetable 필요(경고로 표시)
- taskflag I(비활성)=제외, S(스킵)=EmptyOperator
