# JOBPASS 샘플 백업 분석 (JOBPASS_샘플_백업.xlsx)

분석일: 2026-07-20 / 시트: `Job Lists` (214행 × 48열)

## 1. 파일 구조

- 1행: 빈 행, 2행: 한글 설명 헤더, 3행: 영문 필드명 헤더, 4행~: 데이터
- 행 유형 (`gubun` 컬럼): `DIR`(폴더, 1건) / `JOB`(작업, 8건) / 빈값(TASK, 202건)
- TASK는 자신이 속한 JOB의 `name`을 C열(`name`)에 가지고 있음
- 컬럼 의미는 행 유형과 `errorincharge_taskgubun`(태스크 유형)에 따라 **다중 의미** (col1~col24 = Y~AV열)

## 2. JOB 목록 (8건, 전부 activegubun='I' 비활성 상태로 백업됨)

| # | JOB명 | 태스크수 | 패턴 |
|---|-------|---------|------|
| 1 | CopyOf01-nubl_fdh_SlinFdhJrnlCrteJob_[FDH-JRNL 생성] | 101 | Starter → 100개 RunProgram 병렬 (FDHB_00~98) |
| 2 | CopyOf34_QA BIF검증및분리_현업QA파일생성 | 29 | ExecuteJob/RunScript/Hold 혼합 분기 체인 |
| 3 | CopyOfConditionTest | 5 | SQL → Condition 분기(OK/ERROR) → RunProgram |
| 4 | CopyOfFLSO_BS_DID번호이동 착신전환재요청 | 5 | Schedule(10분주기) → ProcessCheck ↔ Sleep **순환!** |
| 5 | CopyOfPMPB_[당월정산] 서비스별 상품정산 정규작업 | 36 | Schedule(매월16일) → RunProgram 긴 체인+병렬 |
| 6 | CopyOfTOSS_BATCH_CD_MAPPING_연동 | 3 | Schedule(매일02:10) → StoredProcedure×2 |
| 7 | CopyOfendday8 | 21 | Schedule(매일08:50) → SQL/ExecuteJob 팬아웃 + Sleep4h 체인 |
| 8 | CopyOf디즈니_ottp_edisCode | 2 | Schedule(01:00) → WebCheck(HTTP) |

## 3. 태스크 유형별 핵심 필드 (202 태스크)

| 유형 | 수 | 핵심 필드 | Airflow 매핑(안) |
|------|----|-----------|------------------|
| RunProgram | 138 | col1=에이전트(호스트), col2=실행프로그램 경로, col4=쉘사용자, col9=쉘종류, params=파라미터(;구분) | SSHOperator (테스트: BashOperator) |
| ExecuteJob | 23 | col1=대상작업 전체경로, col2=중복실행여부 | TriggerDagRunOperator |
| SQL | 11 | col1=DB명, col2=쿼리(_D2LF_ 인코딩), H=선행후 대기초, I=최대실행분 | SQLExecuteQueryOperator |
| RunScript | 8 | col1=에이전트, col6=사용자, col9=스크립트(_D2LF_ 인코딩), col2=파일배포옵션 | BashOperator/SSHOperator (인라인 스크립트) |
| Schedule | 5 | col3=Y(매일)/U(사용자정의), col4~5=시작/종료일, col7=시간정보(HH:MM~HH:MM#간격분), col9=요일별, col10=요일+주별(2W5), col11=날짜별(일), col12=지정날짜 | DAG schedule (cron) |
| Sleep | 4 | H열=대기시간(초) | TimeDeltaSensor/BashOperator sleep |
| Hold | 4 | col1=최대대기시간, col2=초과시액션(Error/JOB Kill/OK), col10=담당자ID | 승인 대기 센서 (Variable/수동) |
| Starter | 3 | relations만 보유 | EmptyOperator (시작노드) |
| StoredProcedure | 2 | col1=DB명, col3=소유자, col4=타입(S:SP/P:패키지), col5=패키지명, col6=SP명 | SQLExecuteQueryOperator(CALL) |
| ProcessCheck | 2 | col1=에이전트, col2=검색문자열 | SSH/Bash pgrep 체크 |
| WebCheck | 1 | col2=URL, col3=인코딩, col4=점검방법(C/H), col5=응답코드 | HttpSensor/PythonOperator |
| Condition | 1 | overtimekill_okconditions=정상조건(태스크#코드#연산#값), relations의 #OK/#ERROR로 분기 | BranchPythonOperator |

## 4. 공통 문법/인코딩 규칙

- **relations** = `후행태스크명#조건;...` 조건 ∈ {OK, ERROR, ALL} → DAG 엣지 (ERROR → trigger_rule 분기)
- **인코딩 문자**: `_D2LF_`=개행, `_D2SHARP_`=#, `_D2SCOL_`=; (셀 내 특수문자 이스케이프)
- **날짜 매크로**: `$[S=SYSDATE.YYYYMM]$`=실행일 YYYYMM, `$[S=SYSDATE.M.-1.YYYYMM]$`=1개월 전 YYYYMM, `$[S=SYSDATE.M.0.YYYYMMDD]$`=당일 YYYYMMDD → Airflow Jinja 매크로로 치환
- **오류/정상조건**: `#코드#연산#값##Y;` 예) `#ExitCode#!=#0##Y;`(exit code 0 아니면 오류), `#LastLine#>#0##Y;`(SQL 결과 마지막행 > 0)
- **Schedule col7**: `00:00~23:50#10;` = 00:00~23:50 동안 10분 간격, `08:50~08:50#0;` = 매일 08:50 1회
- **JOB 레벨**: K열 A/I=활성/비활성, N열=중복실행(0허용/1불가), L+V열=예상실행시간+초과, AL열=작업종료 제한시간, P열=SMS통보(조건#순번#ID)

## 5. 포팅 시 주의사항 (실패/제약 후보)

1. **순환 그래프**: FLSO job의 ProcessCheck→Sleep→ProcessCheck 루프 — Airflow는 DAG(비순환)만 허용 → 센서+재시도(poke)로 재설계 필요, 1:1 포팅 불가
2. **Hold(수동승인)**: MWAA에 기본 승인 UI 없음 → Variable/외부신호 기반 센서로 대체, 초과시 액션(JOB Kill 등) 의미 변환 필요
3. **ExecuteJob 대상 미존재**: 참조하는 대상 JOB(`/Job lists/유큐브차세대/...`)이 이 백업에 없음 → 대상 DAG id 매핑 필요(사람에게 질문)
4. **에이전트 호스트**(NUBLBAT01, POSSBAT02 등)와 **DB명**(PNUPB1, NUAR1, EDIS)은 실 인프라 정보 → Airflow Connection 매핑을 사람에게 질문
5. **Oracle 전용 SQL**(systimestamp, dbms_random 등) → 테스트 DB에서 실행 불가할 수 있음
6. **10분 주기 Schedule + 긴 Sleep 체인**: Airflow에선 스케줄 주기와 태스크로 분리 재설계
