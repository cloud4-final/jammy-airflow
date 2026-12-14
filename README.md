# JAMMY Airflow

B1 Airflow의 계량·지시 대조용 시험 DAG와 실행 환경이다. 합성 발전소 2곳의 15분 계량 Parquet 8행과 같은 시간대의 지시·ACK 2건을 처리한다. 같은 입력을 다시 실행하면 결과 2행을 유지한다.

| 경로 | 내용 |
| --- | --- |
| `dags/` | 모의 재실행용 `b1_replay_smoke`, 이력 적재용 `b1_control_history`, 정산용 `b1_settlement` |
| `tools/` | manifest 해시 검사, 재실행 결과 대조, 계량 집계·저장 |
| `fixtures/synthetic/` | 입력 ID와 파일 해시가 고정된 합성 Parquet·JSON |
| `Dockerfile` | Airflow 3.2.2, Node.js 24.22.3, PyArrow 26.0.1, DAG가 포함된 Linux amd64 이미지 정의 |
| `deploy/helm/` | Airflow 차트 1.22.0 시험 values 및 이미지 설정 예시 |

## 로컬 재현

로컬 개발에는 Python 3.14 가상환경과 Node.js 24를 사용한다. 프로젝트 루트에서 아래 명령을 실행한다. 배포 이미지의 Python은 Dockerfile의 Airflow 베이스 이미지에서 결정된다.

```sh
python3.14 -m venv .venv
. .venv/bin/activate
python -m pip install 'apache-airflow==3.2.2' \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.14.txt
python -m pip install -r requirements.txt -r requirements-settlement.txt
python -m pip check
sh scripts/run-local-smoke.sh
```

임시 폴더에서 Airflow 메타데이터와 시험 결과 SQLite를 분리해 실행한다. 성공 기준은 Airflow 실행 2회 성공, 신규 저장 `[2, 0]`, 실제 결과 2행, 대조 `match`다. 로그와 결과 JSON은 출력된 증거 폴더에서 확인한다.

```sh
sh scripts/run-local-smoke.sh recovery
```

`recovery`는 이 기준선을 먼저 실행한 뒤 빈 결과 DB 두 개에서 커밋 직전과 직후에 각각 실패를 일으킨다. 실패한 실행과 재실행의 상태, 실제 저장 건수, 기준선과의 대조 결과는 `recovery-summary.json`에 남는다. 실패 설정은 시험 환경의 `B1_ENABLE_FAILURE_TESTS=1`과 실행별 `b1_failure_stage`가 함께 있을 때만 적용된다.

```sh
sh scripts/run-local-smoke.sh retries
```

`retries`는 같은 Run에서 일시 타임아웃 후 복구, 최대 재시도 2회 후 최종 실패, 복사한 manifest의 SHA-256 불일치로 즉시 중단을 각각 확인한다. Airflow 시도 이력·결과 건수·최종 실패 기록은 `retry-summary.json`과 각 시험 폴더에 남긴다. 실패 알림은 시험 폴더의 JSON과 Airflow 로그로 확인한다.

## 이미지와 Helm 로컬 확인

Docker를 사용할 수 있는 환경에서 Linux amd64 이미지로 빌드한다.

```sh
docker build --platform linux/amd64 -t jammy-airflow:b1-smoke .
docker run --rm --platform linux/amd64 jammy-airflow:b1-smoke \
  bash -ec 'node --version && python -c "import pyarrow.parquet" && test -f /opt/airflow/dags/b1_replay_smoke.py'
```

렌더링은 `values-image.example.yaml`의 예시 이미지 참조를 사용한다.

```sh
helm template airflow-b1 airflow --repo https://airflow.apache.org --version 1.22.0 \
  --namespace airflow-test \
  -f deploy/helm/values-airflow-test.yaml -f deploy/helm/values-image.example.yaml
```

배포용 이미지에는 DAG, 런타임과 고정 입력이 포함된다. 시험 결과는 스케줄러의 로그 PVC 아래 `jammy-b1-replay`에 기록된다. Helm 설정은 별도로 준비된 `example-airflow-bootstrap` Secret의 이름과 키를 참조한다. 실제 배포 설정에는 승인된 이미지 저장소 경로와 digest를 지정한다. [공식 Airflow DAG 관리](https://airflow.apache.org/docs/helm-chart/1.22.0/manage-dag-files.html)

다음 검증의 입력·측정 지점·통과 기준은 [B1 복구 실험 설계](docs/recovery-experiment.md)에 있다.

## B1 정산 DAG와 시험 스키마

`b1_settlement`는 지시 한 건과 태양광 설비 한 대를 대조한다. Garage의 시간별 `_SEALED-*.json`이 지정한 Parquet와 객체별 `*.manifest.json`을 읽고 SHA-256·건수·스키마와 파일의 UTC 시간대가 일치하는지 확인한다. 운영 검증은 `b1_control_history` DAG에서 JetStream 메시지를 이력 DB에 먼저 보존한 뒤, 정산 DAG가 `db-b1`에서 같은 이력을 읽는 순서로 진행한다. [마감 파일 계약](https://github.com/cloud4-final/jammy-application/blob/main/contracts/BATCH_HANDOFF.md) · [제어 이벤트 계약](https://github.com/cloud4-final/jammy-application/blob/main/contracts/CONTROL_EVENTS.md)

환경별 접속 설정을 Airflow LocalExecutor의 스케줄러에 연결한다.

| 설정 | 시험 값 또는 참조 |
| --- | --- |
| 스케줄러 배치 | 배포 설정의 노드 선택자로 고정 |
| `B1_GARAGE_ENDPOINT`, `B1_GARAGE_BUCKET`, `B1_GARAGE_REGION` | `https://garage.example.invalid`, `example-meter`, `garage` |
| Garage 자격 증명과 CA | 읽기 전용 Secret `example-garage-read`을 SDK 자격 증명에 연결. ConfigMap `garage-ca`의 `ca.crt`를 마운트하고 경로를 `AWS_CA_BUNDLE`에 지정 |
| `B1_JETSTREAM_URL`, `B1_JETSTREAM_DOMAIN` | JetStream 직접 조회 시험의 접속 정보와 배포 설정의 도메인 |
| `B1_CONTROL_HISTORY_SCHEMA` | `db-b1` 이력 조회용 선택 설정. 생략하면 `B1_SETTLEMENT_SCHEMA`를 사용한다. |
| PostgreSQL 환경 변수, `B1_SETTLEMENT_SCHEMA` | `example-postgres-writer`의 `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`와 `settle_test`. 로컬에서는 `B1_SETTLEMENT_DSN`을 사용할 수 있다. |
| `B1_SETTLEMENT_ALERT_WEBHOOK` | 팀 알림을 연결할 경우에만 HTTPS 웹훅을 Secret으로 주입 |

[`values-settlement.example.yaml`](deploy/helm/values-settlement.example.yaml)에 확인한 Garage·DB Secret 키와 CA 연결을 반영했다. JetStream 직접 조회 시험은 조회 계정의 접속 정보를 `example-jetstream-reader` Secret에 준비한 뒤 실행한다. `sql/b1_settlement_results.sql`은 `psql -v ON_ERROR_STOP=1 -v settlement_schema=settle_test -f sql/b1_settlement_results.sql`로 스키마 소유자가 최초 적용한다. 다른 역할로 태스크를 실행하는 경우 해당 역할에는 스키마 `USAGE`와 결과 테이블 `SELECT`, `INSERT`가 필요하다.

수동 실행 설정에는 다음 형식으로 확인된 실제 마감 키와 B1 스트림 내 시퀀스를 지정한다. 아래 값은 형식 예시다.

```json
{
  "hour": "2026-12-02T04:00:00Z",
  "instruction_id": "test-instruction-id",
  "asset_id": "registered-test-asset",
  "seal_keys": ["jammy-a/raw/profile=solar/dt=2026-12-02/hour=04/_SEALED-ingest-a1.json"],
  "history_refs": [
    {"stream": "evt-instruction", "sequences": [101]},
    {"stream": "evt-status", "sequences": [205]}
  ]
}
```

정각을 넘는 지시는 `hour`에 지시가 시작된 UTC 시간대를 지정하고, `seal_keys`에 지시 유효 구간이 걸치는 모든 시간대의 마감 키를 넣는다. 예를 들어 UTC 00:52–01:04라면 `hour=00:00Z`와 00시·01시 봉인 키를 쓴다. 종료 시각이 정각이면 적용 구간의 끝이 열린 구간이므로 그 직전까지의 봉인을 쓴다. 설비별 실행과 결과는 한 건씩 유지한다.

기존 DB에는 결과 테이블 소유자가 [다중 시간대 마이그레이션](sql/b1_settlement_multi_hour.sql)을 적용한 뒤 새 DAG 이미지를 배포한다. 새 설치에는 `sql/b1_settlement_results.sql`을 쓴다. `sealed_hour`는 첫 봉인 시간대이고, `sealed_until`은 여러 시간대를 처리할 때 마지막 봉인의 종료 시각을 담는다. 기존 한 시간 실행의 입력 ID는 유지된다. [적용 전후 쿼리와 원복 절차](docs/settlement-multi-hour-migration.md)에 따라 DB와 DAG를 확인한다.

시퀀스는 B1에 저장된 메시지의 스트림 번호다. `instruction.received`와 대상 설비의 `command.result`를 포함한다. 적용 구간은 `[max(valid_from, sent_at), valid_until)`이다. 감축량 판정을 하려면 검증된 `baseline_kw`, 그 근거인 `baseline_reference`, 계량 주기 `sample_period_seconds`를 지정한다. 시험 계산은 기준 출력에서 구간 내 계량 평균을 뺀 값과 설비의 지시 감축량을 비교한다. 기준 출력·계량 범위·ACK가 불충분하면 판정 보류와 사유를 저장한다.

R2와 같은 5초 시험에서 확인된 시각 편차를 허용하려면 실행 설정에 `"sample_period_seconds": 5`와 `"metering_gap_tolerance_ms": 500`을 지정한다. 허용치는 0–500ms 정수이며, 생략하거나 0이면 기존 검사·입력 ID가 유지된다. 양끝 검사에는 5초를 유지하고 연속 표본 사이만 최대 5.5초로 검사한다. 더 긴 공백에서는 `incomplete_metering`으로 보류한다. 표본의 시간·값과 감축 산식은 그대로 사용한다.

허용치를 사용한 실행은 `details.inputs.metering_gap_policy`에 검사 버전과 허용치를 기록해 입력 ID 계산에 포함한다. `details.metering_gap_diagnostics`에는 최대 간격과 명목 주기·허용 한도 초과 횟수를 기록한다. 재실행에는 처음과 같은 허용치와 `expected_input_id`를 사용한다. 이미 저장한 판정을 다른 허용치로 다시 평가할 때는 기존 정정 절차를 따른다.

입력 확인과 결과 저장은 별도 태스크다. 저장 재시도는 같은 Run에서 앞 태스크가 만든 입력 버전과 결과를 그대로 사용한다. 일시 장애는 처음 이후 최대 두 번 재시도하고, 한도까지 실패하면 `replay_pending`을 로그에 남긴다. 해시·스키마·권한·결과 충돌은 재시도 없이 `blocked`를 기록한다. 웹훅을 연결하면 최종 실패도 발송한다.

같은 입력은 결과 내용까지 일치하면 추가 저장 0건으로 끝난다. 결과에 기록된 `input_id`를 재실행의 `expected_input_id`로 넘기면 원본 교체를 감지할 수 있다. 정정 입력을 저장할 때는 `supersedes_input_id`로 현재 버전을 지정하고 이전 행을 보존한다.

### 보존된 제어 이력 조회

실제 A 제어 이벤트는 `control-jammy-a`에서 발행된다. 운영 시험에는 먼저 보존한 스트림 이름과 시퀀스를 `history_refs`에 넣고, 실행 설정에 `"history_source": "db-b1"`을 추가한다. DB에서는 요청한 이력이 모두 보존됐을 때만 대조한다. 기존 실행의 `history_source` 기본값은 `jetstream`이다. 같은 B1 참조·이벤트·계량을 사용하면 이력 조회 경로와 무관하게 입력 ID가 같다.

[`b1_control_history.sql`](sql/b1_control_history.sql)은 원본 JSON 이벤트를 `event_id`로 보존하고, B1의 `(stream, stream_sequence)`를 별도 참조로 연결한다. 적재 서비스가 같은 이벤트를 다시 받아도 최초 원본 한 건만 남긴다. 같은 ID에 다른 본문이 오거나 기존 시퀀스가 다른 이벤트를 가리키면 트랜잭션을 중단한다. 스트림을 재생성해 시퀀스를 다시 쓰는 경우에는 새 이름으로 입력 참조 범위를 나눠야 한다.

### 운영 이력 적재 DAG

`b1_control_history`는 일시정지로 등록되고, 기본값은 수동 실행이다. 스케줄러와 DAG 프로세서에 `B1_CONTROL_HISTORY_SCHEDULE`(예: `*/2 * * * *`)을 주면 그 주기로 자동 실행된다. 동시 실행은 1개, 밀린 회차는 건너뛰며 한 Run은 90초를 넘기면 실패로 끝난다. 운영자가 미리 준비한 durable pull consumer에 연결하고, 한 Run에서 consumer당 최대 25건을 읽는다. 정상 메시지는 원본 행과 B1 시퀀스 참조를 함께 커밋한 뒤 ACK를 확인한다. 같은 ID에 다른 본문이나 잘못된 입력은 [격리 테이블](sql/b1_control_history_quarantine.sql)에 원본 바이트·스트림·시퀀스·오류 코드·SHA-256을 커밋한 뒤 ACK하고 다음 건을 읽는다. 격리에는 `(stream, stream_sequence, payload_sha256)`를 사용하므로 재전달돼도 한 행만 남는다. 격리된 데이터는 정산 입력을 조회하는 테이블에 들어가지 않는다.

정상 저장이나 격리 저장에 실패하면 ACK 없이 오류를 처리한다. 일시적 DB 오류는 Airflow 재시도 대상이다. 전송 후 ACK 확인이 끊긴 메시지는 재수신할 때 기존 정상 행·참조 또는 격리 행을 재사용한다. 연결·권한·설정 오류는 이벤트의 영구 오류와 따로 처리한다. 격리 발생은 `B1_HISTORY_QUARANTINED` 로그의 참조와 오류 코드를 사용해 조사한다. 원본은 격리 테이블의 접근 권한으로 관리한다.

`B1_CONTROL_HISTORY_RESULT`에 스트림별 삽입·중복·격리·재전달·ACK 건수, 실행 전후의 미전달·미확인 건수, 메시지 수신 후 DB 커밋까지의 최대 시간이 남는다. 시작과 종료 시점에 대기 중인 메시지가 있는데도 한 건도 받지 못하면 재시도한다. 이 시간에는 브로커 대기나 실행 예약 대기가 들어가지 않는다.

| 적재 설정 | 값 |
| --- | --- |
| `B1_CONTROL_HISTORY_NATS_URL`, `B1_JETSTREAM_DOMAIN` | JetStream 주소와 배포 도메인. |
| `B1_CONTROL_HISTORY_NATS_USER`, `B1_CONTROL_HISTORY_NATS_PASSWORD` | 적재 계정 사용자명과 비밀번호를 Secret에서 함께 전달한다. 기존 자격 증명이 포함된 URL 방식도 지원한다. |
| `B1_CONTROL_HISTORY_CONSUMERS` | 스트림 → 사전에 생성된 consumer 매핑. 형식 예시 `{"evt-instruction":"b1-history-instructions","evt-status":"b1-history-status"}`. |
| `B1_CONTROL_HISTORY_SCHEMA` | 담당자가 적용한 적재 스키마. 정산에서 같은 스키마를 조회한다. |
| `B1_CONTROL_HISTORY_SCHEDULE` | 선택. 이력 DAG 실행 주기(cron). 비우면 수동 실행만 한다. |
| `B1_CONTROL_HISTORY_WRITER_DSN` | 해당 스키마의 `USAGE`와 이력·참조·격리 테이블의 `SELECT`·`INSERT`를 가진 적재 계정 DSN. Secret을 사용한다. |

이력 스키마에 `b1_control_history.sql`을 처음 적용한 뒤 같은 스키마에 `b1_control_history_quarantine.sql`을 적용한다. 기존 이력 스키마에는 격리 SQL만 추가한다. 적재 계정은 지정 consumer의 `CONSUMER.INFO`, `CONSUMER.MSG.NEXT`, 해당 consumer의 ACK와 응답 수신에 필요한 권한을 사용한다. consumer는 명시적 ACK 설정을 사용한다. 정산 계정에는 정상 원본·참조 테이블의 `SELECT`를 부여한다. 현재 Helm 시험 설정은 기존 직접 조회 시험용이다. 공유 환경 배포 전에는 실제 B1 수신 스트림, consumer 설정, 격리 보존·처리 기준, 이력 스키마·권한을 확인한다.

### 정산 테이블 소유권과 쓰기 권한

DB 관리자는 로그인할 수 없는 소유자 역할에 정산 전용 스키마와 결과 테이블의 소유권을 부여한다. Airflow는 대상 DB에 이미 접속할 수 있는 쓰기 계정으로 스키마의 `USAGE`와 결과 테이블의 `SELECT`, `INSERT`를 사용한다. 정정도 새 행을 추가해 이전 결과를 보존한다.

기존 결과 테이블의 소유권과 권한을 나누려면 DB 관리자가 대상과 적용 범위를 확인한 뒤 아래 예시의 값을 환경에 맞춰 지정한다.

```sh
psql -X -d example_settlement_db \
  -v settlement_database=example_settlement_db \
  -v settlement_schema=settle_test \
  -v settlement_owner=example_settlement_owner \
  -v settlement_writer=example_settlement_writer \
  -f sql/b1_settlement_writer_access.sql
```

기본 변경 범위는 정산 전용 스키마와 `b1_settlement_results`다. 기존 쓰기 계정이 DB 소유자이며 해당 DB의 소유권 이전까지 승인된 경우에는 위 명령에 `-v settlement_transfer_database_owner=on`을 추가한다. 이 옵션은 명시한 DB 한 곳의 소유권을 옮기고 해당 계정에 접속 권한을 부여한다. DB 소유자가 쓰기 계정 또는 이미 지정된 소유자 역할이라는 전제가 맞아야 적용된다.

쓰기 계정에 DB나 다른 스키마의 `CREATE`, 또는 결과 변경 권한이 남으면 트랜잭션을 되돌린다. 다른 역할과 `PUBLIC`을 통한 권한도 검사한다. 오류가 나면 기존 권한의 출처와 사용처를 확인한 뒤 관리자와 조정하거나 정산 전용 접속 계정을 사용한다. 적용 전에 대상의 기존 소유자와 권한 목록을 남겨두면 완료 후의 원복에도 사용할 수 있다.

### 아이맥 검증

Airflow·PyArrow 가상환경에서 `requirements-settlement.txt`를 설치하고, 로컬 PostgreSQL의 `initdb`, `pg_ctl`, `psql`이 있는 디렉터리를 지정한다.

```sh
python scripts/verify-local-settlement.py --postgres-bin /path/to/postgresql/bin
```

`python scripts/verify-multi-hour-settlement.py --postgres-bin /path/to/postgresql/bin`으로 두 시간대 정산, 기존 테이블 마이그레이션, 동일 입력 재실행을 격리된 PostgreSQL에서 확인한다.

시험은 계약 형식의 로컬 Parquet·manifest·제어 이벤트와 임시 Unix 소켓의 PostgreSQL을 사용한다. Airflow 같은 Run의 재시도, 동일 입력 재실행, 커밋 직후 응답 유실, 영구 장애·해시 불일치, 동시 저장과 정정 버전을 확인한다. 별도 시험 DB에서는 권한 분리 후 쓰기 계정으로 저장·재실행·정정을 검증하고 대상 테이블의 DDL과 수정·삭제가 거부되는지 확인한다. 결과는 임시 폴더의 `settlement-summary.json`에 남긴다.

적재 DAG도 함께 검증하려면 위 명령에 `--nats-server /path/to/nats-server`를 추가한다. 시험용 JetStream은 루프백에서만 열린다. 결과 JSON의 `control_history_ingest`에서 정상 DAG 실행, DB 실패와 ACK 확인 실패 뒤 재전달, 격리의 중복 방지를 확인한다. `postgres_outage`에는 혼합 메시지를 적재하던 중 시험용 PostgreSQL을 내렸다 올린 시각, 재기동 이후 첫 커밋과 마지막 ACK까지의 시간, 복구 후 대기·미확인 건수가 남는다.

아이맥에서 Airflow CLI로 새 DAG를 직접 불러올 때는 저장소 루트를 `PYTHONPATH`에 포함한다. Dockerfile은 정산 모듈을 DAG 디렉터리와 별도로 복사하고 이미지의 Python 경로에 등록한다.
