# B1 제어 이력 적재 배포와 첫 시험

`b1_control_history`는 JetStream에서 지시·ACK를 읽어 DB에 보존한다. `b1_settlement`는 보존된 정상 이력과 같은 시간 구간의 마감 계량을 대조한다. 첫 시험은 수동 실행으로 진행한다.

## B 인수 이력의 별도 적재

`b1_takeover_control_history`는 기존 이력 DAG와 별도 실행된다. 최초 생성 시 일시정지 상태다. Site B는 같은 `js-b1` 접속에서 B의 JetStream API 도메인 `jammy-b`로 조회한다. 해당 스트림에 별도 durable pull consumer와 명시적 ACK 권한을 준비한다. 기존 A 적재의 `B1_JETSTREAM_DOMAIN`과 `B1_CONTROL_HISTORY_CONSUMERS`는 그대로 둔다.

| 배포 값 | 용도 |
| --- | --- |
| `B1_TAKEOVER_CONTROL_HISTORY_ENABLED` | 기본 비활성. `true`를 명시해야 수동·예약 실행 모두 적재한다. |
| `B1_TAKEOVER_CONTROL_HISTORY_DOMAIN` | 승인된 B 전용 JetStream API 도메인. B 적재 활성화 시 필수이며 일반 적재의 도메인으로 대체하지 않는다. |
| `B1_TAKEOVER_CONTROL_HISTORY_STREAM` | 기존 정기 적재 매핑과 분리한 승인된 B 제어 스트림 이름. |
| `B1_TAKEOVER_CONTROL_HISTORY_CONSUMER` | 지정 스트림에서만 쓰는 승인된 durable pull consumer 이름. |
| `B1_TAKEOVER_CONTROL_HISTORY_SCHEDULE` | 활성화 후 사용할 별도 cron. 비워 두면 첫 회차를 수동 실행할 수 있다. |

스케줄러·DAG 프로세서·작업 실행기에 필요한 값을 동일한 Git 관리 배포 설정으로 배포한다. 접속 인증은 기존 Secret 참조를 사용하고, 실제 권한 범위를 적용 전에 확인한다. 차트의 환경 변수 목록이 교체될 수 있으므로 최종 렌더에서 A 적재와 정산에 필요한 기존 항목의 보존 여부를 확인한다.

첫 회차에는 별도 시험 스트림과 격리 B1 DB를 사용한다. `jammy-b`가 아닌 이벤트는 커밋·ACK 없이 적재를 차단한다. 정상 B 이벤트는 DB 커밋 후 ACK를 보내고, 동일 이벤트 재전달에서 이벤트 행이 늘지 않는지 확인한다. 정산 참조에는 실제 브로커가 발급한 스트림·순번을 사용한다. B 스트림 또는 consumer 조회 실패 중에도 정기 A DAG가 성공하는지 별도로 관측한다.

중지할 때는 B 전용 DAG를 일시정지하고 배포 설정의 활성값을 제거한다. 원래 이미지로 돌아가야 할 때는 Git에 기록된 승인 버전으로 되돌린다. 이미 저장한 A·B 이력과 브로커 참조는 보존한다.

## DB와 적재 권한

1. 대상 DB와 전용 이력 스키마를 확인한다. 최초 설치에는 스키마 소유자가 [정상·참조 테이블](../sql/b1_control_history.sql)과 [격리 테이블](../sql/b1_control_history_quarantine.sql)을 순서대로 적용한다. 기존 설치는 [읽기 전용 사전 조회](../tools/b1-history-permissions-check.sql)로 테이블·소유권 상태를 확인하고 누락된 단계만 적용한다.
2. [권한 SQL](../sql/b1_control_history_access.sql)에 `history_database`, `history_schema`, `history_writer`, `history_reader`를 지정한다. 적재 로그인은 원본·참조·격리 테이블을 조회하고 추가한다. 기존 정산 로그인은 정상 원본·참조의 조회 권한을 받는다. 서로 다른 로그인으로 연결하며, 권한 SQL이 대상 DB와 역할 상속을 확인한다.
3. JetStream 주소·도메인은 배포 설정으로 전달한다. 접속용 사용자명과 비밀번호, 적재 DB DSN은 Secret으로 연결한다. 기존 정산 DB와 Garage CA·자격 증명도 유지한다. LocalExecutor에서는 태스크가 스케줄러 환경을 상속하므로 DB 로그인 분리와 태스크별 자격 증명 격리는 별도다.
4. 적재 계정에 지정된 pull consumer의 정보·요청과 ACK·응답에 필요한 권한이 있는지 확인한다. 격리 원본에는 입력 바이트가 들어가므로 조회 권한·보존 기간·정정 담당을 운영 범위에 맞춘다.

## Helm 확인과 배포

[예제 values](../deploy/helm/values-control-history.example.yaml)는 스케줄러 환경 변수 목록 전체를 정의한다. Helm은 이 목록을 항목별로 병합하지 않으므로 배포용 values에서 기존 Garage CA 마운트·정산 결과 DB 참조와 필요한 이력 적재 설정을 함께 유지한다.

공개 예제를 렌더링하거나 서버에 적용할 때는 배포 환경의 Secret과 consumer 매핑을 각각 준비한다. 저장소에 포함된 이미지 digest는 렌더링 검증용이다. 배포에는 승인된 이미지 digest를 지정한다. 기존 Airflow 릴리스의 직전 리비전과 서비스 상태를 기록하고 서버 dry-run 뒤 적용한다. API 서버·스케줄러·DAG 프로세서가 준비됐고 두 DAG의 로딩 오류가 없는지 확인한다.

## 처음 연결할 데이터

1. 새 시험 consumer를 준비하고 새 메시지부터 받도록 시작 위치를 정한다. 명시적 ACK를 사용하고, 첫 시험 지시가 발행되기 전에 준비한다. 과거 이력 일괄 적재의 범위는 별도로 확정한다.
2. 시험 설비 한 대·한 UTC 시간의 지시와 대상 설비 ACK를 받아 이력 DAG를 실행한다. 정상 원본·참조 또는 격리 원본이 커밋된 뒤 ACK가 처리되는지 확인한다. 재처리에서 입력이 추가로 저장되지 않는지도 대조한다.
3. 같은 시간의 봉인, manifest, Parquet를 확인한다. 정산 실행 입력 도구 [`prepare-b1-first-run.py`](../tools/prepare-b1-first-run.py)에 승인된 봉인 키, 시간, 설비 ID, 지시 ID를 준다. 실제 지시·ACK와 마감 근거가 갖춰지면 같은 설정으로 정산을 두 번 실행해 첫 저장 1건과 재실행 추가 0건을 확인한다.
4. 문제가 있으면 이력 DAG를 일시 중지하고 직전 Helm 리비전으로 복구한다. 보존된 원본과 결과는 재현에 사용한다. 시험이 끝나면 시험 전용 consumer와 임시 실행 설정을 정리한다.

## 로컬 재현

`scripts/verify-first-history-window.py`는 임시 PostgreSQL과 루프백 NATS를 사용한다. 인증을 분리해 시험하려면 `--nats-auth`, 다른 설비의 ACK와 대상 설비의 지연 ACK를 시험하려면 `--multi-asset`을 사용한다. `--postgres-bin`과 `--nats-server`에 로컬 바이너리 경로를 지정한다. 예상 결과는 대상 설비 ACK 전 정산 0건, ACK 후 첫 저장 1건과 동일 입력 재실행 추가 0건이다.
