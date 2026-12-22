# B1 정산 계보 전송 대기열

기본값은 사용 안 함이다. 사용할 때는 B1 Airflow 실행 환경에 로컬 파일시스템으로 마운트한 전용 PVC를 준비한다. SQLite 파일 잠금을 지원하지 않는 네트워크 파일시스템은 사용하지 않는다. DAG 프로세서와 스케줄러의 설정을 맞추고 `B1_LINEAGE_OUTBOX`를 해당 볼륨 안의 절대 경로로 지정한다.

- `B1_LINEAGE_GARAGE_NAMESPACE`와 `B1_LINEAGE_AWS_NAMESPACE`는 카탈로그에 등록된 각 보관 경로의 네임스페이스이다.
- `B1_LINEAGE_POSTGRES_NAMESPACE`와 `B1_LINEAGE_OUTPUT_NAME`은 B1 정산 결과 테이블의 카탈로그 데이터셋 위치이다.
- `B1_LINEAGE_CATALOG_URL`은 HTTPS API base URL이다. `B1_LINEAGE_CATALOG_TOKEN`은 전용 Secret 참조로만 전달한다.
- 봉인·Parquet과 보충본에 대응하는 객체 데이터셋과 `jammy-airflow/b1_settlement` 작업을 카탈로그에서 해석할 수 있어야 한다.

정산 DB 저장 뒤 대기열에 넣는다. 같은 정산 입력 ID는 새 항목을 만들지 않는다. 연결 장애나 미등록 데이터셋이 있으면 항목을 보존한다. 카탈로그 접수가 끝난 뒤 로컬 갱신 전에 프로세스가 종료되면 같은 OpenLineage Run ID를 다시 보낼 수 있으므로, 공용 카탈로그에서 같은 간선이 추가되지 않는지 활성화 전에 확인한다. 전송은 5분마다 최대 20건, 회차당 최대 20초로 제한한다. 카탈로그 응답을 기다리는 동안 SQLite 쓰기 잠금을 잡지 않는다. 미등록 데이터셋은 보존하면서 나머지를 보내고 해당 회차를 실패로 표시한다. 연결 오류가 나면 그 회차의 전송을 멈춘다.

Airflow StatsD에서 `b1_lineage_outbox_pending`, `b1_lineage_outbox_oldest_seconds`를 내보낸다. 오래된 항목이 30분을 넘으면 경보 대상이다. 끈 뒤 이전 표본은 내보내기 만료 설정에 따라 정리된다. DB 커밋 뒤 대기열 쓰기에 실패한 경우 정산은 보존되고 `B1_LINEAGE_ENQUEUE_FAILED`가 기록된다. 같은 입력으로 정산을 재실행하면 저장 행을 늘리지 않고 계보를 다시 등록할 수 있다.

활성화는 [StatsD 매핑 예시](../deploy/helm/lineage-statsd-mappings.example.yml)와 [경보 규칙 예시](../deploy/helm/lineage-alerts.example.yml)를 함께 확인한 뒤 진행한다. 대기 수와 가장 오래된 항목의 시계열은 새 값이 15분 들어오지 않으면 StatsD exporter에서 폐기한다. 작업이 꺼져 있거나 연결된 계보가 없을 때 새 경보를 발생시키지 않는다.
