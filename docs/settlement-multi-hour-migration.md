# 다중 마감 시간 정산 적용과 원복

## B1 DB 적용 순서

1. PR 리뷰 후 B1 담당자와 시험 창을 맞춘다. 기존 Airflow 이미지 digest·Helm 리비전·DAG 일시정지 상태를 기록하고 실행·대기 중인 정산 Run이 0건인지 확인한다.
2. `db-b1`의 승인된 관리 접속에서 `settle_test.b1_settlement_results`의 DB 이름과 테이블 소유자를 확인한다. 현재 접속이 적용 대상으로 확인되고 테이블 소유자 역할을 사용할 수 있을 때 진행한다.
3. 아래 사전 조회로 한 시간 제약, 비교할 기존 결과의 `input_id`·`first_run_id`, 대상 지시 결과가 0행인지 확인한다. 사전에 기대와 다르면 기존 실행 결과와 대조한다.
4. 검토된 버전의 SQL을 먼저 실행한다. 열·제약·기존 행 대조가 끝나면 B1 담당자가 새 이미지 digest의 배포를 진행한다. 양쪽 작업은 이 순서대로 한다.
5. 배포 후 설비별 첫 Run과 동일 입력 재실행을 완료한다. 최초 Run ID와 `input_id`가 유지되고 추가 행이 0인지 확인한 뒤 확인한 값과 Run ID를 이슈에 남긴다.

```sql
-- 승인된 작업 대상 DB와 결과 테이블 소유자를 확인한다.
SELECT current_database() AS database_name, current_user AS active_role,
       pg_get_userbyid(relowner) AS table_owner
FROM pg_class
WHERE oid = 'settle_test.b1_settlement_results'::regclass;

-- 기존 한 시간 정산 결과 중 하나를 적용 전후에 같은 조건으로 조회한다.
SELECT input_id, first_run_id, decision
FROM settle_test.b1_settlement_results
WHERE instruction_id = :'legacy_instruction_id';

-- 적용 전과 직후에는 대상 지시 결과가 0행이어야 한다.
SELECT count(*)
FROM settle_test.b1_settlement_results
WHERE instruction_id = :'target_instruction_id';

-- 적용 전 기존 CHECK와 적용 후 archive_window_check를 확인한다.
SELECT conname, convalidated, pg_get_constraintdef(oid)
FROM pg_constraint
WHERE conrelid = 'settle_test.b1_settlement_results'::regclass AND contype = 'c'
ORDER BY conname;
```

위 조회에는 `psql -v legacy_instruction_id=... -v target_instruction_id=...`로 대상 ID를 넘긴다. 적용과 원복은 저장소 루트에서 승인된 DB 접속 설정으로 실행한다. 적용은 한 트랜잭션이며 잠금을 5초 안에 얻지 못하면 그 시도를 중단한다.

```bash
# 스키마 변경. 성공 후에 새 Airflow 이미지 digest를 배포한다.
psql -X -v ON_ERROR_STOP=1 -v settlement_schema=settle_test \
  -f sql/b1_settlement_multi_hour.sql
```

공식 실행 뒤 두 설비 결과를 대조한다. `sealed_hour`에는 첫 봉인 시작, `sealed_until`에는 마지막 봉인 종료가 기록된다. KST 09:52–10:04 지시라면 첫 봉인은 09:00, 마지막 봉인 종료는 11:00이다. DB 세션의 시간대에 따라 표시 시각은 달라질 수 있다.

```sql
SELECT asset_id, valid_from AT TIME ZONE 'Asia/Seoul' AS valid_from_kst,
       valid_until AT TIME ZONE 'Asia/Seoul' AS valid_until_kst,
       sealed_until AT TIME ZONE 'Asia/Seoul' AS sealed_until_kst,
       decision, input_id, first_run_id
FROM settle_test.b1_settlement_results
WHERE instruction_id = :'target_instruction_id'
ORDER BY asset_id;
```

| 시점 | 대상 결과 예시 | 기존 한 시간 결과 |
| --- | --- | --- |
| 적용 전 | 0행 | 기존 행과 `input_id`·`first_run_id` 기록 |
| SQL 적용 직후 | 0행 | 같은 행·ID 보존, 기존 행의 `sealed_until`은 NULL |
| 두 설비 첫 Run 후 | 설비별 1행, 총 2행. `sealed_until`은 11:00 KST | 같은 행·ID 보존 |
| 동일 입력 재실행 후 | 총 2행, 추가 0행, 설비별 `input_id`·`first_run_id` 일치 | 같은 행·ID 보존 |

## 원복

- DAG를 일시정지하고 실행·대기 중인 Run을 정리한 뒤 이전 이미지·Helm 리비전으로 복구한다. 한 시간 정산은 추가 컬럼이 있는 스키마에 기존 방식으로 저장할 수 있다.
- 이전 이미지 복구 후 스키마까지 원복해야 하면 아래 SQL을 실행한다. 컬럼에 값이 있는 결과가 있으면 SQL이 스키마 원복을 중단한다. 이 경우 이전 이미지를 유지하고 DB 컬럼과 결과를 보존한다. SQL은 행을 삭제하지 않으며, 다른 객체가 컬럼을 참조하는 경우에도 기본 제약 동작으로 원복을 중단한다.

```bash
# 다중 시간 결과가 없는 경우에만 기존 한 시간 제약으로 복구한다.
psql -X -v ON_ERROR_STOP=1 -v settlement_schema=settle_test \
  -f sql/b1_settlement_multi_hour_rollback.sql
```
