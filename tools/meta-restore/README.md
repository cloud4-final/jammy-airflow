# B1 Airflow 메타DB 첫 전체 복원

원본 Airflow 메타DB를 같은 시점에서 대조하고 논리 백업을 만든 뒤, 승인된 빈 시험 PostgreSQL에 복원한다. 첫 회차는 원본과 같은 PostgreSQL 16을 쓴다. 17은 호환성을 별도로 비교하는 시험용이다. `db-b1` 업무 DB의 백업·WAL 복원은 별도 회차다.

## 팀 시험 전 확인

| 위치 | 준비와 통과 기준 |
| --- | --- |
| 원본 PostgreSQL에 연결할 작업 기기 | `airflow_meta_source` 서비스가 승인된 B1 Airflow 메타DB 직접 연결인지 확인한다. 원본 포트·DB명·서버 메이저를 확인하고 동일 메이저의 `psql`, `pg_dump`, `pg_restore`를 사용한다. |
| B1 외부의 승인된 빈 시험 PostgreSQL | `airflow_meta_restore` 서비스, 복원 전용 DB 이름과 연결 주소·포트, 필요한 권한을 확인한다. TCP 연결에서는 DB 백엔드의 `inet_server_addr()` 값을 사용한다. Unix 소켓 실험에서는 서버의 `unix_socket_directories` 값이 예상 대상이다. |
| 전달 경로 | 승인된 암호화 저장 경로와 올리기·내려받기 권한을 확인한다. 직접 전송을 사용하는 경우 팀의 승인된 별도 호스트 경로를 사용하고 직접 전송 복원으로 기록한다. |
| 시험 Airflow | 원본과 같은 Airflow 3.2.2 이미지와 FAB Auth Manager를 쓴다. API만 사용하며 스케줄러·DAG 프로세서·triggerer·자동 마이그레이션과 사용자 생성 Job을 끈다. 작업 경로와 DB 연결은 모두 격리본으로 지정한다. |

복원 스크립트는 기대한 서버 주소·포트·DB명·메이저와 빈 DB 여부를 **실제 복원을 수행하는 동일 세션의 트랜잭션**에서 검사한다. 서비스 설정만 확인한 경우에도 팀에서 승인한 대상 값을 명령 인자로 받는다. Unix 소켓 전용 설정은 로컬 실험과 승인된 비운영 호스트에 사용한다.

## 실행표

아래 명령은 bash에서 실행한다. `TOOL_DIR`은 이 디렉터리의 절대 경로다. 백업과 증거 파일은 Git 작업 경로 밖의 승인된 비공개 디렉터리에 둔다.

### 1. 원본 연결에서 대조 데이터와 스냅샷 고정

승인된 작업 디렉터리에서 새 회차를 만든다. 원본 터미널과 덤프 터미널이 같은 작업 디렉터리를 사용한다.

```bash
umask 077
work_dir="$(mktemp -d "$APPROVED_PRIVATE_ROOT/airflow-meta.XXXXXXXX")"
cd "$work_dir"
PGSERVICE=airflow_meta_source psql -XqAt -v ON_ERROR_STOP=1
```

psql에서 `\conninfo`로 원본 주소와 DB명을 확인한다. 승인된 경로의 스크립트를 작은따옴표로 감싸서 불러온다.

```psql
\i '/approved/source/tools/meta-restore/source-snapshot.psql'
```

`airflow-meta-source.json`과 스냅샷 ID가 나오면 원본 세션은 열린 상태로 둔다. `ready=false`이거나 연결 대상이 다르면 그 세션에서 `ROLLBACK;` 하고 시작 상태를 다시 확인한다.

### 2. 두 번째 터미널에서 동일 시점 백업

```bash
cd "$work_dir"
PGSERVICE=airflow_meta_source bash "$TOOL_DIR/dump-and-hash.sh" \
    "$snapshot_id" "$work_dir/bundle" "$work_dir/airflow-meta-source.json"
```

`snapshot_id`에는 첫 터미널이 출력한 값을 입력한다. `bundle`에는 `airflow-meta.dump`, v2 `dump-manifest.json`이 생긴다. manifest는 덤프 크기·해시, 스냅샷 ID, 원본 대조 JSON 해시를 기록한다. archive 목록 검사와 manifest 생성이 끝나면 첫 터미널에서 `ROLLBACK;` 한다. 덤프가 실패해도 즉시 `ROLLBACK;` 하고, 실패한 회차는 별도 경로에 보존한다.

### 3. 승인된 위치에 전송하고 대상에서 사본 검증

전송 시작 시 같은 관측 기기에서 `restore_started_at="$(date +%s)"`를 기록한다. 원본에서 확보한 v2 manifest는 승인된 독립 인계 경로에 보존한다. `trusted_manifest`는 그 원본의 사본 경로다. `received_bundle`에는 암호화 저장소 또는 승인된 직접 경로에서 받은 덤프를 둔다.

```bash
# S3 회차. get-object에 올릴 때 받은 VersionId를 지정하고 두 작업의 JSON 응답을 보존한다.
python3 "$TOOL_DIR/verify-metadata-copy.py" "$trusted_manifest" \
    "$upload_receipt" "$download_receipt" "$received_bundle/airflow-meta.dump" \
    > "$work_dir/s3-copy-verdict.json"
bash "$TOOL_DIR/verify-copy.sh" "$received_bundle" "$trusted_manifest" "$work_dir/s3-copy-verdict.json"
```

S3 회차는 버전·길이·해시가 모두 맞아야 한다. 직접 전송 회차는 `verify-copy.sh`에 앞의 두 경로만 넘기고 직접 전송으로 기록한다. 덤프와 원본 증거는 모두 승인된 비공개 경로로 전달한다.

### 4. 승인된 빈 시험 DB에 복원하고 이력 대조

다음 명령의 `expected_host`, `expected_port`, `expected_db`는 승인된 시험 DB 값을 각각 넣는다. TCP 포트는 터널의 로컬 포트와 구분해서 서버가 보고하는 포트(`SHOW port`)를 쓴다. PostgreSQL 17 호환 회차에만 DB명 뒤에 `17`을 추가한다. S3 예시이며 직접 전송 회차는 `--transfer direct`를 사용한다.

```bash
PGSERVICE=airflow_meta_restore bash "$TOOL_DIR/restore-isolated.sh" \
    "$received_bundle" "$expected_host" "$expected_port" "$expected_db" \
    --trusted-manifest "$trusted_manifest" --transfer s3 --log-dir "$work_dir" \
    --s3-verdict "$work_dir/s3-copy-verdict.json"
# restore_receipt에는 위 명령이 출력한 Restore receipt 경로를 넣는다.

PGSERVICE=airflow_meta_restore psql -XqAt -v ON_ERROR_STOP=1 \
    -f "$TOOL_DIR/collect-evidence.sql" > "$work_dir/airflow-meta-restored.json"

python3 "$TOOL_DIR/compare-evidence.py" \
    "$work_dir/airflow-meta-source.json" "$work_dir/airflow-meta-restored.json" \
    --trusted-manifest "$trusted_manifest" --restore-receipt "$restore_receipt" \
    --started-at "$restore_started_at" --output "$work_dir/restore-verdict.json"
```

`passed=true`일 때 이번 복원에 쓴 덤프와 원본 스냅샷이 연결되고, 대표 Run·Task 및 전체 Run·Task 건수와 지문이 일치한 것이다. 복원은 한 트랜잭션에서 진행한다. 실패 메시지는 대상 연결·가드와 복원 SQL 오류를 구분한다. 로그는 비공개 디렉터리에 0600으로 생성되며 복원 중 오류가 난 데이터가 포함될 수 있다. Slack·Jira에는 요약만 올린다. `elapsed_seconds`는 전달 시작부터 이력 대조 완료까지의 관측값이다.

### 5. 격리 API 로그인·조회와 정리

격리 Airflow API를 복원 DB에만 연결하고 시험용 API/JWT 키를 사용한다. 기존 FAB 계정으로 로그인하면 계정 정보 복원까지 확인할 수 있다. 새 시험 계정은 이력 대조가 끝난 뒤 만들고 API 동작 확인으로 기록한다. 원본 암호문 복구가 시험 범위에 포함되면 별도로 보호한 원본 Fernet 키로 복호화 여부를 확인한다.

원본과 격리 Pod에서 **Airflow API 컨테이너 하나의** `imageID`만 확인한다. 시험 시작과 종료에 스케줄러·DAG 프로세서·triggerer Pod 수를 확인하고 증거를 붙인다. 아래 명령은 FAB 로그인과 두 대표 Run·Task를 읽고, API 검증 중 스케줄러 heartbeat가 진행되지 않았으며 스냅샷 시각 이후의 heartbeat가 없는지 판정한다.

```bash
read -rs -p '격리 Airflow 검증 계정 비밀번호: ' airflow_meta_password
AIRFLOW_META_VERIFY_PASSWORD="$airflow_meta_password" python3 "$TOOL_DIR/verify-isolated-api.py" \
    "$work_dir/airflow-meta-source.json" "$work_dir/restore-verdict.json" \
    --api-url "$isolated_api_origin" --username "$approved_api_user" \
    --source-image-id "$source_api_image_id" --restored-image-id "$isolated_api_image_id" \
    --scheduler-pods "$scheduler_pod_count" --dag-processor-pods "$dag_processor_pod_count" \
    --triggerer-pods "$triggerer_pod_count" --output "$work_dir/api-verdict.json"
unset airflow_meta_password
```

API 주소는 승인된 HTTPS 주소나 로컬 터널을 사용한다. 종료 시 격리 API를 끄고 시험 자료를 승인된 보존 위치로 옮긴다. 원본 세션이 남았다면 `ROLLBACK;` 한다.

## 로컬 통합 검사

`tests/local-restore.py`는 Unix 소켓만 사용하는 임시 PostgreSQL 16 원본·대상과 PostgreSQL 17 대상을 만들고, Airflow 3.2.2의 실제 마이그레이션으로 생성한 스키마에 합성 이력을 넣는다. Airflow Python에 FAB provider와 psycopg가 필요하다.

```bash
python3 "$TOOL_DIR/tests/local-restore.py" \
    --pg16 "$PG16_SERVER_BIN" --pg17 "$PG17_SERVER_BIN" \
    --client "$PG16_CLIENT_BIN" --airflow-python "$AIRFLOW_PYTHON"
```

같은 스냅샷에서 백업하는 동안 원본에 새 Run을 추가하는 경우, 닫힌 스냅샷, 신뢰 manifest와 사본·S3 판정 불일치, 잘못된 대상과 예전 Task 변경을 검사한다. 격리 API에서 100개를 넘는 Task의 페이지 조회와 과거 heartbeat가 있는 상태를 검사한다. 이미지 불일치, 로그인 오류, 대표 Run·Task 변경, 복원 이후 heartbeat, 잘못된 Fernet 키를 각각 거부하는지 확인한다. S3 응답과 이미지 ID는 합성 값이다.

[pg_dump 스냅샷](https://www.postgresql.org/docs/16/app-pgdump.html) · [pg_restore](https://www.postgresql.org/docs/16/app-pgrestore.html) · [Airflow 비밀값의 역할](https://airflow.apache.org/docs/apache-airflow/3.2.2/security/security_model.html) · [Airflow REST API](https://airflow.apache.org/docs/apache-airflow/3.2.2/stable-rest-api-ref.html)
