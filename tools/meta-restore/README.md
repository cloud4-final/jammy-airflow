# B1 Airflow 메타DB 첫 전체 복원

원본 Airflow 메타DB를 같은 시점에서 대조하고 논리 백업을 만든 뒤, 승인된 빈 시험 PostgreSQL에 복원한다. 첫 회차는 원본과 같은 PostgreSQL 16을 쓴다. 17은 호환성을 별도로 비교하는 시험용이다. `db-b1` 업무 DB의 백업·WAL 복원은 별도 회차다.

## 팀 시험 전 확인

| 위치 | 준비와 통과 기준 |
| --- | --- |
| 원본 PostgreSQL에 연결할 작업 기기 | `airflow_meta_source` 서비스가 승인된 B1 Airflow 메타DB 직접 연결인지 확인한다. 원본 포트·DB명·서버 메이저를 확인하고 동일 메이저의 `psql`, `pg_dump`, `pg_restore`를 사용한다. |
| B1 외부의 승인된 빈 시험 PostgreSQL | `airflow_meta_restore` 서비스, 복원 전용 DB 이름과 연결 주소·포트, 필요한 권한을 확인한다. TCP 연결에서는 DB 백엔드의 `inet_server_addr()` 값을 사용한다. Unix 소켓 실험에서는 서버의 `unix_socket_directories` 값이 예상 대상이다. |
| 전달 경로 | 승인된 암호화 저장 경로와 올리기·내려받기 권한을 확인한다. 직접 전송을 사용하는 경우 팀의 승인된 별도 호스트 경로를 사용하고 직접 전송 복원으로 기록한다. |
| 시험 Airflow | 원본과 같은 Airflow 3.2.2 이미지와 FAB Auth Manager를 쓴다. API만 사용하며 스케줄러·DAG 프로세서·자동 마이그레이션과 사용자 생성 Job을 끈다. 작업 경로와 DB 연결은 모두 격리본으로 지정한다. |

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
PGSERVICE=airflow_meta_source bash "$TOOL_DIR/dump-and-hash.sh" "$snapshot_id" "$work_dir/bundle"
```

`snapshot_id`에는 첫 터미널이 출력한 값을 입력한다. `bundle`에는 `airflow-meta.dump`, `dump-manifest.json`이 생긴다. archive 목록 검사와 manifest 생성이 끝나면 첫 터미널에서 `ROLLBACK;` 한다. 덤프가 실패해도 즉시 `ROLLBACK;` 하고, 실패한 회차는 별도 경로에 보존한다.

### 3. 승인된 위치에 전송하고 대상에서 사본 검증

전송 시작 시 같은 관측 기기에서 `restore_started_at="$(date +%s)"`를 기록한다. 백업과 manifest를 전송하고, 원본에서 확인한 SHA-256이 manifest와 일치하는지 신뢰할 수 있는 인계 기록에서 대조한다. 별도 암호화 저장소를 쓴 회차는 내려받은 사본을 사용한다. 직접 전송은 별도 방식으로 표시한다.

```bash
bash "$TOOL_DIR/verify-copy.sh" "$received_bundle"
```

크기나 해시가 하나라도 다르면 복원을 중단한다. 덤프에는 민감한 메타데이터가 들어갈 수 있으므로 평문 본문이나 출력 파일을 Slack·Jira에 첨부하지 않는다.

### 4. 승인된 빈 시험 DB에 복원하고 이력 대조

다음 명령의 `expected_host`, `expected_port`, `expected_db`는 승인된 시험 DB 값을 각각 넣는다. PostgreSQL 17 호환 회차에만 끝에 `17`을 추가한다.

```bash
PGSERVICE=airflow_meta_restore bash "$TOOL_DIR/restore-isolated.sh" \
    "$received_bundle" "$expected_host" "$expected_port" "$expected_db"

PGSERVICE=airflow_meta_restore psql -XqAt -v ON_ERROR_STOP=1 \
    -f "$TOOL_DIR/collect-evidence.sql" > "$work_dir/airflow-meta-restored.json"

python3 "$TOOL_DIR/compare-evidence.py" \
    "$work_dir/airflow-meta-source.json" "$work_dir/airflow-meta-restored.json" \
    --started-at "$restore_started_at" --output "$work_dir/restore-verdict.json"
```

`passed=true`일 때 대표 Run·Task와 전체 Run·Task 건수 및 지문이 일치한 것이다. FC 아카이브의 복원은 한 트랜잭션에서 진행한다. 오류가 나면 대상 상태와 권한을 확인하고, 빈 시험 DB에서 새 회차로 진행한다. `elapsed_seconds`는 전달 시작부터 이력 대조 완료까지의 관측값이다. API 로그인까지의 종료 시각은 아래 단계에서 따로 기록한다.

### 5. 격리 API 로그인·조회와 정리

격리 Airflow API를 복원 DB에만 연결하고 시험용 API/JWT 키를 사용한다. FAB 사용자로 새로 로그인한 뒤 대표 Run과 태스크 상태를 조회한다. `--no-owner --no-acl` 복원으로 원본 권한은 옮겨오지 않으므로, 승인된 시험 API 역할로 조회가 되는지 확인한다. 원본 암호문 복구가 시험 범위에 포함되면 별도로 보호한 원본 Fernet 키로 복호화 여부를 확인한다. 자격값은 출력하지 않는다.

시간, 행 수, 해시 대조 통과 여부, API 로그인·조회 성공, 스케줄러 0개를 기록한다. 종료 시 격리 API를 끄고 시험 자료를 승인된 보존 위치로 옮긴다. 원본 세션이 남았다면 `ROLLBACK;` 한다.

## 로컬 통합 검사

`tests/local-restore.py`는 Unix 소켓만 사용하는 임시 PostgreSQL 16 원본·대상과 PostgreSQL 17 대상을 만들고, Airflow 3.2.2의 실제 마이그레이션으로 생성한 스키마에 합성 이력을 넣는다. Airflow Python에 FAB provider와 psycopg가 필요하다.

```bash
python3 "$TOOL_DIR/tests/local-restore.py" \
    --pg16 "$PG16_SERVER_BIN" --pg17 "$PG17_SERVER_BIN" \
    --client "$PG16_CLIENT_BIN" --airflow-python "$AIRFLOW_PYTHON"
```

이 검사는 같은 스냅샷에서 백업하는 동안 원본에 새 Run을 추가하고, 닫힌 스냅샷, 사본 변경, 잘못된 주소·포트·DB명·메이저, 빈 DB가 아닌 대상과 예전 Task 상태 변경을 확인한다. 복원 DB로 격리 API에 로그인하고, 잘못된 Fernet 키에서 합성 Connection 복호화가 실패하는지도 확인한다.

[pg_dump 스냅샷](https://www.postgresql.org/docs/16/app-pgdump.html) · [pg_restore](https://www.postgresql.org/docs/16/app-pgrestore.html) · [Airflow 비밀값의 역할](https://airflow.apache.org/docs/apache-airflow/3.2.2/security/security_model.html)
