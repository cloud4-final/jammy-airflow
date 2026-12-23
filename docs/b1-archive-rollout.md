# B1의 승인된 B AWS 봉인 읽기 배포

대상은 Apache Airflow Helm 1.22.0의 `airflow-test/airflow-b1` LocalExecutor 릴리스입니다. 사전 조건은 [B1 전용 S3 읽기 정책](https://github.com/cloud4-final/jammy-5th/pull/208), 릴리스 네임스페이스에 있는 `jammy-airflow-reader-b1-cert` Secret, 두 이미지의 승인된 digest, 기존 B1 reader의 trust anchor·profile·role ARN입니다. 이 릴리스에 설정한 UTC 시간 목록은 IAM에서 Get/List를 허용한 B 파티션 목록과 일치해야 합니다.

## 배포 파일 생성

합의한 작업 창에서 실행·대기 DAG Run이 없는 상태와 현재 Helm revision을 기록합니다. 이 문서의 명령에서 release와 namespace는 고정합니다. `B1_*` 값은 작업자가 기존 인계 자료로 설정하며 Secret 값은 필요하지 않습니다.

```sh
umask 077
rollout_dir=$(mktemp -d)
helm get values airflow-b1 -n airflow-test -o json > "$rollout_dir/current-values.json"
python3 tools/render_b1_archive_upgrade.py "$rollout_dir/current-values.json" \
  --archive-hour "$B1_ARCHIVE_HOUR_UTC" \
  --airflow-digest "$B1_AIRFLOW_IMAGE_DIGEST" \
  --helper-digest "$B1_SIGNING_HELPER_IMAGE_DIGEST" \
  --trust-anchor-arn "$B1_READER_TRUST_ANCHOR_ARN" \
  --profile-arn "$B1_READER_PROFILE_ARN" \
  --role-arn "$B1_READER_ROLE_ARN" > "$rollout_dir/overlay.json"

helm upgrade airflow-b1 apache-airflow/airflow --version 1.22.0 \
  -n airflow-test --reuse-values -f "$rollout_dir/overlay.json" \
  --dry-run=server --hide-secret > "$rollout_dir/server-preview.txt"
```

예를 들어 #208에서 승인한 기존 봉인은 `B1_ARCHIVE_HOUR_UTC=2026-12-19T03`입니다. 배포 값은 기존 scheduler의 환경변수·볼륨·초기화 컨테이너 목록을 복사하고 AWS 항목만 추가합니다. 기존 이름과 다른 선언이 있으면 중단합니다. 생성물은 기존 운영 값 일부를 복사하므로 작업 폴더 밖으로 공유하거나 커밋하지 않습니다.

## 합동시험 시간으로 전환

실제 AWS 읽기 정책이 새 시험 시간의 B 경로에 적용된 것을 확인합니다. 기존 Helm 값을 새로 읽고, 목표 시간마다 `--archive-hour YYYY-MM-DDTHH`를 한 번씩 지정합니다. 설치된 시간이 있다면 현재 시간마다 `--expected-archive-hour YYYY-MM-DDTHH`를 한 번씩 추가합니다. 같은 값은 합쳐지고 시간순으로 정렬됩니다. 현재 전체 목록을 확인한 뒤 환경변수 `B1_AWS_ARCHIVE_PREFIX` 한 개를 갱신합니다. 한 시간은 이전과 같은 경로 문자열을 쓰며, 여러 시간은 쉼표로 구분합니다. 이 옵션은 IAM 정책을 바꾸지 않습니다.

전용 역할로 새 B 시간대의 객체를 읽을 수 있음을 확인한 뒤에는 `--all-b-solar-hours`를 사용할 수 있습니다. 승인된 B 태양광 경로 아래의 `dt=YYYY-MM-DD/hour=HH/파일`만 읽습니다. 기존 시간 목록에서 전환할 때는 현재 시간을 모두 `--expected-archive-hour`로 지정합니다. 시간 목록으로 되돌릴 때는 `--expected-all-b-solar-hours`와 복구할 `--archive-hour` 값을 사용합니다. 정산에 사용할 봉인 목록과 봉인 내용 검증은 기존과 같습니다.

배포 전 승인된 각 시간의 봉인·manifest·Parquet 경로와 목록 밖의 인접 시간 경로를 각각 대조합니다. 시험 지시 유효 구간이 걸치는 UTC 시간은 모두 준비합니다. 원복 후보는 직전 Helm revision이며, 이전 AWS 범위의 읽기는 되돌린 뒤 기존 IAM 적용 상태와 함께 확인합니다.

## 통과·원복 기준

- 미리보기에서 Airflow 이미지, scheduler의 B 읽기 설정과 helper만 의도대로 바뀌고, PostgreSQL·Garage Secret·기존 설정이 같아야 합니다. 인증서 볼륨은 helper에서만 읽기 전용으로 마운트합니다.
- 합의한 시간에 같은 명령으로 `--dry-run=server --hide-secret`을 빼고 `--wait --timeout 10m`을 사용합니다. 자동 원복 옵션은 Helm 3에서 `--atomic`, Helm 4에서 `--rollback-on-failure`입니다. Airflow scheduler, API server, DAG processor의 Ready와 이미지 digest를 확인합니다.
- 먼저 기존 A Garage 계량과 허용된 각 시간 B 봉인의 행 수·해시를 확인합니다. 유효 구간 전체에 필요한 봉인이 준비된 시험 지시에 대해 정산을 실행합니다. 최초 결과 1행·동일 입력 재실행 추가 0행을 확인합니다.
- 이미지·마이그레이션·기존 Garage 또는 정산에서 회귀가 나오면 `helm rollback airflow-b1 <기록한 revision> -n airflow-test --wait --timeout 10m`으로 되돌립니다. 같은 Airflow 버전에서도 migration 상태와 원복 후 DAG import 결과를 대조합니다.
