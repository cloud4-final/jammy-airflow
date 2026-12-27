# B1 태양광 RF 예측 실행기

검증된 모델 번들과 관측값으로 그림자 예측 파일을 만든다. 기존 정산·지시·포털에 결과를 자동 게시하지 않는다. 이미 존재하는 결과의 내용이 다르면 실패한다.

입력 CSV는 `plant_id`, `capacity_kw`, `interval_start_utc`, `interval_avg_power_kw`, `provenance` 열이 필요하다. 운영 자산 대장의 정격 용량과 시간대별 실측 평균을 사용한다. 번들에 기록된 지연과 24시간 입력 창을 지키고 값이나 시간이 빠지면 결과를 만들지 않는다. 학습 범위는 KST 08시부터 17시까지다.

기존 Airflow 이미지 게시 과정에 실행기 코드만 포함한다. 승인된 가중치와 입력은 읽기 전용으로 마운트하고, 예측 결과를 저장할 디렉터리만 쓰기 가능하게 마운트한다.

```bash
docker run --rm --network none \
  -v "$PWD/input:/input:ro" -v "$PWD/output:/output" \
  --entrypoint python ghcr.io/cloud4-final/jammy-airflow@sha256:<게시된-digest> \
  /opt/airflow/jammy-replay/tools/b1_rf/predict_live.py \
  /input/forest-batch.json.gz <모델-SHA256> /input/observed-hourly.csv \
  2026-12-25T12:00:00+09:00 /output/2026-12-25T12.json
```

## B1 예약 실행

KST 07~16시 매시 35분과 45분에 iMac에서 `export_b1_input.py`가 기존 읽기 전용 SSH 경로로 A 주 DB의 시간별 계량을 조회한다. `local.jammy.b1-rf-input` LaunchAgent의 `StartCalendarInterval` 각 항목에 해당 `Hour`와 `Minute`를 설정한다. 운영 자산 대장에서 확인해 둔 용량을 적용하며, 모든 설비에 24시간치 60분 계량이 있을 때 `jammy-model/b1-rf-hourly-input`을 갱신한다. 용량 목록은 배포 환경에서 관리한다.

`deploy/helm/b1-rf-schedule.yaml`의 CronJob은 KST 07~16시 매시 50분에 B1에서 실행한다. 지원하는 목표는 다음 정각인 KST 08~17시다. B1 Pod의 실행은 네트워크를 차단한다. 새 입력이 빠지거나 날짜가 다르면 실패 이유를 남기고 기존 결과를 유지한다. 현재 B1에 저장된 Airflow 이미지를 실행 기반으로 사용하고, 이 디렉터리의 `forest.py`, `predict_live.py`, `run_scheduled.py`를 `b1-rf-program` ConfigMap으로 같은 버전에서 반입한다. 모델은 전용 PVC의 `model` 디렉터리, 결과는 `forecasts` 디렉터리에 둔다.

원복 시 CronJob을 중지하고 iMac 내보내기 LaunchAgent를 내린다. 기존 예측 파일과 모델은 PVC에 보존한다.

## 5분 주기 참고 예측

기존 A 읽기 연결에서 시험 자산의 마지막 완결 구간과 전날 동시간을 조회한다. `export_five_minute_input.py`는 B1의 별도 ConfigMap에 논리 시각과 분 계량을 게시한다. 5분 구간의 분마다 태양광 12개와 ESS·데이터센터 4개 표본을 확인한다. 현재 입력이 불완전하면 보류한다.

1. `export_five_minute_input.py --recovery-dir <기존 경로> --prepare-only <파일>`로 입력을 확인한다.
2. `five_minute_shadow.py <파일> --issue <KST 정렬 시각>`으로 5·15·30분 앞 결과를 확인한다.
3. 기존 내보내기 계정으로 매시 `:00/:05/…`에 `--ssh-config`를 사용하는 짧은 입력 게시를 시험한다. `five_minute_shadow.py`를 `jammy-model/b1-five-minute-shadow-program` ConfigMap에 두고 `deploy/helm/b1-five-minute-shadow.yaml`을 적용한다.
4. 입력과 영수증의 시각 대응을 확인한 운영 창에서 CronJob 정지를 해제한다. 매시 `:01/:06/…`에 해당 슬롯의 입력을 읽고 `short-reference/`에 예측 근거를 남긴다. 기준선 모델과 이후 계량의 비교에 사용한다.

## AWS 학습 모델 반입

AWS 훈련 기록의 S3 키, VersionId, SHA-256을 받아 해당 버전만 내려받는다. 반입기는 51개 발전소의 검증 입력으로 AWS 학습 결과와 B1 CPU 예측을 대조한다. 반입 파일은 이전 릴리스와 구분해 PVC에 두며, 같은 버전의 재반입은 파일을 재사용한다.

`import_aws_release.py`는 기본적으로 반입까지만 실행한다. `--promote`는 실행 중인 예측 Job이 없을 때 다음 예약의 모델 파일과 SHA-256을 함께 바꾼다. 전환 후에는 새 CronJob 인자를 다시 읽어 확인한다. AWS 접속은 배포 도구가 담당하고 B1 예측 컨테이너는 기존 네트워크 차단 정책을 사용한다.

첫 AWS 학습 릴리스 `rf-20261225T173657Z`는 기존 공개 입력으로 RF를 다시 만들었다. AWS 번들과 기존 번들은 압축을 풀어 내용이 일치했다. 이 릴리스의 원복 대상은 동일 PVC에 보관된 `forest-batch.json.gz`와 SHA-256 `af87106fc4ccd628d979a1b1bc183b5868302e1917025b0aa71a552b61cf9788`이다.
