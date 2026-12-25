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
