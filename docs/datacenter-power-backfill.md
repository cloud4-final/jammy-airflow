# 데이터센터 시설 전력 백필

BodenType Data Center One 공개 계측의 시간별 시설 총전력을 분석 입력으로 가져옵니다. 원본은 [Fraunhofer Fordatis의 Data-Collation-version2.xlsx](https://fordatis.fraunhofer.de/handle/fordatis/171)입니다. Python 3.11 이상이 필요합니다. 원본 저자·출처·라이선스는 저장소에서 확인할 수 있습니다.

```sh
python -m pip install 'openpyxl>=3.1,<4'
python tools/backfill-datacenter-power.py Data-Collation-version2.xlsx btdc-power.jsonl > btdc-manifest.json
```

`PUE` 시트의 최종 `Total → Total` 열을 kW로 읽습니다. 시설 총전력과 IT 장비만의 전력을 구분합니다. 관측 시각은 `workbook_clock`으로 보존합니다. 원본 시계의 UTC 오프셋이 확인되기 전에는 다른 설비의 UTC 계량과 시간 조인을 하지 않습니다. 결과 영수증에는 원본·결과 SHA-256과 관측 시간 수, 값·시각의 결측, 피크 kW, 관측된 시간의 합계 kWh를 남깁니다.

이 도구는 운영 입력이나 데이터센터 작업 제어를 갱신하지 않습니다. 팀 데이터센터에서 같은 흐름을 쓰려면 전력계의 시각·측정 경계·단위와 작업 ID별 전력·실행시간·마감이 필요합니다. 원본 파일은 CC BY-ND 4.0을 따릅니다. 가공 산출물은 공개 배포하지 않습니다.

## 하루 앞 시설 전력 예측 비교

```sh
python scripts/compare-datacenter-forecast.py btdc-power.jsonl btdc-manifest.json > forecast-report.json
```

이 명령은 같은 시설의 전일, 전주, 과거 4주의 같은 요일·시각 중앙값으로 하루 24시간을 예측합니다. 마지막 28일은 최종 평가에 두고, 직전 28일의 시간당 MAE로 후보를 고릅니다. 예측 시점 전에 관측된 전력만 읽습니다. 보고서에는 시간당 MAE, 시간당 절대 오차 p95, 일별 피크 MAE를 kW로 기록합니다.

백필 영수증의 결과 SHA-256과 관측 범위를 맞춘 뒤 연속적인 24시간 단위 입력을 사용합니다. 시각은 원본 시설 시계를 유지합니다. 시설 전력 예측의 검증 결과이며, 태양광·ESS 시간 조인, 작업별 전력 추정, 운영 정산에는 별도의 현장 입력이 필요합니다.

`--evaluate-scheduling`으로는 같은 최종 28일의 시설 계량 위에서 1시간 가상 작업을 배치합니다. 작업 전력은 10·20·40 kW이고 원본 시설 시계의 12–18시 정각에 시작해 19시까지 끝냅니다. 고정 12시, 직전 28일에서 선정한 고정 시각, 목표일이 시작되기 전에 만든 예측으로 고른 시각을 비교합니다. 직전 28일에서 관찰한 피크 개선량 오차의 90번째 백분위수보다 예상 개선량이 클 때만 작업을 옮기는 방식도 평가합니다. 실제 과거 계량에 같은 작업을 더해 일별 피크와 개선·악화 일수를 계산합니다. 원본 데이터는 과거 실측이고 작업 전력과 실행 시각 바꾸기는 모의 조건입니다.
