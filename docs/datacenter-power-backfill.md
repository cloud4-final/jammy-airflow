# 데이터센터 시설 전력 백필

BodenType Data Center One 공개 계측의 시간별 시설 총전력을 분석 입력으로 가져옵니다. 원본은 [Fraunhofer Fordatis의 Data-Collation-version2.xlsx](https://fordatis.fraunhofer.de/handle/fordatis/171)입니다. Python 3.11 이상이 필요합니다. 원본 저자·출처·라이선스는 저장소에서 확인할 수 있습니다.

```sh
python -m pip install 'openpyxl>=3.1,<4'
python tools/backfill-datacenter-power.py Data-Collation-version2.xlsx btdc-power.jsonl > btdc-manifest.json
```

`PUE` 시트의 최종 `Total → Total` 열을 kW로 읽습니다. 시설 총전력과 IT 장비만의 전력을 구분합니다. 관측 시각은 `workbook_clock`으로 보존합니다. 원본 시계의 UTC 오프셋이 확인되기 전에는 다른 설비의 UTC 계량과 시간 조인을 하지 않습니다. 결과 영수증에는 원본·결과 SHA-256과 관측 시간 수, 값·시각의 결측, 피크 kW, 관측된 시간의 합계 kWh를 남깁니다.

이 도구는 운영 입력이나 데이터센터 작업 제어를 갱신하지 않습니다. 팀 데이터센터에서 같은 흐름을 쓰려면 전력계의 시각·측정 경계·단위와 작업 ID별 전력·실행시간·마감이 필요합니다. 원본 파일은 CC BY-ND 4.0을 따릅니다. 가공 산출물은 공개 배포하지 않습니다.
