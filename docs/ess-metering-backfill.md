# ESS metering backfill

`tools/backfill-ess-metering.py` reads two cumulative energy counters in kWh and emits hourly analysis JSONL. Its input has a strictly increasing `utc_timestamp` column at whole UTC hours. Supply the charge and discharge counter names and, when provided by the source, the quality marker column. If that marker lists either counter, neither interval touching that sample is published.

The output stores charge and discharge separately. Positive `net_to_grid_kwh` means net discharge. An interval with a missing or interpolated endpoint, non-hourly gap or counter decrease contributes no output row. A missing row therefore represents unavailable or rejected input. The command only creates a new output file and prints a source checksum, output checksum, affected interval counts and energy totals to stdout. It does not connect to Airflow, PostgreSQL or object storage.

## Public verification input

[Open Power System Data. 2020. Data Package Household Data. Version 2020-04-15.](https://data.open-power-system-data.org/household_data/2020-04-15/)

```sh
python3 tools/backfill-ess-metering.py household_data_60min_singleindex.csv ess-hourly.jsonl \
  --asset opsd-de-kn-industrial2 --source-id opsd-household-2020-04-15-60min \
  --charge-column DE_KN_industrial2_storage_charge \
  --discharge-column DE_KN_industrial2_storage_decharge --quality-column interpolated
```

The public source has no state-of-charge information for this meter. Use these outputs for analysis and reproducibility only. Before registering a team meter, verify its export columns, units, timestamps, cadence and input permissions using a sample of its actual data.

## 계통급 OPALCO 전력·SoC

[PNNL/EPRI 공개 OPALCO.feather](https://zenodo.org/records/22947521)를 내려받아 같은 버전을 지정합니다. Crawford·Thompson의 데이터는 CC BY 4.0입니다.

```sh
python tools/backfill-opalco-ess.py OPALCO.feather opalco-analysis.parquet > opalco-manifest.json
```

Python 3.11 이상과 PyArrow가 필요합니다. PCS AC 전력 `PAC.Power`와 배터리 DC SoC `PDC.SOC`를 원본의 경과 분으로 연결합니다. 한쪽 관측이 빠졌거나 출처의 품질 표시가 있으면 제외하고 영수증에 횟수를 남깁니다. 원본 기준 방전은 양수, 충전은 음수입니다.

전력 단위는 출처가 공개한 C-rate이고 SoC는 0~1입니다. 원본은 절대 UTC와 정격을 공개하지 않으므로 kW·kWh로 환산하거나 실제 팀 계량과 시간 조인을 하지 않습니다. B1 운영 정산은 이 분석 파일을 읽지 않습니다.
