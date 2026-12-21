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
