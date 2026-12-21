"""Export quality-checked AC power and battery SoC from the OPALCO release."""

import argparse
from hashlib import file_digest
import json
from math import isfinite
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
from pyarrow import feather, parquet


def sha256_file(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def meter_rows(source, name, measurement):
    rows = source.filter(pc.equal(source["Meter"], name))
    by_minute = {}
    for row in rows.select(["HoursElapsed", measurement, "QualityFlag"]).to_pylist():
        elapsed = row["HoursElapsed"]
        if elapsed is None or not isfinite(elapsed):
            raise ValueError(f"{name} contains an invalid elapsed time")
        minute = round(elapsed * 60)
        if minute < 0 or abs(elapsed * 60 - minute) > 1e-6 or minute in by_minute:
            raise ValueError(f"{name} requires unique observations on the minute grid")
        by_minute[minute] = (row[measurement], row["QualityFlag"])
    if not by_minute:
        raise ValueError(f"OPALCO source has no {name} records")
    return by_minute


def build(source_path):
    source = feather.read_table(
        source_path, columns=["Meter", "HoursElapsed", "Power", "SOC", "QualityFlag"]
    )
    power = meter_rows(source, "PAC", "Power")
    soc = meter_rows(source, "PDC", "SOC")
    shared = power.keys() & soc.keys()
    observed = power.keys() | soc.keys()
    expected_minutes = max(observed) - min(observed) + 1
    minutes, powers, fractions = [], [], []
    flag_count = invalid_count = 0
    for minute in sorted(shared):
        value, power_flag = power[minute]
        fraction, soc_flag = soc[minute]
        if power_flag is not False or soc_flag is not False:
            flag_count += 1
            continue
        if (
            value is None
            or fraction is None
            or not isfinite(value)
            or not isfinite(fraction)
            or not 0 <= fraction <= 1
        ):
            invalid_count += 1
            continue
        minutes.append(minute)
        powers.append(value)
        fractions.append(fraction)

    if not minutes:
        raise ValueError("No quality-checked AC power and SoC pairs")
    table = pa.table(
        {
            "source_minute": pa.array(minutes, type=pa.int32()),
            "ac_power_c_rate": pa.array(powers, type=pa.float64()),
            "soc_fraction": pa.array(fractions, type=pa.float64()),
        }
    ).replace_schema_metadata(
        {
            b"profile": b"ess",
            b"asset_id": b"opalco",
            b"source_id": b"zenodo-22947521-opalco",
            b"time_basis": b"source_elapsed_minutes",
            b"power_sign": b"positive_discharge",
        }
    )
    stats = {
        "schema_version": 1,
        "source_id": "zenodo-22947521-opalco",
        "source_rows_all_meters": source.num_rows,
        "shared_minutes": len(shared),
        "minutes_missing_both_meters": expected_minutes - len(observed),
        "minutes_missing_one_meter": len(power.keys() ^ soc.keys()),
        "minutes_flagged": flag_count,
        "minutes_invalid": invalid_count,
        "valid_minutes": len(minutes),
        "first_source_minute": minutes[0],
        "last_source_minute": minutes[-1],
        "min_soc_fraction": min(fractions),
        "max_soc_fraction": max(fractions),
        "charge_minutes": sum(value < 0 for value in powers),
        "discharge_minutes": sum(value > 0 for value in powers),
        "source_sha256": sha256_file(source_path),
    }
    return table, stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path, help="new Parquet file")
    args = parser.parse_args()
    table, stats = build(args.source)
    with args.output.open("xb") as output:
        try:
            parquet.write_table(table, output, compression="snappy")
        except Exception:
            args.output.unlink()
            raise
    stats["records_sha256"] = sha256_file(args.output)
    print(json.dumps(stats, sort_keys=True))


if __name__ == "__main__":
    main()
