"""Convert cumulative ESS energy counters into hourly analysis rows."""
import argparse
from collections import Counter
import csv
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json
from pathlib import Path


def counter(value, column, line):
    if not value or not value.strip():
        return None
    try:
        number = Decimal(value)
    except InvalidOperation:
        raise ValueError(f"Invalid number in {column} on line {line}") from None
    if not number.is_finite() or number < 0:
        raise ValueError(f"Invalid energy counter in {column} on line {line}")
    return number


def digest_file(path):
    with path.open("rb") as source:
        digest = sha256()
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n"


def run(args, output):
    columns = args.charge_column, args.discharge_column
    required = {"utc_timestamp", *columns}
    if args.quality_column:
        required.add(args.quality_column)
    if len(set(columns)) != 2 or "utc_timestamp" in columns or args.quality_column in columns:
        raise ValueError("Timestamp, charge, discharge and quality columns must be distinct")
    elapsed = timedelta(hours=1)
    counts = Counter()
    totals = [Decimal(0), Decimal(0)]
    source_hash = digest_file(args.source)
    output_hash = sha256()
    previous_time = None
    previous_reading = None
    first_interval = last_interval = None
    with args.source.open(newline="", encoding="utf-8-sig") as source:
        rows = csv.DictReader(source)
        fields = rows.fieldnames or []
        if not required.issubset(fields) or len(fields) != len(set(fields)):
            raise ValueError("CSV requires unique timestamp, energy counter and configured quality columns")
        for row in rows:
            counts["source_rows"] += 1
            if None in row or any(row[column] is None for column in required):
                raise ValueError(f"Incorrect CSV column count on line {rows.line_num}")
            value = row["utc_timestamp"]
            instant = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
            if (instant.utcoffset() != timedelta(0) or instant.minute or instant.second or instant.microsecond
                    or (previous_time is not None and instant <= previous_time)):
                raise ValueError(f"Timestamps must be ascending whole UTC hours, line {rows.line_num}")
            reading = tuple(counter(row[column], column, rows.line_num) for column in columns)
            markers = row[args.quality_column] if args.quality_column else ""
            flagged = {part.strip() for part in markers.replace(";", "|").split("|")}.intersection(columns)
            if flagged or None in reading:
                counts["source_interpolated_or_missing"] += 1
                reading = None
            if previous_time is not None:
                if instant - previous_time != elapsed:
                    counts["missing_timestamps"] += (instant - previous_time) // elapsed - 1
                    counts["skipped_gap_intervals"] += 1
                elif reading is None or previous_reading is None:
                    counts["skipped_bad_endpoints"] += 1
                else:
                    charge, discharge = (value - prior for value, prior in zip(reading, previous_reading))
                    if min(charge, discharge) < 0:
                        counts["skipped_counter_decreases"] += 1
                    else:
                        record = {
                            "asset_id": args.asset, "profile": "ess", "source_id": args.source_id,
                            "interval_start_utc": previous_time.isoformat(), "interval_end_utc": instant.isoformat(),
                            "charge_kwh": str(charge), "discharge_kwh": str(discharge),
                            "net_to_grid_kwh": str(discharge - charge),
                        }
                        encoded = encode(record)
                        output.write(encoded)
                        output_hash.update(encoded.encode())
                        counts["valid_intervals"] += 1
                        counts["charge_intervals"] += charge > 0
                        counts["discharge_intervals"] += discharge > 0
                        totals[0] += charge
                        totals[1] += discharge
                        first_interval = first_interval or record["interval_start_utc"]
                        last_interval = record["interval_end_utc"]
            previous_time, previous_reading = instant, reading
    return {"schema_version": 1, "asset_id": args.asset, "profile": "ess", "source_id": args.source_id,
            "source_sha256": source_hash, "records_sha256": output_hash.hexdigest(),
            "first_interval_start_utc": first_interval, "last_interval_end_utc": last_interval,
            "charge_kwh": str(totals[0]), "discharge_kwh": str(totals[1]), "counts": dict(sorted(counts.items()))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path, help="new JSON Lines file")
    parser.add_argument("--asset", required=True)
    parser.add_argument("--source-id", required=True)
    parser.add_argument("--charge-column", required=True)
    parser.add_argument("--discharge-column", required=True)
    parser.add_argument("--quality-column")
    args = parser.parse_args()
    with args.output.open("x", encoding="utf-8", newline="\n") as output:
        try:
            result = run(args, output)
        except Exception:
            args.output.unlink()
            raise
    print(encode(result), end="")


if __name__ == "__main__":
    main()
