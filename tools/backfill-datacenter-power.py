"""Export the BodenType facility power series and UTC-independent coverage evidence."""

import argparse
from collections import Counter
from datetime import datetime, timedelta
from decimal import Decimal
from hashlib import file_digest, sha256
import json
from pathlib import Path

from openpyxl import load_workbook


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n"


def backfill(source, asset, output):
    with source.open("rb") as binary:
        source_hash = file_digest(binary, "sha256").hexdigest()

    workbook = load_workbook(source, read_only=True, data_only=True)
    counts = Counter()
    record_hash = sha256()
    first = previous = None
    maximum = total = Decimal(0)
    try:
        rows = workbook["PUE"].iter_rows(min_row=4, max_col=16, values_only=True)
        groups, headings = next(rows), next(rows)
        if (groups[13], headings[0], headings[15]) != ("Total", "Data/Time", "Total"):
            raise ValueError("Unexpected PUE timestamp or facility total column")

        for line, row in enumerate(rows, start=6):
            observed, reading = row[0], row[15]
            if observed is None and reading is None:
                continue
            if (
                not isinstance(observed, datetime)
                or observed.tzinfo is not None
                or observed.minute
                or observed.second
                or observed.microsecond > 10_000
            ):
                raise ValueError(f"Invalid hourly source timestamp on line {line}")
            observed = observed.replace(microsecond=0)
            if previous is not None:
                if observed <= previous:
                    raise ValueError(f"Repeated or decreasing source timestamp on line {line}")
                counts["missing_timestamps"] += (observed - previous) // timedelta(hours=1) - 1
            first = first or observed
            previous = observed
            counts["source_rows"] += 1
            if reading is None or reading == "":
                counts["missing_power"] += 1
                continue
            if isinstance(reading, bool) or not isinstance(reading, (int, float)):
                raise ValueError(f"Expected numeric facility power on line {line}")
            kw = Decimal(str(reading))
            if not kw.is_finite() or kw < 0:
                raise ValueError(f"Invalid facility power on line {line}")
            record = {
                "asset_id": asset,
                "profile": "datacenter",
                "source_id": "fraunhofer-btdc-171-v2",
                "observed_at_source": observed.isoformat(),
                "time_basis": "workbook_clock",
                "interval_seconds": 3600,
                "facility_power_kw": str(kw),
            }
            encoded = encode(record)
            output.write(encoded)
            record_hash.update(encoded.encode())
            counts["observed_hours"] += 1
            total += kw
            maximum = max(maximum, kw)
    finally:
        workbook.close()

    if not counts["observed_hours"]:
        raise ValueError("The worksheet does not contain valid facility power")
    return {
        "schema_version": 1,
        "asset_id": asset,
        "source_sha256": source_hash,
        "records_sha256": record_hash.hexdigest(),
        "first_source_hour": first.isoformat(),
        "last_source_hour": previous.isoformat(),
        "time_basis": "workbook_clock",
        "peak_kw": str(maximum),
        "observed_energy_kwh": str(total),
        "counts": dict(sorted(counts.items())),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path, help="new JSON Lines file")
    parser.add_argument("--asset", default="boden-btdc-one")
    args = parser.parse_args()
    with args.output.open("x", encoding="utf-8", newline="\n") as output:
        try:
            summary = backfill(args.source, args.asset, output)
        except Exception:
            args.output.unlink()
            raise
    print(encode(summary), end="")


if __name__ == "__main__":
    main()
