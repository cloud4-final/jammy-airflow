"""Create a one-hour test window with two acknowledged curtailment instructions."""

import argparse
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path

import pyarrow as arrow
import pyarrow.parquet as parquet


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def create_fixture(folder):
    folder.mkdir(parents=True, exist_ok=False)
    start = datetime(2025, 6, 13, tzinfo=timezone.utc)
    end = start + timedelta(hours=1)
    plants = {"pv-fixture-01": [8, 10, 9, 9], "pv-fixture-02": [12, 12, 14, 10]}
    readings = [
        {"plant_id": plant, "slot_start_utc": (start + timedelta(minutes=15 * i)).isoformat(), "avg_kw": value}
        for plant, values in plants.items()
        for i, value in enumerate(values)
    ]
    parquet.write_table(arrow.Table.from_pylist(readings), folder / "metering.parquet")
    version = "fixture-history-v1"
    write_json(folder / "operating-history.json", {
        "version": version,
        "instructions": [
            {"plant_id": plant, "instruction_id": "fixture-limit-01", "ack_received": True, "max_average_kw": 10}
            for plant in plants
        ],
    })
    files = [
        {"path": name, "sha256": sha256((folder / name).read_bytes()).hexdigest()}
        for name in ("metering.parquet", "operating-history.json")
    ]
    write_json(folder / "manifest.json", {
        "window": {"start": start.isoformat(), "end": end.isoformat()},
        "operating_history_version": version,
        "files": files,
    })


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    create_fixture(parser.parse_args().folder)
