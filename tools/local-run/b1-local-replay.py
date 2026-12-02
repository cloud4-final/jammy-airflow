"""Read a frozen local B1 test window and save a reproducible result snapshot."""

import argparse
from collections import defaultdict
from datetime import datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import subprocess

import pyarrow.parquet as parquet


class ManifestCheckError(ValueError):
    def __init__(self, report):
        issues = json.loads(report).get("issues", [])
        self.error_code = (
            "sha256_mismatch"
            if any(issue.get("reason") == "sha256_mismatch" for issue in issues)
            else "manifest_rejected"
        )
        super().__init__(f"manifest check failed: {report}")


def read_json(path):
    return json.loads(path.read_text())


def instant(value):
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError("interval timestamps must include a time zone")
    return parsed


def aggregate(window, meter_path, history):
    start = instant(window["start"])
    end = instant(window["end"])
    step = timedelta(minutes=15)
    if end - start != 4 * step:
        raise ValueError("local test window must cover four 15-minute slots")
    expected_slots = {start + slot * step for slot in range(4)}
    readings = defaultdict(dict)
    for row in parquet.ParquetFile(meter_path).read().to_pylist():
        site = row["plant_id"]
        slot = instant(row["slot_start_utc"])
        output = Decimal(row["avg_kw"])
        if slot not in expected_slots or slot in readings[site] or output < 0:
            raise ValueError(f"unexpected, duplicated or negative meter record for {site}")
        readings[site][slot] = output

    instructions = history["instructions"]
    if not instructions or len(instructions) != len({item["plant_id"] for item in instructions}):
        raise ValueError("the local comparison requires one instruction per plant")
    if set(readings) != {item["plant_id"] for item in instructions}:
        raise ValueError("plant sets differ between the meter and instruction records")

    rows = {}
    for item in instructions:
        plant = item["plant_id"]
        if readings[plant].keys() != expected_slots:
            raise ValueError(f"missing 15-minute measurement for {plant}")
        average = sum(readings[plant].values()) / 4
        target = Decimal(item["max_average_kw"])
        key = f"{window['start']}|{item['instruction_id']}|{plant}"
        rows[key] = {
            "ack_received": item["ack_received"],
            "average_kw": str(average.quantize(Decimal("0.001"))),
            "max_average_kw": str(target.quantize(Decimal("0.001"))),
            "within_limit": average <= target,
            "meter_count": len(readings[plant]),
        }
    return rows


def persist(database, window, input_id, rows, fail_stage=None):
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS results (
            window_start TEXT NOT NULL,
            input_id TEXT NOT NULL,
            result_key TEXT NOT NULL,
            payload TEXT NOT NULL,
            PRIMARY KEY (window_start, result_key)
        )""")
        db.execute("BEGIN IMMEDIATE")
        saved = db.execute(
            "SELECT input_id, result_key, payload FROM results WHERE window_start=?",
            (window,),
        ).fetchall()
        expected = {key: json.dumps(value, sort_keys=True) for key, value in rows.items()}
        if saved:
            if {row[0] for row in saved} != {input_id} or {row[1]: row[2] for row in saved} != expected:
                raise ValueError("saved result differs; input revision needs an explicit correction path")
            inserted = 0
        else:
            db.executemany(
                "INSERT INTO results VALUES (?, ?, ?, ?)",
                [(window, input_id, key, value) for key, value in expected.items()],
            )
            inserted = len(expected)
        stored = db.execute(
            "SELECT result_key, payload FROM results WHERE window_start=? ORDER BY result_key",
            (window,),
        ).fetchall()
        if fail_stage == "before-commit":
            raise ValueError("injected failure: before-commit")
    if fail_stage == "after-commit":
        raise ValueError("injected failure: after-commit")
    return inserted, [{"key": key, "result": json.loads(payload)} for key, payload in stored]


def run(fixture, database, run_id, fail_stage=None):
    manifest_path = fixture / "manifest.json"
    manifest = read_json(manifest_path)
    if {file["path"] for file in manifest["files"]} != {"metering.parquet", "operating-history.json"}:
        raise ValueError("both fixture inputs must be pinned by the manifest")
    checker = Path(__file__).resolve().parents[1] / "check-b1-manifest.mjs"
    validation = subprocess.run(
        ["node", str(checker), str(manifest_path)],
        capture_output=True, text=True, check=False,
    )
    if validation.returncode != 0:
        raise ManifestCheckError(validation.stdout.strip())
    checked = json.loads(validation.stdout)
    history = read_json(fixture / "operating-history.json")
    if history["version"] != checked["operating_history_version"]:
        raise ValueError("operating history version differs from manifest")
    window = checked["window"]
    rows = aggregate(window, fixture / "metering.parquet", history)
    inserted, stored = persist(database, window["start"], checked["input_id"], rows, fail_stage)
    return {"run_id": run_id, "input_id": checked["input_id"], "inserted_rows": inserted, "rows": stored}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("database", type=Path)
    parser.add_argument("run_id")
    parser.add_argument("--fail-stage", choices=("before-commit", "after-commit"))
    args = parser.parse_args()
    try:
        snapshot = run(args.fixture, args.database, args.run_id, args.fail_stage)
    except (ValueError, OSError, KeyError, TypeError, sqlite3.Error) as error:
        print(json.dumps({
            "status": "blocked", "error_code": getattr(error, "error_code", "replay_blocked"),
            "reason": str(error),
        }, ensure_ascii=False))
        return 2
    print(json.dumps(snapshot, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
