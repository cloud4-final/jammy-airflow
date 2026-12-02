"""Compare two complete snapshots of persisted B1 results for the same input."""
import argparse
import json
from pathlib import Path


def read_snapshot(path, expected_rows):
    data = json.loads(path.read_text())
    if not isinstance(data, dict):
        raise ValueError(f"{path.name}: snapshot must be a JSON object")
    for field in ("run_id", "input_id"):
        if not isinstance(data.get(field), str) or not data[field].strip():
            raise ValueError(f"{path.name}: {field} must be a nonempty string")
    rows = data.get("rows")
    if not isinstance(rows, list):
        raise ValueError(f"{path.name}: rows must be a list")
    normalized = {}
    for row in rows:
        if not isinstance(row, dict) or set(row) != {"key", "result"}:
            raise ValueError(f"{path.name}: each row needs key and result")
        key = row["key"]
        if not isinstance(key, str) or not key.strip():
            raise ValueError(f"{path.name}: empty or invalid business key")
        if key in normalized:
            raise ValueError(f"{path.name}: duplicate business key {key}")
        if not isinstance(row["result"], dict) or not row["result"]:
            raise ValueError(f"{path.name}: result must be a nonempty JSON object")
        normalized[key] = json.dumps(
            row["result"], sort_keys=True, ensure_ascii=False, allow_nan=False
        )
    if len(rows) != expected_rows:
        raise ValueError(f"{path.name}: expected {expected_rows} rows, found {len(rows)}")
    return data["run_id"], data["input_id"], normalized


def compare(first, second, expected_rows):
    run_a, input_a, rows_a = read_snapshot(first, expected_rows)
    run_b, input_b, rows_b = read_snapshot(second, expected_rows)
    if run_a == run_b:
        raise ValueError("two distinct Airflow run IDs are required")
    if input_a != input_b:
        raise ValueError("input IDs differ")
    keys_a = rows_a.keys()
    keys_b = rows_b.keys()
    missing = sorted(keys_a - keys_b)
    added = sorted(keys_b - keys_a)
    changed = sorted(key for key in keys_a & keys_b if rows_a[key] != rows_b[key])
    return {
        "status": "mismatch" if missing or added or changed else "match",
        "run_ids": [run_a, run_b],
        "input_id": input_a,
        "row_counts": [len(rows_a), len(rows_b)],
        "missing_keys": missing,
        "added_keys": added,
        "changed_keys": changed,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("first", type=Path)
    parser.add_argument("second", type=Path)
    parser.add_argument("--expected-rows", type=int, required=True)
    args = parser.parse_args()
    if args.expected_rows < 1:
        parser.error("--expected-rows must be positive")
    try:
        result = compare(args.first, args.second, args.expected_rows)
    except (OSError, ValueError) as error:
        print(json.dumps({"status": "blocked", "reason": str(error)}, ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return int(result["status"] != "match")


if __name__ == "__main__":
    raise SystemExit(main())
