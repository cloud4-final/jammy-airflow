"""Prepare closed five-minute input buckets and generate a shadow receipt."""

import argparse
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path
from statistics import mean

from predict_live import write_once


KST = timezone(timedelta(hours=9))
MINUTE = timedelta(minutes=1)
STEP = timedelta(minutes=5)
EXPECTED = {"solar": 12, "ess": 4, "datacenter": 4}


def issue_slot(now):
    local = now.astimezone(KST)
    return local.replace(minute=local.minute // 5 * 5, second=0, microsecond=0)


def read_complete_buckets(path):
    minutes = {resource: {} for resource in EXPECTED}
    for line in path.read_text().splitlines():
        row = json.loads(line)
        name = row["profile"]
        stamp = datetime.fromisoformat(row["minute"])
        if stamp.utcoffset() is None or stamp.second or stamp.microsecond:
            raise ValueError("Expected a minute with an explicit timezone")
        stamp = stamp.astimezone(KST)
        if row["samples"] != EXPECTED[name] or not isfinite(row["kw"]):
            continue
        if name != "ess" and row["kw"] < 0:
            continue
        if stamp in minutes[name]:
            raise ValueError(f"Repeated {name} minute at {stamp}")
        minutes[name][stamp] = row["kw"]
    buckets = {}
    for name, rows in minutes.items():
        complete = {}
        for start in sorted(stamp for stamp in rows if stamp.minute % 5 == 0):
            times = [start + i * MINUTE for i in range(5)]
            if all(stamp in rows for stamp in times):
                complete[start] = mean(rows[stamp] for stamp in times)
        buckets[name] = complete
    return buckets


def shadow_receipt(path, issue):
    if issue.utcoffset() is None or issue.minute % 5 or issue.second or issue.microsecond:
        raise ValueError("Expected an explicit timezone and a five-minute issue time")
    issue = issue.astimezone(KST)
    last = issue - 2 * STEP
    resources = {}
    for name, rows in read_complete_buckets(path).items():
        result = []
        for lead in (5, 15, 30):
            target = issue + timedelta(minutes=lead)
            earlier = target - timedelta(days=1)
            base = earlier if name in {"ess", "datacenter"} and earlier in rows else last
            ready = last in rows and base in rows
            result.append({
                "target_kst": target.isoformat(),
                "valid_until_kst": (target + STEP).isoformat(),
                "input_bucket_kst": base.isoformat(),
                "status": "reference_available" if ready else "held_missing_metering",
                "method": "same_slot_previous_day" if base == earlier else "latest_closed_bucket",
                "forecast_kw": rows[base] if ready else None,
            })
        resources[name] = result
    return {"mode": "shadow_only", "source_sha256": sha256(path.read_bytes()).hexdigest(),
            "issued_for_kst": issue.isoformat(), "resources": resources}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("meter_minutes", type=Path)
    parser.add_argument("--issue", type=datetime.fromisoformat, help="Explicit issue time for an offline replay.")
    parser.add_argument("--issue-file", type=Path, help="Logical issue slot published alongside the meter snapshot.")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    issue = args.issue or issue_slot(datetime.now(KST))
    input_current = args.issue_file is None or (
        args.issue_file.exists() and datetime.fromisoformat(args.issue_file.read_text().strip()) == issue
    )
    if args.meter_minutes.exists() and input_current:
        result = shadow_receipt(args.meter_minutes, issue)
    else:
        result = {"mode": "shadow_only", "issued_for_kst": issue.isoformat(),
                  "status": "held_missing_or_stale_meter_file", "resources": {}}
    payload = json.dumps(result, sort_keys=True, allow_nan=False) + "\n"
    if args.output:
        args.output.mkdir(parents=True, exist_ok=True)
        write_once(args.output / issue.astimezone(KST).strftime("short-%Y-%m-%dT%H%M-KST.json"),
                   payload.encode())
    print(payload.rstrip())
