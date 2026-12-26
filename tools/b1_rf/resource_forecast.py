"""Publish or evaluate independent ESS and data-center reference forecasts."""

import argparse
from datetime import datetime, timedelta
import json
from math import isfinite
import os
from pathlib import Path
import subprocess
import sys

from predict_live import KST, at_hour, scheduled_target, write_once


WINDOWS = {
    "ess": ("ess-test-01", timedelta(minutes=75), 15, "last_complete_15min_signed_kw"),
    "datacenter": ("dc-test-01", timedelta(days=1), 60, "previous_day_same_hour_consumption_kw"),
}
DATACENTER_FALLBACK = timedelta(hours=2)


def read_windows(directory, target):
    from export_b1_input import load_recovery_module

    current = directory / "current"
    sys.path.insert(0, str(current))
    entry = load_recovery_module(current, "resource_recovery_entry", "recovery-entrypoint.py")
    driver = load_recovery_module(current, "resource_recovery_driver", "recovery_driver.py")
    dsn = directory / "a-reader.dsn"
    settings = json.loads((directory / "deployment.json").read_text())
    os.environ["JAMMY_RECOVERY_A_DSN"] = str(dsn)
    windows = {}
    with entry.a_reader_tunnel(settings, dsn), driver.open_a_db() as connection:
        if not driver.check_a_db(connection):
            raise RuntimeError("A primary read-only source unavailable")
        for profile, (asset, offset, minutes, _) in WINDOWS.items():
            start = target - offset
            rows = connection.execute(
                """SELECT minute, sum / count FROM jammy.summary_1m
                WHERE profile = %s AND routing_key = %s AND minute >= %s AND minute < %s
                AND count > 0 ORDER BY minute""",
                (profile, asset, start, start + timedelta(minutes=minutes)),
            ).fetchall()
            windows[profile] = [[minute.isoformat(), float(power)] for minute, power in rows if power is not None]
        start = target - DATACENTER_FALLBACK
        asset = WINDOWS["datacenter"][0]
        rows = connection.execute(
            """SELECT minute, sum / count FROM jammy.summary_1m
            WHERE profile = 'datacenter' AND routing_key = %s AND minute >= %s AND minute < %s
            AND count > 0 ORDER BY minute""",
            (asset, start, start + timedelta(hours=1)),
        ).fetchall()
        windows["datacenter_fallback"] = [[minute.isoformat(), float(power)] for minute, power in rows if power is not None]
    return {"target": target.isoformat(), "windows": windows}


def forecast(snapshot, target):
    if at_hour(snapshot["target"]) != target:
        raise ValueError("Stale resource forecast input")
    results = {}
    for profile, (asset, offset, minutes, method) in WINDOWS.items():
        start = target - offset
        source = snapshot["windows"].get(profile, [])
        expected = [start + timedelta(minutes=index) for index in range(minutes)]
        values = complete_values(source, expected, signed=profile == "ess")
        if values is None and profile == "datacenter":
            start = target - DATACENTER_FALLBACK
            expected = [start + timedelta(minutes=index) for index in range(minutes)]
            values = complete_values(snapshot["windows"].get("datacenter_fallback", []), expected, signed=False)
            if values is not None:
                method = "last_complete_lagged_hour_consumption_kw"
        entry = {"asset_id": asset, "method": method, "source_minutes": len(values or [])}
        if values is not None:
            entry.update(status="available", forecast_kw=sum(values) / minutes)
        else:
            entry.update(status="held_missing_or_invalid_meters")
        results[profile] = entry
    return {"target": target.isoformat(), "scope": "test_assets_reference_only", "resources": results}


def complete_values(source, expected, *, signed):
    observed = [datetime.fromisoformat(timestamp) for timestamp, _ in source]
    values = [value for _, value in source]
    if observed != expected or not all(isfinite(value) and (signed or value >= 0) for value in values):
        return None
    return values


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--recovery-dir", type=Path)
    mode.add_argument("--input", type=Path)
    parser.add_argument("--ssh-config", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--target", type=at_hour)
    args = parser.parse_args()
    now = datetime.now(KST)
    target = args.target or scheduled_target(now)
    if args.recovery_dir:
        if args.ssh_config and (target.date() != now.date() or now >= target):
            raise SystemExit("Resource input publication outside the scheduled window")
        snapshot = read_windows(args.recovery_dir, target)
        if args.ssh_config:
            item = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {
                "name": "b1-resource-hourly-input", "namespace": "jammy-model"},
                "data": {"observations.json": json.dumps(snapshot, allow_nan=False)}}
            subprocess.run(
                ["/usr/bin/ssh", "-F", str(args.ssh_config), "-T", "cp-b2",
                 "sudo -n k3s kubectl -n jammy-model apply --server-side --field-manager=b1-resource-input -f -"],
                input=json.dumps(item), text=True, timeout=25, check=True,
            )
        else:
            print(json.dumps(snapshot, allow_nan=False))
        return
    try:
        report = forecast(json.loads(args.input.read_text()), target)
    except (FileNotFoundError, ValueError, KeyError, TypeError):
        print(json.dumps({"status": "held_missing_or_invalid_resource_input", "target": target.isoformat()}))
        return
    result = (json.dumps(report, allow_nan=False, sort_keys=True) + "\n").encode()
    if args.output:
        args.output.mkdir(exist_ok=True)
        path = args.output / ("resources-" + target.strftime("%Y-%m-%dT%H-KST") + ".json")
        write_once(path, result)
    print(result.decode().rstrip())


if __name__ == "__main__":
    main()
