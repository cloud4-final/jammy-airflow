"""Publish a complete hourly solar input using the existing A recovery reader."""

import argparse
import csv
from datetime import datetime, timedelta
import importlib.util
from io import StringIO
import json
import math
import os
from pathlib import Path
import subprocess
import sys

from predict_live import at_hour, KST


QUERY = """
SELECT routing_key, date_trunc('hour', minute), avg(sum / count), count(*)
FROM jammy.summary_1m
WHERE profile = 'solar' AND count > 0 AND routing_key = ANY(%s)
  AND minute >= %s AND minute < %s
GROUP BY 1, 2 ORDER BY 1, 2
"""


def load_recovery_module(directory, name, filename):
    spec = importlib.util.spec_from_file_location(name, directory / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def observations(rows, capacities, target, lag):
    if not capacities or any(not math.isfinite(kw) or kw <= 0 for kw in capacities.values()):
        raise ValueError("Approved capacity catalog is empty or invalid")
    start = target - timedelta(hours=lag + 23)
    hours = {start + timedelta(hours=n) for n in range(24)}
    expected = {(asset, hour) for asset in capacities for hour in hours}
    complete = {(asset, hour) for asset, hour, _, minutes in rows if minutes == 60}
    if expected != complete or len(rows) != len(complete):
        raise ValueError(f"Incomplete hourly input: {len(expected - complete)} asset-hours missing")
    result = StringIO(newline="")
    writer = csv.writer(result)
    writer.writerow(("plant_id", "capacity_kw", "interval_start_utc", "interval_avg_power_kw", "provenance"))
    for asset, hour, power, _ in rows:
        if power is None or not math.isfinite(power) or power < 0:
            raise ValueError(f"Invalid solar observation: {asset} at {hour.isoformat()}")
        writer.writerow((asset, capacities[asset], hour.isoformat(), power, "observed"))
    return result.getvalue()


def prepare(args):
    directory = args.recovery_dir / "current"
    sys.path.insert(0, str(directory))
    entry = load_recovery_module(directory, "forecast_recovery_entrypoint", "recovery-entrypoint.py")
    driver = load_recovery_module(directory, "forecast_recovery_driver", "recovery_driver.py")
    settings = json.loads((args.recovery_dir / "deployment.json").read_text())
    dsn = args.recovery_dir / "a-reader.dsn"
    capacities = json.loads(args.capacities.read_text())
    os.environ["JAMMY_RECOVERY_A_DSN"] = str(dsn)
    with entry.a_reader_tunnel(settings, dsn), driver.open_a_db() as conn:
        if not driver.check_a_db(conn):
            raise RuntimeError("The required A primary read-only connection is unavailable")
        rows = conn.execute(QUERY, (
            sorted(capacities),
            args.target - timedelta(hours=args.lag + 23),
            args.target - timedelta(hours=args.lag - 1),
        )).fetchall()
    return observations(rows, capacities, args.target, args.lag)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--recovery-dir", type=Path, required=True)
    parser.add_argument("--capacities", type=Path, required=True)
    parser.add_argument("--ssh-config", type=Path, required=True)
    parser.add_argument("--target", type=at_hour)
    parser.add_argument("--lag", type=int, choices=(1, 2), default=2)
    parser.add_argument("--prepare-only", type=Path, help="Write an input file without publishing it.")
    args = parser.parse_args()
    now = datetime.now(KST)
    if args.target is None:
        args.target = now.replace(hour=9, minute=0, second=0, microsecond=0)
    if not args.prepare_only and (args.target.date() != now.date() or now >= args.target):
        raise SystemExit("The scheduled target is outside its publication window")
    payload = prepare(args)
    if args.prepare_only:
        args.prepare_only.write_text(payload)
        return
    resource = {
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": "b1-rf-hourly-input", "namespace": "jammy-model"},
        "data": {"observations.csv": payload, "target.txt": args.target.isoformat()},
    }
    subprocess.run(
        ["/usr/bin/ssh", "-F", str(args.ssh_config), "-T", "cp-b2",
         "sudo -n k3s kubectl -n jammy-model apply --server-side --field-manager=b1-rf-input -f -"],
        input=json.dumps(resource), text=True, check=True, timeout=25,
    )
    print(json.dumps({"status": "input_published", "target_kst": args.target.isoformat()}))


if __name__ == "__main__":
    main()
