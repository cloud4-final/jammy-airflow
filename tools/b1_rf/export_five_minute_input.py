"""Publish a bounded five-minute reference input through the A read-only path."""

import argparse
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys

from export_b1_input import load_recovery_module
from five_minute_shadow import KST, issue_slot


QUERY = """
SELECT profile, minute, count, sum / count
FROM jammy.summary_1m
WHERE (profile, routing_key) IN
      (('solar', 'plant-test-01'), ('ess', 'ess-test-01'), ('datacenter', 'dc-test-01'))
  AND count > 0
  AND ((minute >= %s AND minute < %s) OR (minute >= %s AND minute < %s))
ORDER BY profile, minute
"""


def read_meters(recovery, issue):
    current = recovery / "current"
    sys.path.insert(0, str(current))
    entry = load_recovery_module(current, "short_forecast_recovery_entry", "recovery-entrypoint.py")
    driver = load_recovery_module(current, "short_forecast_recovery_driver", "recovery_driver.py")
    dsn = recovery / "a-reader.dsn"
    os.environ["JAMMY_RECOVERY_A_DSN"] = str(dsn)
    settings = json.loads((recovery / "deployment.json").read_text())
    yesterday = issue - timedelta(days=1)
    with entry.a_reader_tunnel(settings, dsn), driver.open_a_db() as connection:
        if not driver.check_a_db(connection):
            raise RuntimeError("A primary read-only source is unavailable")
        rows = connection.execute(QUERY, (
            issue - timedelta(minutes=10), issue - timedelta(minutes=5),
            yesterday + timedelta(minutes=5), yesterday + timedelta(minutes=35),
        )).fetchall()
    return "".join(
        json.dumps({"profile": profile, "minute": minute.isoformat(), "samples": int(count),
                    "kw": float(power)}, allow_nan=False) + "\n"
        for profile, minute, count, power in rows if power is not None
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--recovery-dir", type=Path, required=True)
    destination = parser.add_mutually_exclusive_group(required=True)
    destination.add_argument("--prepare-only", type=Path)
    destination.add_argument("--ssh-config", type=Path)
    parser.add_argument("--issue", type=datetime.fromisoformat, help="Use a historical slot for prepare-only.")
    args = parser.parse_args()
    if args.issue is not None and (
        not args.prepare_only or args.issue.utcoffset() is None or args.issue != issue_slot(args.issue)
    ):
        parser.error("--issue requires --prepare-only and a timezone-aware five-minute slot")
    issue = issue_slot(args.issue or datetime.now(KST))
    payload = read_meters(args.recovery_dir, issue)
    if args.prepare_only:
        args.prepare_only.write_text(payload)
        return
    if issue_slot(datetime.now(KST)) != issue:
        raise SystemExit("The input slot expired during export")
    config = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": "b1-five-minute-shadow-input", "namespace": "jammy-model"},
        "data": {"observations.jsonl": payload, "issued-for.txt": issue.isoformat()},
    }
    subprocess.run(
        ["/usr/bin/ssh", "-F", str(args.ssh_config), "-T", "cp-b2",
         "sudo -n k3s kubectl -n jammy-model apply --server-side --field-manager=b1-short-shadow -f -"],
        input=json.dumps(config), text=True, check=True, timeout=25,
    )


if __name__ == "__main__":
    main()
