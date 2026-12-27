"""Publish read-only evidence from the virtual scheduler on jammy-load to the B1 receipt inbox."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
from subprocess import run
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from jammy_b1_settlement.virtual_closeout import LOOKBACK, canonical_bytes, document_key
from jammy_b1_settlement.virtual_metering import ASSETS, STEP, TENANT, Archive, parse_time, validated_window


BASELINE = re.compile(r'virtual_dc_baseline event_id="([^"]+)" t_ms=(\d+) instruction_id="([^"]+)" base_kw=([^ ]+)')
METER_UNIT = "jammy-a-resource-metering.service"


def utc(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat()


def journal_baselines(start, end):
    result = run(
        ["journalctl", "--unit", METER_UNIT, "--since", f"@{int(start.timestamp())}",
         "--until", f"@{int(end.timestamp()) + 30}", "--output=cat", "--no-pager"],
        check=True, capture_output=True, text=True, timeout=15,
    )
    return result.stdout.splitlines()


def baseline_evidence(identifier, start, end, lines):
    first = int(start.timestamp() * 1000)
    last = int(end.timestamp() * 1000)
    readings = {}
    for line in lines:
        match = BASELINE.search(line)
        if not match:
            continue
        event_id, stamp, instruction_id, value = match.groups()
        if instruction_id != identifier or not first <= int(stamp) < last:
            continue
        entry = {"instruction_id": instruction_id, "t_ms": int(stamp), "base_kw": float(value)}
        if readings.setdefault(event_id, entry) != entry:
            raise ValueError("Conflicting published virtual datacenter baseline events")
    slots = {(entry["t_ms"] - first) // (STEP * 1000) for entry in readings.values()}
    if len(slots) != (last - first) // (STEP * 1000):
        return None
    return readings


def completed_receipts(state, since, now):
    db = sqlite3.connect((state / "ess.sqlite3").absolute().as_uri() + "?mode=ro", uri=True, timeout=4)
    db.row_factory = sqlite3.Row
    try:
        for row in db.execute(
            "SELECT * FROM schedules WHERE status='completed' AND end >= ? AND end <= ? ORDER BY end",
            (int(since.timestamp()), int(now.timestamp())),
        ):
            ack = state / f"ack-{row['instruction_id']}.json"
            if ack.is_file():
                yield "ess", {**dict(row), "ack_at": json.loads(ack.read_text())["ack_at"]}
    finally:
        db.close()
    datacenter = state / "virtual-datacenter.json"
    if datacenter.is_file():
        for job in json.loads(datacenter.read_text()).values():
            if job.get("started_at") and job.get("finished_at") and since.timestamp() <= job["end"] <= now.timestamp():
                yield "datacenter", {**job, "status": "completed"}


def publish_completed(state, archive, now, baselines=journal_baselines, since=None):
    existing = set()
    since = since or now - LOOKBACK
    for profile, source in completed_receipts(state, since, now):
        receipt = {key: source[key] for key in ("instruction_id", "approval_id", "power_kw", "status", "ack_at")}
        receipt.update(asset_id=ASSETS[profile], tenant_id=TENANT, virtual=True,
                       start=utc(source["start"]), end=utc(source["end"]),
                       finished_at=utc(source["finished_at"]) if profile == "ess" else source["finished_at"])
        key = document_key(profile, receipt)
        prefix = key.rsplit("/", 2)[0] + "/"
        if prefix not in existing:
            existing.update(archive.keys(prefix))
            existing.add(prefix)
        if key in existing:
            continue
        try:
            start, end, _, _ = validated_window(profile, receipt)
        except ValueError:
            print(f"unsupported_virtual_window {key}", flush=True)
            continue
        base = {} if profile == "ess" else baseline_evidence(
            receipt["instruction_id"], start, end, baselines(start, end))
        if base is None:
            print(f"waiting_for_virtual_baseline {key}", flush=True)
            continue
        if archive.put_once(key, canonical_bytes({
            "schema_version": 1, "profile": profile, "receipt": receipt, "datacenter_baselines": base,
        })):
            print(f"published {key}", flush=True)


class ReceiptExport:
    def __init__(self):
        self.documents = {}

    def keys(self, prefix):
        return []

    def put_once(self, key, data):
        self.documents[key] = json.loads(data)
        return True


def main():
    from contextlib import redirect_stdout

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, default=Path.home() / ".local/state/jammy-virtual-ess")
    parser.add_argument("--since", type=parse_time, help="Manually include older receipts still present in the journal")
    parser.add_argument("--stdout", action="store_true", help="Export completed receipts over a read-only SSH command")
    args = parser.parse_args()
    now = datetime.now(timezone.utc)
    if args.stdout:
        archive = ReceiptExport()
        with redirect_stdout(sys.stderr):
            publish_completed(args.state_dir, archive, now, since=args.since)
        print(json.dumps(archive.documents, sort_keys=True, allow_nan=False))
    else:
        publish_completed(args.state_dir, Archive(os.environ["B1_VIRTUAL_RECEIPT_BUCKET"]), now, since=args.since)


if __name__ == "__main__":
    main()
