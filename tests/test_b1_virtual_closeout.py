from contextlib import closing
from datetime import datetime, timedelta, timezone
import importlib.util
import io
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from jammy_b1_settlement.settlement import Retryable
from jammy_b1_settlement.virtual_closeout import archive_hours, import_completed_receipts, reconcile_completed
from jammy_b1_settlement.virtual_metering import ASSETS, digest, ess_message


BASE = datetime(2026, 12, 26, 7, 59, 30, tzinfo=timezone.utc)
SUBJECT = Path(__file__).parents[1] / "scripts/export-completed-virtual-instructions.py"
SPEC = importlib.util.spec_from_file_location("virtual_export", SUBJECT)
exporter = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(exporter)


class MemoryArchive:
    def __init__(self):
        self.objects = {}
        self.writes = 0

    def keys(self, prefix):
        return sorted(key for key in self.objects if key.startswith(prefix))

    def read(self, key, limit):
        if key not in self.objects:
            raise Retryable("virtual_object_pending", key)
        assert len(self.objects[key]) <= limit
        return self.objects[key]

    def put_once(self, key, data):
        if key in self.objects:
            assert self.objects[key] == data
            return False
        self.objects[key] = data
        self.writes += 1
        return True


def archived_fixture(meter, profile, start, end):
    first_slot = start - timedelta(seconds=15) if profile == "ess" else start
    last_slot = end if profile == "ess" else end - timedelta(seconds=15)
    slots = [first_slot + timedelta(seconds=15 * n)
             for n in range((last_slot - first_slot) // timedelta(seconds=15) + 1)]
    for hour in archive_hours(profile, start, end):
        prefix = f"jammy-a/raw/profile={profile}/dt={hour:%Y-%m-%d}/hour={hour:%H}/"
        data = [
            {"event_id": f"tick-{i}", "event_time": t,
             "routing_key": ASSETS[profile], "profile": profile, "schema_version": 1,
             "primary_value": 12.0 if profile == "ess" else 210.0,
             "payload": ess_message()(soc_pct=52).SerializeToString()}
            for i, t in enumerate(slots) if hour <= t < hour + timedelta(hours=1)
        ]
        sink = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(data), sink)
        content = sink.getvalue()
        key = prefix + "meter.parquet"
        meter.objects[key] = content
        meter.objects[key.removesuffix(".parquet") + ".manifest.json"] = json.dumps({
            "schema_version": 1, "rows": len(data), "min_event_time": data[0]["event_time"].isoformat(),
            "max_event_time": data[-1]["event_time"].isoformat(), "sha256": digest(content),
        }).encode()
        close_time = (hour + timedelta(hours=1)).isoformat()
        for lane in ("a1", "a2"):
            meter.objects[prefix + f"_SEALED-jammy-platform-ingest-{lane}-fixture.json"] = json.dumps({
                "files": [key], "watermark": close_time, "sealed_at": close_time, "rows": len(data),
            }).encode()


class VirtualCloseoutTest(unittest.TestCase):
    def test_discovers_scheduler_receipts_and_waits_for_both_cross_hour_archives(self):
        end = BASE + timedelta(minutes=1)
        epoch = int(BASE.timestamp())
        receipts, metering, results = MemoryArchive(), MemoryArchive(), MemoryArchive()
        notifications = []
        observe = lambda key, status: notifications.append((key, status))
        with TemporaryDirectory() as temp:
            state = Path(temp)
            with closing(sqlite3.connect(state / "ess.sqlite3")) as db, db:
                db.execute("""CREATE TABLE schedules (
                    instruction_id TEXT, approval_id TEXT, power_kw REAL, start INTEGER, end INTEGER,
                    status TEXT, finished_at INTEGER)""")
                db.executemany("INSERT INTO schedules VALUES (?, ?, ?, ?, ?, ?, ?)", [
                    ("ess-id", "ess-approval", 12, epoch, epoch + 60, "completed", epoch + 60),
                    ("unfinished", "other-approval", 12, epoch, epoch + 60, "interrupted", epoch + 60),
                ])
            ack = (BASE - timedelta(seconds=30)).isoformat()
            (state / "ack-ess-id.json").write_text(json.dumps({"ack_at": ack}))
            (state / "virtual-datacenter.json").write_text(json.dumps({"dc-id": {
                "instruction_id": "dc-id", "approval_id": "dc-approval", "power_kw": 10, "start": epoch,
                "end": epoch + 60, "ack_at": ack, "started_at": BASE.isoformat(), "finished_at": end.isoformat(),
            }}))

            def baselines(start, finish):
                self.assertEqual((start, finish), (BASE, end))
                return [f'virtual_dc_baseline event_id="tick-{i}" t_ms={(epoch + i * 15) * 1000}'
                        ' instruction_id="dc-id" base_kw=200 workload_kw=10' for i in range(4)]

            exporter.publish_completed(state, receipts, end + timedelta(seconds=1), lambda *_: [])
            self.assertEqual(receipts.writes, 1)
            exporter.publish_completed(state, receipts, end + timedelta(seconds=1), baselines)
            exporter.publish_completed(state, receipts, end + timedelta(seconds=1), baselines)
            self.assertEqual(receipts.writes, 2)
        imported = MemoryArchive()
        stream = json.dumps({key: json.loads(value) for key, value in receipts.objects.items()}).encode()
        with patch("jammy_b1_settlement.virtual_closeout.run") as ssh:
            ssh.return_value.stdout = stream
            self.assertEqual(import_completed_receipts(imported, "/mounted/ssh"), 2)
            self.assertEqual(import_completed_receipts(imported, "/mounted/ssh"), 0)
        self.assertEqual(imported.objects, receipts.objects)
        for profile in ASSETS:
            archived_fixture(metering, profile, BASE, end)
        missing = next(key for key in metering.objects if "profile=ess/" in key and "/hour=08/_SEALED-" in key)
        missing_body = metering.objects.pop(missing)
        reconcile_completed(receipts, metering, results, observe, end + timedelta(seconds=1))
        self.assertEqual(results.writes, 0)
        self.assertEqual({status for _, status in notifications}, {"waiting_for_archive_hour"})

        ready = end.replace(hour=9, minute=1, second=0)
        reconcile_completed(receipts, metering, results, observe, ready)
        self.assertEqual(results.writes, 1, notifications)
        self.assertTrue(any(status == "virtual_seals_pending" for _, status in notifications))
        metering.objects[missing] = missing_body
        reconcile_completed(receipts, metering, results, observe, ready)
        reconcile_completed(receipts, metering, results, observe, ready)
        self.assertEqual(results.writes, 2)
        rows = {json.loads(value)["operating_result"]["asset_id"]: json.loads(value)["operating_result"]
                for value in results.objects.values()}
        self.assertEqual(rows["ess-test-01"]["observed_kw"], 12)
        self.assertEqual(rows["dc-test-01"]["observed_kw"], 10)
        for row in rows.values():
            self.assertEqual(row["decision"], "compliant")
            self.assertEqual(row["samples"], 4)
            self.assertEqual(len(row["input"]["seals"]), 4)
