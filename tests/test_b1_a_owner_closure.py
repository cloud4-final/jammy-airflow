from datetime import datetime, timedelta, timezone
import json
import unittest

import pyarrow as pa
import pyarrow.parquet as parquet

from jammy_b1_settlement.inputs import sealed_metering
from jammy_b1_settlement.settlement import Blocked, WindowRequest, reconcile, sha256, utc


HOUR = datetime(2026, 12, 20, 10, tzinfo=timezone.utc)
END = HOUR + timedelta(hours=1)
PREFIX = "jammy-a/raw/profile=solar/dt=2026-12-20/hour=10/"
ASSET = "plant-trial"
NORMAL = PREFIX + "_SEALED-live.json"
RETIRED = PREFIX + "_SEALED-retired.json"
SCHEMA = pa.schema([
    ("event_id", pa.string()), ("routing_key", pa.string()), ("profile", pa.string()),
    ("schema_version", pa.int32()), ("event_time", pa.timestamp("ms", tz="UTC")),
    ("primary_value", pa.float64()), ("ingest_id", pa.string()), ("payload", pa.binary()),
])
CONFIG = {
    "hour": utc(HOUR), "instruction_id": "owner-closure-trial", "asset_id": ASSET,
    "history_refs": [{"stream": "control-jammy-a", "sequences": [1, 2]}],
    "baseline_kw": "10", "baseline_reference": "fixture", "sample_period_seconds": 5,
}
EVENTS = [
    {"schema_version": 1, "event_id": "received", "instruction_id": CONFIG["instruction_id"],
     "event_type": "instruction.received",
     "data": {"status": "accepted", "valid_from": utc(HOUR), "valid_until": utc(HOUR + timedelta(seconds=16))}},
    {"schema_version": 1, "event_id": "command", "instruction_id": CONFIG["instruction_id"],
     "event_type": "command.result", "data": {"asset_id": ASSET, "command_id": "fixture",
      "reduction_kw": "2", "status": "acked", "sent_at": utc(HOUR), "acked_at": utc(HOUR)}},
]


def at(seconds):
    return HOUR + timedelta(seconds=seconds)


def seal_for(objects, owner, offsets, *, row_owner=None, payload_overrides=None):
    rows = [
        {"event_id": f"e-{seconds}", "routing_key": ASSET, "profile": "solar", "schema_version": 1,
         "event_time": at(seconds), "primary_value": 7.0, "ingest_id": row_owner or owner,
         "payload": (payload_overrides or {}).get(seconds, b"measure")}
        for seconds in offsets
    ]
    buf = pa.BufferOutputStream()
    parquet.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), buf)
    body = buf.getvalue().to_pybytes()
    key = PREFIX + f"{owner}-1-2.parquet"
    objects[key] = body
    objects[key.removesuffix(".parquet") + ".manifest.json"] = json.dumps({
        "manifest_version": 1, "schema_version": 1, "source": "jetstream", "stream": "raw-a2",
        "sha256": sha256(body), "rows": len(rows), "first_seq": 1, "last_seq": 2,
        "min_event_time": utc(at(min(offsets))), "max_event_time": utc(at(max(offsets))),
    }).encode()
    seal = {"files": [key], "rows": len(rows), "watermark": utc(END), "sealed_at": utc(END + timedelta(minutes=31))}
    if owner == "retired":
        seal["watermark"] = utc(at(max(offsets)))
        seal["owner_closure"] = {
            "version": 1, "owner": owner, "receive_grace_floor": utc(at(max(offsets))),
            "lateness_ms": 600000, "grace_ms": 900000,
            "archived_through_by_stream": {"raw-a2": utc(END + timedelta(minutes=30))},
        }
    return seal


class SiteAOwnerClosureTest(unittest.TestCase):
    def setUp(self):
        self.objects = {}
        self.normal = seal_for(self.objects, "live", [1, 11])
        self.retired = seal_for(self.objects, "retired", [1, 6])

    def read(self, keys=(NORMAL, RETIRED)):
        self.objects[NORMAL] = json.dumps(self.normal).encode()
        self.objects[RETIRED] = json.dumps(self.retired).encode()
        request = WindowRequest.from_conf({**CONFIG, "seal_keys": list(keys)})
        return request, sealed_metering(request, lambda key, limit: self.objects[key])

    def test_unique_old_owner_row_closes_the_gap_and_duplicate_collapses(self):
        before, sparse = self.read((NORMAL,))
        self.assertEqual(reconcile(before, EVENTS, *sparse)["details"]["reason"], "incomplete_metering")
        request, complete = self.read()
        self.assertEqual(len(complete[0]), 3)
        result = reconcile(request, EVENTS, *complete)
        self.assertEqual(result["decision"], "compliant")
        self.assertEqual(result, reconcile(request, EVENTS, *self.read()[1]))
        self.assertEqual(self.retired["watermark"], utc(at(6)))

    def test_verified_retired_seal_does_not_make_an_incomplete_instruction_compliant(self):
        self.normal = seal_for(self.objects, "live", [1])
        request, data = self.read()
        self.assertEqual(reconcile(request, EVENTS, *data)["details"]["reason"], "incomplete_metering")

    def test_existing_seal_without_closure_is_rejected(self):
        self.retired.pop("owner_closure")
        with self.assertRaises(Blocked):
            self.read()

    def test_needs_a_normal_a_seal_in_the_same_partition(self):
        with self.assertRaisesRegex(Blocked, "same hour and archive"):
            self.read((RETIRED,))

    def test_rejects_mismatched_owner(self):
        self.retired = seal_for(self.objects, "retired", [1, 6], row_owner="other")
        with self.assertRaisesRegex(Blocked, "different ingest owner"):
            self.read()

    def test_rejects_unattested_stream(self):
        self.retired["owner_closure"]["archived_through_by_stream"] = {
            "raw-a1": utc(END + timedelta(minutes=30)),
        }
        with self.assertRaisesRegex(Blocked, "file differs from the stream"):
            self.read()

    def test_rejects_open_hour(self):
        self.retired["owner_closure"]["archived_through_by_stream"]["raw-a2"] = utc(END + timedelta(minutes=20))
        with self.assertRaisesRegex(Blocked, "hour and grace"):
            self.read()

    def test_rejects_any_copy_with_a_different_body(self):
        self.retired = seal_for(self.objects, "retired", [1, 6], payload_overrides={1: b"different"})
        with self.assertRaisesRegex(Blocked, "conflicting body"):
            self.read()

    def test_rejects_wrong_actual_watermark(self):
        self.retired["watermark"] = utc(at(7))
        with self.assertRaisesRegex(Blocked, "watermark differs"):
            self.read()
