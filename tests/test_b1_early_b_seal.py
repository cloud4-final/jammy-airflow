from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
import unittest

import pyarrow as pa
import pyarrow.parquet as parquet

from jammy_b1_settlement.inputs import sealed_metering
from jammy_b1_settlement.settlement import Blocked, sha256


HOUR = datetime(2026, 12, 19, 3, tzinfo=timezone.utc)
OWNER = "ingest-b-fixture"
B_PREFIX = "jammy-meter/jammy-b/raw/profile=solar/dt=2026-12-19/hour=03/"
A_PREFIX = B_PREFIX.replace("jammy-b/", "jammy-a/")
ROW_COUNT = 812
FIRST_SEQ, FINAL_SEQ = 502, 704


class EarlyBSealTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.schema = pa.schema([
            ("event_id", pa.string()), ("routing_key", pa.string()), ("profile", pa.string()),
            ("schema_version", pa.int32()), ("event_time", pa.timestamp("ms", tz="UTC")),
            ("primary_value", pa.float64()), ("ingest_id", pa.string()),
        ])
        cls.rows = [
            {"event_id": f"fixture-{batch:03d}-{asset}", "routing_key": f"plant-{asset}",
             "profile": "solar", "schema_version": 1, "event_time": HOUR + timedelta(seconds=batch * 5),
             "primary_value": 12.0, "ingest_id": OWNER}
            for batch in range(203) for asset in range(4)
        ]

    def fixture(self, prefix=B_PREFIX, changed_rows=None):
        def file(batch_rows):
            buffer = pa.BufferOutputStream()
            parquet.write_table(pa.Table.from_pylist(batch_rows, schema=self.schema), buffer)
            return buffer.getvalue().to_pybytes()

        rows = self.rows if changed_rows is None else changed_rows
        groups = [(FIRST_SEQ, 599, rows[:392]), (600, FINAL_SEQ, rows[392:])]
        parts = {}
        entries = []
        for first, last, body_rows in groups:
            content = file(body_rows)
            key = f"{prefix}{OWNER}-{first}-{last}.parquet"
            manifest = {"manifest_version": 1, "schema_version": 1, "source": "jetstream", "stream": "raw-b",
                        "sha256": sha256(content), "rows": len(body_rows), "first_seq": first, "last_seq": last,
                        "min_event_time": body_rows[0]["event_time"].isoformat(),
                        "max_event_time": body_rows[-1]["event_time"].isoformat()}
            parts[key] = content
            parts[key.removesuffix(".parquet") + ".manifest.json"] = json.dumps(manifest).encode()
            entries.append({"key": key, "rows": len(body_rows), "sha256": manifest["sha256"]})
        latest = rows[-1]["event_time"]
        ids = b"\n".join(sorted(row["event_id"].encode() for row in rows)) + b"\n"
        seal = {
            "files": [entry["key"] for entry in entries], "rows": ROW_COUNT, "watermark": latest.isoformat(),
            "sealed_at": (latest + timedelta(seconds=7)).isoformat(),
            "closure": {"reason": "ingest_stopped", "failback_id": "fixture", "lease_epoch": 8,
                        "stream": "raw-b", "stream_last_seq": 705, "first_seq": FIRST_SEQ, "final_seq": FINAL_SEQ,
                        "rows": ROW_COUNT, "event_ids_sha256": sha256(ids), "verified_files": entries,
                        "ingest_gone_at": (latest + timedelta(seconds=4)).isoformat()},
        }
        return prefix + f"_SEALED-{OWNER}.json", parts, seal

    def check(self, key, parts, seal):
        parts[key] = json.dumps(seal).encode()
        req = SimpleNamespace(seal_keys=[key], supplement=None, asset_id="plant-0")
        return sealed_metering(req, lambda path, _: parts[path])

    def test_valid_two_file_812_rows_can_be_read_and_replayed(self):
        key, parts, seal = self.fixture()
        report = self.check(key, parts, seal)
        self.assertEqual(len(report[0]), 203)
        self.assertEqual(sum(file["rows"] for file in report[2].values()), 812)
        self.assertEqual(report, self.check(key, parts, seal))

    def test_non_b_and_missing_closure_remain_blocked(self):
        a_key, a_parts, a_seal = self.fixture(A_PREFIX)
        b_key, b_parts, b_seal = self.fixture()
        b_seal.pop("closure")
        for fixture in ((a_key, a_parts, a_seal), (b_key, b_parts, b_seal)):
            with self.subTest(scope=fixture[0]), self.assertRaisesRegex(Blocked, "without a B ingest closure"):
                self.check(*fixture)

    def test_normal_seal_does_not_require_closure_or_ingest_column(self):
        key, parts, seal = self.fixture(A_PREFIX)
        seal.pop("closure")
        seal["watermark"] = seal["sealed_at"] = (HOUR + timedelta(hours=1)).isoformat()
        for path in seal["files"]:
            table = parquet.read_table(pa.BufferReader(parts[path])).drop(["ingest_id"])
            output = pa.BufferOutputStream()
            parquet.write_table(table, output)
            parts[path] = output.getvalue().to_pybytes()
            mp = path.removesuffix(".parquet") + ".manifest.json"
            manifest = json.loads(parts[mp])
            parts[mp] = json.dumps({**manifest, "sha256": sha256(parts[path])}).encode()
        self.assertEqual(len(self.check(key, parts, seal)[0]), 203)

    def test_normal_a_and_early_b_can_share_an_hour_without_double_counting(self):
        a_key, a_parts, a_seal = self.fixture(A_PREFIX)
        a_seal.pop("closure")
        a_seal["watermark"] = a_seal["sealed_at"] = (HOUR + timedelta(hours=1)).isoformat()
        b_key, b_parts, b_seal = self.fixture()
        self.check(a_key, a_parts, a_seal)
        self.check(b_key, b_parts, b_seal)
        parts = {**a_parts, **b_parts}
        request = SimpleNamespace(seal_keys=[a_key, b_key], supplement=None, asset_id="plant-0")
        readings, seals, files = sealed_metering(request, lambda path, _: parts[path])
        self.assertEqual((len(readings), len(seals), len(files)), (203, 2, 4))

    def test_wrong_closure_summary_fields_are_blocked(self):
        for field, value in (
            ("lease_epoch", True), ("rows", 811), ("final_seq", 703), ("stream_last_seq", 703),
            ("stream", "raw-a2"), ("ingest_gone_at", HOUR.isoformat()), ("event_ids_sha256", "0" * 64),
        ):
            with self.subTest(field=field), self.assertRaises(Blocked):
                key, parts, seal = self.fixture()
                seal["closure"][field] = value
                self.check(key, parts, seal)

    def test_missing_wrong_and_duplicate_verified_files_are_blocked(self):
        for problem in ("missing", "wrong_digest", "duplicate"):
            with self.subTest(problem=problem), self.assertRaises(Blocked):
                key, parts, seal = self.fixture()
                checked = seal["closure"]["verified_files"]
                if problem == "missing":
                    checked.pop()
                elif problem == "wrong_digest":
                    checked[0]["sha256"] = "0" * 64
                else:
                    checked.append(checked[0])
                self.check(key, parts, seal)

    def test_stored_rows_must_match_owner_and_unique_events_across_all_assets(self):
        for attr, val in (("ingest_id", "other-owner"), ("event_id", self.rows[0]["event_id"])):
            with self.subTest(field=attr), self.assertRaises(Blocked):
                rows = self.rows[:]
                rows[1] = {**rows[1], attr: val}
                self.check(*self.fixture(changed_rows=rows))

    def test_closure_cannot_replace_observed_watermark(self):
        key, parts, seal = self.fixture()
        seal["watermark"] = (self.rows[-1]["event_time"] + timedelta(seconds=1)).isoformat()
        with self.assertRaisesRegex(Blocked, "newest event time"):
            self.check(key, parts, seal)

    def test_tampered_parquet_still_fails_existing_sha_check(self):
        key, parts, seal = self.fixture()
        parts[seal["files"][0]] += b"changed"
        with self.assertRaises(Blocked) as exc:
            self.check(key, parts, seal)
        self.assertEqual(exc.exception.code, "sha256_mismatch")


if __name__ == "__main__":
    unittest.main()
