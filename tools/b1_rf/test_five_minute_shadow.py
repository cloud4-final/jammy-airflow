from datetime import datetime, timedelta
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from five_minute_shadow import shadow_receipt


class FiveMinuteShadowTest(unittest.TestCase):
    def test_issue_uses_completed_input_and_preserves_zero(self):
        issue = datetime.fromisoformat("2026-12-27T16:45:00+09:00")
        rows = []
        for i in range(5):
            ts = issue - timedelta(minutes=10 - i)
            yesterday = issue - timedelta(days=1) + timedelta(minutes=5 + i)
            rows.extend((
                {"profile": "solar", "minute": ts.isoformat(), "samples": 12, "kw": 0},
                {"profile": "ess", "minute": ts.isoformat(), "samples": 4, "kw": -2},
                {"profile": "datacenter", "minute": ts.isoformat(), "samples": 3, "kw": 99},
                {"profile": "datacenter", "minute": yesterday.isoformat(), "samples": 4, "kw": 88},
                {"profile": "solar", "minute": (ts + timedelta(minutes=10)).isoformat(),
                 "samples": 12, "kw": 100},
            ))
        with TemporaryDirectory() as directory:
            path = Path(directory) / "input.jsonl"
            path.write_text("\n".join(map(json.dumps, rows)))
            forecast = shadow_receipt(path, issue)["resources"]
        self.assertEqual([row["forecast_kw"] for row in forecast["solar"]], [0, 0, 0])
        self.assertEqual([row["forecast_kw"] for row in forecast["ess"]], [-2, -2, -2])
        self.assertEqual(forecast["datacenter"][0]["status"], "held_missing_metering")

    def test_adjacent_input_slot_cannot_be_reused(self):
        program = Path(__file__).with_name("five_minute_shadow.py")
        with TemporaryDirectory() as directory:
            path = Path(directory)
            meters = path / "observations.jsonl"
            meters.touch()
            issue_file = path / "issued-for.txt"
            issue_file.write_text("2026-12-27T16:40:00+09:00")
            output = subprocess.check_output([
                sys.executable, str(program), str(meters), "--issue", "2026-12-27T16:45:00+09:00",
                "--issue-file", str(issue_file),
            ], text=True)
        self.assertEqual(json.loads(output)["status"], "held_missing_or_stale_meter_file")


if __name__ == "__main__":
    unittest.main()
