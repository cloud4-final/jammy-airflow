from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from export_b1_input import observations
from predict_live import at_hour, scheduled_target
from run_scheduled import load_input


class ScheduledInputTests(unittest.TestCase):
    def test_first_target_is_eight_in_seoul(self):
        exporter = at_hour("2026-12-25T22:00:00+00:00") + timedelta(minutes=35)
        worker = exporter + timedelta(minutes=15)
        target = at_hour("2026-12-26T08:00:00+09:00")
        self.assertEqual(scheduled_target(exporter), target)
        self.assertEqual(scheduled_target(worker), target)

    def test_hourly_export_requires_complete_window(self):
        target = at_hour("2026-12-25T09:00:00+09:00")
        rows = [
            ("solar-a", target - timedelta(hours=lag), 2.5, 60)
            for lag in range(25, 1, -1)
        ]
        payload = observations(rows, {"solar-a": 20}, target, 2)
        self.assertEqual(len(payload.splitlines()), 25)
        rows[7] = (*rows[7][:3], 59)
        with self.assertRaisesRegex(ValueError, "asset-hours missing"):
            observations(rows, {"solar-a": 20}, target, 2)

    def test_rejects_previous_days_projection(self):
        target = at_hour("2026-12-25T09:00:00+09:00")
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            projection = folder / "input-generation"
            projection.mkdir()
            (projection / "target.txt").write_text(target.isoformat())
            (folder / "..data").symlink_to(projection)
            self.assertEqual(load_input(folder, target), projection.resolve() / "observations.csv")
            with self.assertRaisesRegex(ValueError, "does not match"):
                load_input(folder, target + timedelta(days=1))
