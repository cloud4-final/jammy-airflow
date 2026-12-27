from datetime import datetime, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from export_b1_input import observations
from predict_live import at_hour, scheduled_target
from run_scheduled import load_input, main


class ScheduledInputTests(unittest.TestCase):
    def test_scheduled_forecast_uses_the_blended_model_and_keeps_an_existing_result(self):
        target = at_hour("2026-12-27T08:00:00+09:00")
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / "target.txt").write_text(target.isoformat())
            bundle = folder / "model.gz"
            s = "a" * 64
            report = {"target_utc": "2026-12-26T23:00:00+00:00", "model": "rf_1m_rf_3m",
                      "model_sha256": s, "predictions": [{"asset": "solar-a", "power_kw": 2.5}]}
            cli = ["run", "--input", str(folder), "--bundle", str(bundle), "--model-sha", s,
                   "--target", target.isoformat(), "--output", str(folder)]
            with patch("sys.argv", cli), patch("run_scheduled.predict", return_value=report) as predict, patch("builtins.print"):
                main()
                predict.assert_called_once_with(bundle, s, folder / "observations.csv", target, "rf_1m_rf_3m")
                result = folder / "2026-12-27T08-KST.json"
                self.assertEqual(json.loads(result.read_text()), report)
                result.write_text('{"model":"rf_3m"}\n')
                with self.assertRaisesRegex(SystemExit, "Different forecast already published"):
                    main()
                self.assertEqual(result.read_text(), '{"model":"rf_3m"}\n')

    def test_first_target_is_eight_in_seoul(self):
        exporter = at_hour("2026-12-25T22:00:00+00:00") + timedelta(minutes=35)
        worker = exporter + timedelta(minutes=15)
        target = at_hour("2026-12-26T08:00:00+09:00")
        self.assertEqual(scheduled_target(exporter), target)
        self.assertEqual(scheduled_target(worker), target)
        self.assertEqual(scheduled_target(exporter + timedelta(minutes=17)), target)

    def test_uses_the_next_daylight_hour_at_boundaries(self):
        for now, expected in (
            ("2026-12-27T00:15:00+09:00", "2026-12-27T08:00:00+09:00"),
            ("2026-12-27T07:59:59+09:00", "2026-12-27T08:00:00+09:00"),
            ("2026-12-27T08:00:00+09:00", "2026-12-27T09:00:00+09:00"),
            ("2026-12-27T16:50:00+09:00", "2026-12-27T17:00:00+09:00"),
            ("2026-12-27T17:00:00+09:00", "2026-12-28T08:00:00+09:00"),
            ("2026-12-27T23:59:59+09:00", "2026-12-28T08:00:00+09:00"),
        ):
            with self.subTest(now=now):
                self.assertEqual(scheduled_target(datetime.fromisoformat(now)), at_hour(expected))

    def test_missing_projection_does_not_publish(self):
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            cli = ["run", "--input", str(folder), "--bundle", str(folder / "model.gz"),
                   "--model-sha", "a" * 64, "--output", str(folder / "output"),
                   "--target", "2026-12-27T17:00:00+09:00"]
            with patch("sys.argv", cli), patch("run_scheduled.predict") as predict:
                with self.assertRaisesRegex(SystemExit, "B1_RF_INPUT_OR_RESULT_BLOCKED"):
                    main()
                predict.assert_not_called()
            self.assertFalse((folder / "output").exists())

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
