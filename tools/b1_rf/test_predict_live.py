import csv
from datetime import timedelta
import gzip
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from predict_live import at_hour, predict, write_once


class ForecastTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.output_dir = Path(temporary.name)
        self.bundle = self.output_dir / "forest.json.gz"
        self.input = self.output_dir / "input.csv"
        self.target = at_hour("2026-12-25T12:00:00+09:00")
        node = [[-1], [-1], [0], [0.1], [0.25]]
        data = gzip.compress(json.dumps({"lag_hours": 2, "models": {"rf_3m": {"trees": [node]}}}).encode())
        self.bundle.write_bytes(data)
        self.checksum = hashlib.sha256(data).hexdigest()

    def observations(self, count):
        with self.input.open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["plant_id", "capacity_kw", "interval_start_utc", "interval_avg_power_kw", "provenance"])
            for lag in range(2, 2 + count):
                writer.writerow(["solar-a", 20, (self.target - timedelta(hours=lag)).isoformat(), 4, "observed"])

    def test_verified_bundle_predicts_and_preserves_existing_file(self):
        self.observations(24)
        result = predict(self.bundle, self.checksum, self.input, self.target, "rf_3m")
        self.assertEqual(result["predictions"], [{"asset": "solar-a", "power_kw": 5.0}])
        forecast = self.output_dir / "forecast.json"
        payload = json.dumps(result).encode()
        write_once(forecast, payload)
        write_once(forecast, payload)
        with self.assertRaisesRegex(ValueError, "Different forecast"):
            write_once(forecast, b"other")
        self.assertEqual(forecast.read_bytes(), payload)

    def test_incomplete_hourly_input_is_rejected(self):
        self.observations(23)
        with self.assertRaisesRegex(ValueError, "Incomplete hourly input"):
            predict(self.bundle, self.checksum, self.input, self.target, "rf_3m")
