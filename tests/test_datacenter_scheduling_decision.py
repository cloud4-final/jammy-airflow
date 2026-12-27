from pathlib import Path
import runpy
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "scripts/compare-datacenter-forecast.py"
benchmark = runpy.run_path(str(SCRIPT))["scheduling_policy_comparison"]


class FacilityDecisionTest(unittest.TestCase):
    def test_equal_peak_keeps_calibrated_start_and_all_jobs_finish(self):
        result = benchmark([100.0] * (60 * 24), "previous_day", 20)
        self.assertEqual(result["calibrated_fixed_hour"], 12)
        self.assertEqual(result["changed_starts_vs_calibrated_fixed"], 0)
        self.assertEqual(result["deadline_met_by_all_policies_days"], 28)
        self.assertEqual(result["guarded_forecast"]["changed_starts"], 0)
        self.assertEqual(result["versus_calibrated_fixed"]["unchanged_days"], 28)

    def test_final_observation_changes_the_score_without_changing_the_decision(self):
        history = [100.0] * (60 * 24)
        original = benchmark(history, "previous_day", 20)
        history[-12] = 150.0
        revised = benchmark(history, "previous_day", 20)
        self.assertEqual(revised["calibrated_fixed_hour"], original["calibrated_fixed_hour"])
        self.assertEqual(revised["changed_starts_vs_calibrated_fixed"], 0)
        self.assertGreater(revised["forecast_mean_peak_kw"], original["forecast_mean_peak_kw"])
        self.assertGreater(revised["mean_remaining_peak_above_hindsight_best_kw"], 0)

    def test_observed_low_load_moves_future_jobs_and_lowers_the_peak(self):
        history = [100.0] * (84 * 24)
        for day in range(56, 84):
            history[day * 24 + 13] = 80.0
        result = benchmark(history, "previous_day", 20)
        self.assertEqual(result["calibrated_fixed_hour"], 12)
        self.assertEqual(result["changed_starts_vs_calibrated_fixed"], 27)
        self.assertEqual(result["guarded_forecast"]["changed_starts"], 27)
        self.assertEqual(result["guarded_forecast"]["versus_calibrated_fixed"]["improved_days"], 27)
        self.assertEqual(result["deadline_met_by_all_policies_days"], 28)

    def test_unstable_low_load_keeps_fixed_schedule_under_move_guard(self):
        history = [100.0] * (84 * 24)
        for day in range(28, 84):
            history[day * 24 + 12 + day % 2] = 80.0
        result = benchmark(history, "previous_day", 20)
        self.assertEqual(result["calibrated_fixed_hour"], 12)
        self.assertGreater(result["changed_starts_vs_calibrated_fixed"], 0)
        self.assertGreaterEqual(result["guarded_forecast"]["move_threshold_kw"], 20)
        self.assertEqual(result["guarded_forecast"]["changed_starts"], 0)
