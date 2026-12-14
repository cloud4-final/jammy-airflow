from datetime import datetime, timedelta, timezone
from decimal import Decimal
import unittest

from jammy_b1_settlement.settlement import Blocked, WindowRequest, covers_window, reconcile, utc


START = datetime(2026, 12, 14, 5, tzinfo=timezone.utc)
END = START + timedelta(seconds=11)
SEAL = "jammy-a/raw/profile=solar/dt=2026-12-14/hour=05/_SEALED-trial.json"
CONF = {
    "hour": utc(START),
    "instruction_id": "metering-gap-trial",
    "asset_id": "plant-trial",
    "seal_keys": [SEAL],
    "history_refs": [{"stream": "control-jammy-a", "sequences": [1, 2]}],
    "baseline_kw": "10",
    "baseline_reference": "trial baseline",
    "sample_period_seconds": 5,
}
EVENTS = [
    {
        "schema_version": 1, "event_id": "instruction", "instruction_id": CONF["instruction_id"],
        "event_type": "instruction.received",
        "data": {"status": "accepted", "valid_from": utc(START), "valid_until": utc(END)},
    },
    {
        "schema_version": 1, "event_id": "command", "instruction_id": CONF["instruction_id"],
        "event_type": "command.result",
        "data": {
            "asset_id": CONF["asset_id"], "command_id": "trial-command", "reduction_kw": "2",
            "status": "acked", "sent_at": utc(START), "acked_at": utc(START),
        },
    },
]


def at_ms(offset):
    return START + timedelta(milliseconds=offset)


def calculate(offsets, **overrides):
    request = WindowRequest.from_conf({**CONF, **overrides})
    readings = [(at_ms(offset), Decimal("7")) for offset in offsets]
    return reconcile(request, EVENTS, readings, {SEAL: "seal-hash"}, {})


class MeteringGapToleranceTests(unittest.TestCase):
    def test_default_and_explicit_zero_preserve_existing_result(self):
        result = calculate([1000, 6000])
        self.assertEqual(result, calculate([1000, 6000], metering_gap_tolerance_ms=0))
        self.assertEqual(result["input_id"], "sha256:42c7f9e75a667d7696c3c452f83263a7a0825f8aae1ec86c32da3d976ca1b38e")
        self.assertEqual(result["decision"], "compliant")
        self.assertNotIn("metering_gap_policy", result["details"]["inputs"])
        self.assertNotIn("metering_gap_diagnostics", result["details"])

    def test_tolerance_changes_coverage_but_not_reduction(self):
        offsets = [1000, 6289]
        strict = calculate(offsets)
        trial = calculate(offsets, metering_gap_tolerance_ms=500)
        self.assertEqual(strict["decision"], "pending")
        self.assertEqual(strict["details"]["reason"], "incomplete_metering")
        self.assertEqual(trial["decision"], "compliant")
        self.assertEqual(trial["details"]["observed_reduction_kw"], strict["details"]["observed_reduction_kw"])
        self.assertEqual(trial["details"]["inputs"]["metering_gap_policy"], {"version": 1, "tolerance_ms": 500})
        self.assertEqual(trial["details"]["metering_gap_diagnostics"], {
            "max_interval_ms": 5289, "intervals_over_nominal": 1, "intervals_over_limit": 0,
        })

    def test_interior_limit_is_inclusive_and_real_gaps_remain_pending(self):
        self.assertEqual(calculate([500, 6000], metering_gap_tolerance_ms=500)["decision"], "compliant")
        for offsets in ([500, 6001], [1000, 9000]):
            with self.subTest(offsets=offsets):
                result = calculate(offsets, metering_gap_tolerance_ms=500)
                self.assertEqual(result["decision"], "pending")
                self.assertEqual(result["details"]["reason"], "incomplete_metering")
                self.assertEqual(result["details"]["metering_gap_diagnostics"]["intervals_over_limit"], 1)

    def test_window_edges_keep_existing_five_second_limit(self):
        for offsets in ([5000, 10000], [1000, 5999]):
            with self.subTest(offsets=offsets):
                times = list(map(at_ms, offsets))
                self.assertFalse(covers_window(times, START, END, 5, metering_gap_tolerance_ms=500))
        self.assertTrue(covers_window([at_ms(1000), at_ms(6000)], START, END, 5, metering_gap_tolerance_ms=500))

    def test_replay_requires_the_same_policy(self):
        offsets = [1000, 6289]
        strict = calculate(offsets)
        trial = calculate(offsets, metering_gap_tolerance_ms=500)
        self.assertNotEqual(trial["input_id"], strict["input_id"])
        self.assertEqual(trial, calculate(offsets, metering_gap_tolerance_ms=500, expected_input_id=trial["input_id"]))
        for tolerance in (0, 400):
            with self.subTest(tolerance=tolerance), self.assertRaises(Blocked) as error:
                calculate(offsets, metering_gap_tolerance_ms=tolerance, expected_input_id=trial["input_id"])
            self.assertEqual(error.exception.code, "input_version_changed")

    def test_nonzero_tolerance_requires_a_five_second_run(self):
        for value in (-1, 501, True, 0.5, None, "500"):
            with self.subTest(value=value), self.assertRaises(Blocked):
                WindowRequest.from_conf({**CONF, "metering_gap_tolerance_ms": value})
        for period in (None, 6):
            with self.subTest(period=period), self.assertRaises(Blocked):
                WindowRequest.from_conf({**CONF, "sample_period_seconds": period, "metering_gap_tolerance_ms": 500})


if __name__ == "__main__":
    unittest.main()
