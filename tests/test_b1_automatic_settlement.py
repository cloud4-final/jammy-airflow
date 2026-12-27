from datetime import datetime, timedelta, timezone
from decimal import Decimal
import importlib.util
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from jammy_b1_settlement import automatic
from jammy_b1_settlement.settlement import Blocked, Retryable, utc


START = datetime(2026, 12, 26, 5, tzinfo=timezone.utc)
END = START + timedelta(seconds=10)
WINDOW = {
    "instruction_id": "approved-test-instruction",
    "asset_id": "fixture-meter-a",
    "hour": utc(START),
    "seal_keys": ["jammy-a/raw/profile=solar/dt=2026-12-26/hour=05/_SEALED-fixture.json"],
    "baseline_kw": "10",
    "baseline_reference": "approved-baseline-fixture",
    "sample_period_seconds": 5,
}
REFS = [{"stream": "control-jammy-a", "sequences": [1, 2]}]
EVENTS = [
    {
        "schema_version": 1, "event_id": "instruction-fixture", "instruction_id": WINDOW["instruction_id"],
        "event_type": "instruction.received",
        "data": {"status": "accepted", "valid_from": utc(START), "valid_until": utc(END)},
    },
    {
        "schema_version": 1, "event_id": "command-fixture", "instruction_id": WINDOW["instruction_id"],
        "event_type": "command.result",
        "data": {
            "asset_id": WINDOW["asset_id"], "command_id": "fixture-command", "reduction_kw": "2",
            "status": "acked", "sent_at": utc(START), "acked_at": utc(START),
        },
    },
]
AFTER_ARCHIVE_END = START + timedelta(hours=1)
DAG_FILE = Path(__file__).resolve().parents[1] / "dags" / "b1_automatic_settlement.py"


class AutomaticPlanTest(unittest.TestCase):
    def load(self, window, asset=None, *, duplicate=False):
        if asset is None:
            asset = {"profile": "solar", "source": "field_meter", "metering_reference": "fixture-registration"}
        with TemporaryDirectory() as directory:
            plan = Path(directory) / "plan.json"
            plan.write_text(json.dumps({
                "schema_version": 1,
                "assets": {window["asset_id"]: asset},
                "windows": [window, window] if duplicate else [window],
            }))
            return automatic.load_windows(plan)

    def test_approved_initial_window(self):
        self.assertEqual(self.load(WINDOW), [WINDOW])

    def test_virtual_and_unregistered_scope_is_blocked(self):
        with self.assertRaises(Blocked):
            self.load({**WINDOW, "asset_id": "plant-test-03"})
        with self.assertRaises(Blocked):
            self.load(WINDOW, {"profile": "solar", "source": "simulation", "metering_reference": "fixture"})
        with self.assertRaises(Blocked):
            self.load(WINDOW, {"profile": "ess", "source": "field_meter", "metering_reference": "fixture"})

    def test_duplicate_and_correction_require_review(self):
        with self.assertRaises(Blocked):
            self.load(WINDOW, duplicate=True)
        with self.assertRaises(Blocked):
            self.load({**WINDOW, "supersedes_input_id": "sha256:" + "a" * 64})
        with self.assertRaises(Blocked):
            self.load({**WINDOW, "history_source": "jetstream"})


class AutomaticWindowTest(unittest.TestCase):
    def setUp(self):
        self.history = self.start_patch("archived_instruction", return_value=(REFS, EVENTS))
        self.existing = self.start_patch("has_saved_version", return_value=False)
        self.reader = self.start_patch("settlement_archive_reader")
        self.meter = self.start_patch("sealed_metering", return_value=(
            [(START, Decimal("7")), (START + timedelta(seconds=5), Decimal("7"))], {}, {},
        ))
        self.store = self.start_patch("save_result", return_value=1)

    def start_patch(self, name, **kwargs):
        mocked = patch.object(automatic, name, **kwargs)
        self.addCleanup(mocked.stop)
        return mocked.start()

    def test_writes_one_final_result_using_existing_calculation(self):
        status, result = automatic.settle_window(WINDOW, "scheduled-fixture", now=AFTER_ARCHIVE_END)
        self.assertEqual(status, "saved")
        self.assertEqual(result["decision"], "compliant")
        self.assertEqual(Decimal(result["details"]["observed_reduction_kw"]), Decimal("3"))
        self.store.assert_called_once_with(result, None, "scheduled-fixture")
        self.history.assert_called_once_with(WINDOW["instruction_id"], WINDOW["asset_id"])

    def test_open_interval_or_existing_version_does_not_read_metering(self):
        self.assertEqual(automatic.settle_window(WINDOW, "run", now=END)[0],
                         "waiting_for_archive_window_to_close")
        self.existing.return_value = True
        self.assertEqual(automatic.settle_window(WINDOW, "run", now=AFTER_ARCHIVE_END)[0], "existing_result")
        self.reader.assert_not_called()
        self.store.assert_not_called()

    def test_missing_ack_and_incomplete_metering_do_not_write(self):
        timed_out = {**EVENTS[1], "data": {**EVENTS[1]["data"], "status": "timeout", "acked_at": None}}
        self.history.return_value = REFS, [EVENTS[0], timed_out]
        self.assertEqual(automatic.settle_window(WINDOW, "run", now=AFTER_ARCHIVE_END)[0], "awaiting_valid_ack")
        self.reader.assert_not_called()
        self.history.return_value = REFS, EVENTS
        self.meter.return_value = [(START, Decimal("7"))], {}, {}
        self.assertEqual(automatic.settle_window(WINDOW, "run", now=AFTER_ARCHIVE_END)[0], "incomplete_metering")
        self.store.assert_not_called()

    def test_not_yet_sealed_can_be_retried(self):
        self.meter.side_effect = Retryable("archive_object_unavailable", "wait for original seal")
        with self.assertRaises(Retryable):
            automatic.settle_window(WINDOW, "run", now=AFTER_ARCHIVE_END)
        self.store.assert_not_called()

    def test_manual_concurrent_result_is_kept(self):
        self.existing.side_effect = [False, True]
        self.store.side_effect = Blocked("correction_required", "another writer committed first")
        self.assertEqual(automatic.settle_window(WINDOW, "run", now=AFTER_ARCHIVE_END), ("existing_result", None))


class AutomaticDagTest(unittest.TestCase):
    def test_schedule_requires_plan_and_dag_starts_paused(self):
        for plan, expected in (("", None), ("/read-only/verified-plan.json", "*/5 * * * *")):
            with self.subTest(plan=plan), patch.dict("os.environ", {automatic.PLAN_ENV: plan}):
                spec = importlib.util.spec_from_file_location("automatic_settlement_under_test", DAG_FILE)
                module = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(module)
                dag = module.b1_automatic_settlement()
                self.assertEqual(dag.schedule, expected)
                self.assertTrue(dag.is_paused_upon_creation)
                self.assertFalse(dag.catchup)
                self.assertEqual(dag.max_active_runs, 1)
