import importlib.util
import os
import unittest
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from jammy_b1_settlement import history_ingest
from jammy_b1_settlement.settlement import Blocked

DAG_FILE = Path(__file__).resolve().parents[1] / "dags" / "b1_control_history.py"
ENV = "B1_CONTROL_HISTORY_SCHEDULE"
TAKEOVER_ENABLED = "B1_TAKEOVER_CONTROL_HISTORY_ENABLED"
TAKEOVER_SCHEDULE = "B1_TAKEOVER_CONTROL_HISTORY_SCHEDULE"


def load_dag(schedule=None, *, takeover=False, enabled=None, takeover_schedule=None):
    env = {k: v for k, v in os.environ.items() if k not in (ENV, TAKEOVER_ENABLED, TAKEOVER_SCHEDULE)}
    if schedule is not None:
        env[ENV] = schedule
    if enabled is not None:
        env[TAKEOVER_ENABLED] = enabled
    if takeover_schedule is not None:
        env[TAKEOVER_SCHEDULE] = takeover_schedule
    with mock.patch.dict(os.environ, env, clear=True):
        spec = importlib.util.spec_from_file_location("b1_control_history_under_test", DAG_FILE)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module.b1_takeover_control_history() if takeover else module.b1_control_history()


class ControlHistoryDagTest(unittest.TestCase):
    def test_default_is_manual(self):
        for value in (None, "", "   "):
            with self.subTest(value=value):
                self.assertIsNone(load_dag(value).schedule)

    def test_cron_from_env(self):
        self.assertEqual(load_dag("*/2 * * * *").schedule, "*/2 * * * *")

    def test_run_limits(self):
        dag = load_dag("*/2 * * * *")
        self.assertEqual(dag.dag_id, "b1_control_history")
        self.assertEqual(dag.max_active_runs, 1)
        self.assertFalse(dag.catchup)
        self.assertEqual(dag.dagrun_timeout, timedelta(seconds=90))
        self.assertEqual([t.task_id for t in dag.tasks], ["archive_control_events"])

    def test_takeover_requires_explicit_enable_and_has_its_own_schedule(self):
        self.assertIsNone(load_dag(takeover=True, takeover_schedule="*/5 * * * *").schedule)
        takeover = load_dag("*/2 * * * *", takeover=True, enabled="true", takeover_schedule="*/5 * * * *")
        self.assertEqual(takeover.dag_id, "b1_takeover_control_history")
        self.assertEqual(takeover.schedule, "*/5 * * * *")
        self.assertEqual(takeover.max_active_runs, 1)
        self.assertFalse(takeover.catchup)
        self.assertEqual(load_dag("*/2 * * * *", enabled="true", takeover_schedule="*/5 * * * *").schedule,
                         "*/2 * * * *")


class TakeoverConfigurationTest(unittest.TestCase):
    def setUp(self):
        self.env = {
            TAKEOVER_ENABLED: "true",
            "B1_CONTROL_HISTORY_NATS_URL": "nats://127.0.0.1:4222",
            "B1_CONTROL_HISTORY_WRITER_DSN": "dbname=local_trial",
            "B1_CONTROL_HISTORY_SCHEMA": "trial",
            "B1_CONTROL_HISTORY_CONSUMERS": '{"control-a":"history-a"}',
            "B1_JETSTREAM_DOMAIN": "jammy-a",
            "B1_TAKEOVER_CONTROL_HISTORY_DOMAIN": "jammy-b",
            "B1_TAKEOVER_CONTROL_HISTORY_STREAM": "control-b",
            "B1_TAKEOVER_CONTROL_HISTORY_CONSUMER": "history-b",
        }

    def test_manual_takeover_fails_when_disabled_before_connecting(self):
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(
            history_ingest, "settlement_connection",
        ) as connection, self.assertRaises(Blocked) as raised:
            history_ingest.archive_pending_history(takeover=True)
        self.assertEqual(raised.exception.code, "takeover_history_disabled")
        connection.assert_not_called()

    def test_takeover_cannot_reuse_the_regular_stream(self):
        self.env["B1_TAKEOVER_CONTROL_HISTORY_STREAM"] = "control-a"
        with mock.patch.dict(os.environ, self.env, clear=True), mock.patch.object(
            history_ingest, "settlement_connection",
        ) as connection, self.assertRaises(Blocked) as raised:
            history_ingest.archive_pending_history(takeover=True)
        self.assertEqual(raised.exception.code, "invalid_takeover_history_consumer")
        connection.assert_not_called()

    def test_each_task_reads_only_its_own_stream(self):
        with mock.patch.dict(os.environ, self.env, clear=True), mock.patch.object(
            history_ingest, "settlement_connection",
        ), mock.patch.object(history_ingest, "_archive_history", new_callable=mock.AsyncMock) as archive:
            history_ingest.archive_pending_history(takeover=True)
            history_ingest.archive_pending_history()
        first, second = archive.await_args_list
        self.assertEqual(first.args[1], "jammy-b")
        self.assertEqual(first.args[2], {"control-b": "history-b"})
        self.assertEqual(first.kwargs["expected_site"], "jammy-b")
        self.assertEqual(second.args[1], "jammy-a")
        self.assertEqual(second.args[2], {"control-a": "history-a"})
        self.assertIsNone(second.kwargs["expected_site"])

    def test_takeover_can_use_the_shared_domain(self):
        del self.env["B1_TAKEOVER_CONTROL_HISTORY_DOMAIN"]
        self.env["B1_JETSTREAM_DOMAIN"] = "jammy-b"
        with mock.patch.dict(os.environ, self.env, clear=True), mock.patch.object(
            history_ingest, "settlement_connection",
        ), mock.patch.object(history_ingest, "_archive_history", new_callable=mock.AsyncMock) as archive:
            history_ingest.archive_pending_history(takeover=True)
        self.assertEqual(archive.await_args.args[1], "jammy-b")

    def test_takeover_rejects_an_invalid_domain_override(self):
        self.env["B1_TAKEOVER_CONTROL_HISTORY_DOMAIN"] = "jammy-b.invalid"
        with mock.patch.dict(os.environ, self.env, clear=True), mock.patch.object(
            history_ingest, "settlement_connection",
        ) as connection, self.assertRaises(Blocked) as raised:
            history_ingest.archive_pending_history(takeover=True)
        self.assertEqual(raised.exception.code, "invalid_takeover_history_domain")
        connection.assert_not_called()


class TakeoverDeliveryTest(unittest.IsolatedAsyncioTestCase):
    async def test_wrong_site_is_not_archived_or_acknowledged(self):
        message = SimpleNamespace(
            metadata=SimpleNamespace(stream="control-b", sequence=SimpleNamespace(stream=42)),
            data=b'{"site_id":"jammy-a"}',
            ack_sync=mock.AsyncMock(),
        )
        with mock.patch.object(history_ingest, "archive_control_event") as archive, mock.patch.object(
            history_ingest, "quarantine_control_event",
        ) as quarantine, self.assertRaises(Blocked) as raised:
            await history_ingest._archive_delivery(None, "trial", "control-b", message, expected_site="jammy-b")
        self.assertEqual(raised.exception.code, "unexpected_takeover_history_site")
        archive.assert_not_called()
        quarantine.assert_not_called()
        message.ack_sync.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
