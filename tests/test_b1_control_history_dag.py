import importlib.util
import os
import unittest
from datetime import timedelta
from pathlib import Path
from unittest import mock

DAG_FILE = Path(__file__).resolve().parents[1] / "dags" / "b1_control_history.py"
ENV = "B1_CONTROL_HISTORY_SCHEDULE"


def load_dag(schedule=None):
    env = {k: v for k, v in os.environ.items() if k != ENV}
    if schedule is not None:
        env[ENV] = schedule
    with mock.patch.dict(os.environ, env, clear=True):
        spec = importlib.util.spec_from_file_location("b1_control_history_under_test", DAG_FILE)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module.b1_control_history()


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


if __name__ == "__main__":
    unittest.main()
