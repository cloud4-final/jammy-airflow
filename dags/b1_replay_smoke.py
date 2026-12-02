"""Manual Airflow smoke test for one frozen, synthetic B1 window."""

from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException


class ReplayRejected(AirflowFailException):
    def __init__(self, error_code, reason):
        self.error_code = error_code
        super().__init__(reason)


def record_test_failure(context):
    if os.environ.get("B1_ENABLE_FAILURE_TESTS") != "1":
        return
    instance = context["ti"]
    error = context.get("exception")
    is_timeout = isinstance(error, TimeoutError)
    record = {
        "run_id": instance.run_id,
        "task_id": instance.task_id,
        "try_number": instance.try_number,
        "error_code": "simulated_read_timeout" if is_timeout else getattr(error, "error_code", "task_failed"),
        "reason": str(error),
        "disposition": "replay_pending" if is_timeout else "blocked",
    }
    root = Path(os.environ["B1_TEST_ROOT"])
    root.mkdir(parents=True, exist_ok=True)
    run_key = hashlib.sha256(instance.run_id.encode()).hexdigest()
    (root / f"failure-{run_key}.json").write_text(
        json.dumps(record, ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
    )
    print(f"B1_FINAL_FAILURE {json.dumps(record, ensure_ascii=False)}")


def run_frozen_window(context):
    root = Path(os.environ["B1_TEST_ROOT"])
    tools = Path(os.environ["B1_TEST_TOOLS"])
    fixture = Path(os.environ.get("B1_TEST_FIXTURE", str(root / "window")))
    root.mkdir(parents=True, exist_ok=True)
    run_id = context["run_id"]
    fail_stage = (context["dag_run"].conf or {}).get("b1_failure_stage")
    failure_args = []
    if fail_stage is not None:
        if os.environ.get("B1_ENABLE_FAILURE_TESTS") != "1":
            raise AirflowFailException("B1 failure testing is disabled")
        if fail_stage not in ("before-commit", "after-commit", "timeout-once", "timeout-always"):
            raise AirflowFailException("Unknown B1 failure scenario")
        if fail_stage == "timeout-always" or (
            fail_stage == "timeout-once" and context["ti"].try_number == 1
        ):
            raise TimeoutError("simulated_read_timeout: injected temporary input read failure")
        if fail_stage in ("before-commit", "after-commit"):
            failure_args = ["--fail-stage", fail_stage]
    result = subprocess.run(
        [
            sys.executable,
            str(tools / "b1-local-replay.py"),
            str(fixture),
            str(root / "b1-results.sqlite"),
            run_id,
            *failure_args,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        detail = result.stdout.strip() or result.stderr.strip()
        try:
            failure = json.loads(result.stdout)
        except json.JSONDecodeError:
            failure = None
        if not isinstance(failure, dict):
            raise ReplayRejected("replay_process_failed", detail)
        raise ReplayRejected(failure.get("error_code", "replay_blocked"), failure.get("reason", detail))
    snapshot = json.loads(result.stdout)
    run_key = hashlib.sha256(run_id.encode()).hexdigest()
    (root / f"snapshot-{run_key}.json").write_text(
        json.dumps(snapshot, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return snapshot


@dag(
    dag_id="b1_replay_smoke",
    schedule=None,
    catchup=False,
    start_date=datetime(2026, 11, 30, tzinfo=timezone.utc),
    max_active_runs=1,
    max_active_tasks=1,
    tags=["jammy", "b1", "test"],
)
def b1_replay_smoke():
    @task(
        retries=2,
        retry_delay=timedelta(seconds=5),
        retry_exponential_backoff=True,
        on_failure_callback=record_test_failure,
    )
    def replay_frozen_window():
        context = get_current_context()
        try:
            return run_frozen_window(context)
        except Exception as error:
            # Airflow 3.2.2 does not populate the task failure callback's exception key.
            context["exception"] = error
            raise

    @task
    def verify_fixture(snapshot):
        actual = {
            row["key"].rsplit("|", 1)[-1]: row["result"]
            for row in snapshot["rows"]
        }
        expected = {
            "pv-fixture-01": {
                "ack_received": True, "average_kw": "9.000", "max_average_kw": "10.000",
                "within_limit": True, "meter_count": 4,
            },
            "pv-fixture-02": {
                "ack_received": True, "average_kw": "12.000", "max_average_kw": "10.000",
                "within_limit": False, "meter_count": 4,
            },
        }
        if len(snapshot["rows"]) != len(expected) or actual != expected:
            raise ValueError(f"fixture results differ: {actual}")
        print(f"Verified 2 aggregate rows, inserted={snapshot['inserted_rows']}, input={snapshot['input_id']}")
        return {"input_id": snapshot["input_id"], "inserted_rows": snapshot["inserted_rows"]}

    verify_fixture(replay_frozen_window())


b1_replay_smoke()
