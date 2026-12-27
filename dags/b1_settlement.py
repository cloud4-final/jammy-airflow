"""Run one scoped settlement against sealed archive inputs and B1 control history."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import logging
import os
from urllib.error import URLError
from urllib.request import Request, urlopen

from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

from jammy_b1_settlement.archive_reader import settlement_archive_reader
from jammy_b1_settlement.history_store import read_archived_history
from jammy_b1_settlement.incident_delivery import actual_input_id, publish_failure
from jammy_b1_settlement.inputs import read_history, sealed_metering
from jammy_b1_settlement.lineage_outbox import enabled_path, enqueue
from jammy_b1_settlement.settlement import Blocked, Retryable, WindowRequest, canonical_json, reconcile
from jammy_b1_settlement.store import save_result


logger = logging.getLogger(__name__)


@contextmanager
def task_failure_policy(context):
    try:
        yield
    except Blocked as error:
        failure = AirflowFailException(str(error))
        failure.code = error.code
        failure.reason = str(error)
        # The Airflow task runner uses this context for its failure callbacks.
        context["exception"] = failure
        raise failure from None
    except Retryable as error:
        context["exception"] = error
        raise


def record_failure(context):
    instance = context["ti"]
    conf = context["dag_run"].conf or {}
    error = context.get("exception")
    record = {
        "run_id": instance.run_id,
        "task_id": instance.task_id,
        "try_number": instance.try_number,
        "instruction_id": conf.get("instruction_id"),
        "asset_id": conf.get("asset_id"),
        "hour": conf.get("hour"),
        "input_id": context.get("b1_input_id") or conf.get("expected_input_id"),
        "error_code": getattr(error, "code", "unexpected_task_failure"),
        "reason": str(error) if isinstance(error, Retryable) else getattr(error, "reason", None),
        "disposition": "replay_pending" if isinstance(error, Retryable) else "blocked",
    }
    logger.error("B1_SETTLEMENT_FINAL_FAILURE %s", canonical_json(record))

    webhook = os.environ.get("B1_SETTLEMENT_ALERT_WEBHOOK")
    if webhook:
        payload = canonical_json({"text": f"B1 settlement failed\n{canonical_json(record)}"}).encode()
        try:
            if not webhook.startswith("https://"):
                raise ValueError("webhook requires HTTPS")
            request = Request(webhook, data=payload, headers={"Content-Type": "application/json"})
            with urlopen(request, timeout=5):
                pass
        except (URLError, ValueError, OSError):
            logger.error("B1 settlement alert delivery failed; see the recorded failure for this run")

    if os.environ.get("B1_SETTLEMENT_INCIDENT_OUTBOX") == "1":
        try:
            publish_failure(record, actual_input_id(context))
        except Exception as error:
            logger.error("B1 incident publication failed (%s); see the recorded failure for this run",
                         type(error).__name__)


retry_policy = {
    "retries": 2,
    "retry_delay": timedelta(seconds=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=2),
    "on_failure_callback": record_failure,
    "show_return_value_in_logs": False,
}


@dag(
    dag_id="b1_settlement",
    schedule=None,
    catchup=False,
    start_date=datetime(2026, 11, 30, tzinfo=timezone.utc),
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["jammy", "b1", "settlement"],
)
def b1_settlement():
    @task(**retry_policy)
    def reconcile_window():
        context = get_current_context()
        with task_failure_policy(context):
            conf = context["dag_run"].conf or {}
            default_source = os.environ.get("B1_SETTLEMENT_HISTORY_SOURCE")
            if default_source is not None:
                conf = {"history_source": default_source, **conf}
            request = WindowRequest.from_conf(conf)
            readings, seals, files = sealed_metering(request, settlement_archive_reader())
            history_reader = read_archived_history if request.history_source == "db-b1" else read_history
            result = reconcile(request, history_reader(request.history_refs), readings, seals, files)
            return {"result": result, "supersedes_input_id": request.supersedes_input_id}

    @task(**retry_policy)
    def write_result(snapshot):
        context = get_current_context()
        result = snapshot["result"]
        context["b1_input_id"] = result["input_id"]
        with task_failure_policy(context):
            inserted = save_result(result, snapshot["supersedes_input_id"], context["run_id"])
        try:
            outbox = enabled_path()
            if outbox is not None:
                enqueue(outbox, result)
        except Exception as error:
            # The settlement already committed. Keep its existing outcome and report the queue failure.
            logger.warning("B1_LINEAGE_ENQUEUE_FAILED input_id=%s error_type=%s", result["input_id"], type(error).__name__)
        summary = {
            "input_id": result["input_id"],
            "decision": result["decision"],
            "reason": result["details"]["reason"],
            "inserted_rows": inserted,
            "meter_count": result["details"]["meter_count"],
        }
        logger.info("B1_SETTLEMENT_RESULT %s", canonical_json(summary))
        return summary

    write_result(reconcile_window())


b1_settlement()
