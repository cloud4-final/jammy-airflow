"""Preserve B1 instruction and command-result events before settlement reads them."""

from datetime import datetime, timedelta, timezone
import logging
import os

from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

from jammy_b1_settlement.history_ingest import archive_pending_history
from jammy_b1_settlement.settlement import Blocked, Retryable, canonical_json


logger = logging.getLogger(__name__)

# Empty or unset keeps the DAG manual-only. Set a cron expression such as "*/2 * * * *"
# on the scheduler and DAG processor to run it automatically.
SCHEDULE_ENV = "B1_CONTROL_HISTORY_SCHEDULE"


def history_schedule():
    value = os.getenv(SCHEDULE_ENV, "").strip()
    return value or None


@dag(
    dag_id="b1_control_history",
    schedule=history_schedule(),
    start_date=datetime(2026, 11, 30, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(seconds=90),
    is_paused_upon_creation=True,
    tags=["jammy", "b1", "control-history"],
)
def b1_control_history():
    @task(
        retries=2,
        retry_delay=timedelta(seconds=15),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=5),
        do_xcom_push=False,
    )
    def archive_control_events():
        try:
            counts = archive_pending_history()
        except Blocked as error:
            logger.error("B1_CONTROL_HISTORY_BLOCKED code=%s reason=%s", error.code, error)
            raise AirflowFailException(f"{error.code}: {error}") from None
        except Retryable as error:
            logger.warning("B1_CONTROL_HISTORY_RETRY code=%s reason=%s", error.code, error)
            raise
        logger.info("B1_CONTROL_HISTORY_RESULT %s", canonical_json(counts))

    archive_control_events()


b1_control_history()
