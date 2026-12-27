"""Poll approved field-meter settlement inputs and persist only final decisions."""

from datetime import datetime, timedelta, timezone
import logging
import os

from airflow.sdk import dag, get_current_context, task

from jammy_b1_settlement.automatic import PLAN_ENV, load_windows, settle_window
from jammy_b1_settlement.lineage_outbox import enabled_path, enqueue
from jammy_b1_settlement.settlement import Blocked, Retryable

logger = logging.getLogger(__name__)


@dag(
    schedule="*/5 * * * *" if os.environ.get(PLAN_ENV, "").strip() else None,
    start_date=datetime(2026, 12, 23, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=4),
    is_paused_upon_creation=True,
    tags=["jammy", "b1", "settlement"],
)
def b1_automatic_settlement():
    @task(do_xcom_push=False)
    def settle_approved_windows():
        plan = os.environ.get(PLAN_ENV, "").strip()
        if not plan:
            logger.info("B1_AUTOMATIC_SETTLEMENT_DISABLED")
            return

        windows = load_windows(plan)
        run_id = get_current_context()["run_id"]
        blocked = 0
        for window in windows:
            instruction_id, asset_id = window["instruction_id"], window["asset_id"]
            try:
                status, result = settle_window(window, run_id)
            except Retryable as error:
                status, result = error.code, None
            except Blocked as error:
                blocked += 1
                logger.warning("B1_AUTOMATIC_SETTLEMENT_BLOCKED instruction=%s asset=%s code=%s",
                               instruction_id, asset_id, error.code)
                continue
            logger.info("B1_AUTOMATIC_SETTLEMENT instruction=%s asset=%s status=%s",
                        instruction_id, asset_id, status)
            if result is not None and (outbox := enabled_path()) is not None:
                try:
                    enqueue(outbox, result)
                except Exception as error:
                    logger.warning("B1_LINEAGE_ENQUEUE_FAILED input_id=%s error_type=%s",
                                   result["input_id"], type(error).__name__)
        if blocked:
            raise Blocked("automatic_settlement_blocked", f"{blocked} approved windows require review")

    settle_approved_windows()


b1_automatic_settlement()
