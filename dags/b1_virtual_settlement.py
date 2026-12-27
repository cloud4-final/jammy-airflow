"""Run virtual settlement readiness checks against the completed instruction inbox."""

from datetime import datetime, timedelta, timezone
import logging
import os

from airflow.sdk import dag, task

from jammy_b1_settlement.inputs import required_env
from jammy_b1_settlement.settlement import Blocked
from jammy_b1_settlement.virtual_closeout import reconcile_completed
from jammy_b1_settlement.virtual_metering import Archive


logger = logging.getLogger(__name__)
RECEIPTS = "B1_VIRTUAL_RECEIPT_BUCKET"
REPORTS = "B1_VIRTUAL_RESULT_BUCKET"


@dag(
    schedule="*/5 * * * *" if os.getenv(RECEIPTS) and os.getenv(REPORTS) else None,
    start_date=datetime(2026, 12, 23, tzinfo=timezone.utc),
    is_paused_upon_creation=True,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=4),
    tags=["jammy", "b1", "settlement", "virtual"],
)
def b1_virtual_settlement():
    @task(do_xcom_push=False)
    def settle_completed_instructions():
        meter_bucket = required_env("B1_GARAGE_BUCKET")
        receipt_bucket = required_env(RECEIPTS)
        report_bucket = required_env(REPORTS)
        if len({meter_bucket, receipt_bucket, report_bucket}) != 3:
            raise Blocked("virtual_bucket_scope", "Use distinct buckets for virtual receipts, reports and metering")

        def observe(key, status):
            log = logger.warning if status.startswith("blocked_") else logger.info
            log("B1_VIRTUAL_SETTLEMENT key=%s status=%s", key, status)

        reconcile_completed(Archive(receipt_bucket), Archive(meter_bucket), Archive(report_bucket), observe)

    settle_completed_instructions()


b1_virtual_settlement()
