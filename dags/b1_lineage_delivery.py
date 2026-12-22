"""Deliver committed B1 settlement lineage from the persistent outbox."""

from datetime import datetime, timezone
import os

from airflow.sdk import dag, task
from airflow.stats import Stats

from jammy_b1_settlement.lineage_outbox import enabled_path, flush, pending, send_to_catalog


@dag(schedule="*/5 * * * *" if os.environ.get("B1_LINEAGE_OUTBOX") else None, catchup=False, max_active_runs=1,
     start_date=datetime(2026, 12, 23, tzinfo=timezone.utc), tags=["b1", "lineage"])
def b1_lineage_delivery():
    @task
    def drain():
        path = enabled_path()
        if path is None:
            return 0
        try:
            return flush(path, send_to_catalog)
        finally:
            count, age = pending(path)
            Stats.gauge("b1_lineage_outbox_pending", count)
            Stats.gauge("b1_lineage_outbox_oldest_seconds", age)

    drain()


b1_lineage_delivery()
