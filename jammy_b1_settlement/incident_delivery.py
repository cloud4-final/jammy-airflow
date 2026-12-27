"""Record a final Airflow failure for the existing read-only B1 relay."""

import re

from jammy_b1_settlement.inputs import required_env
from jammy_b1_settlement.store import settlement_connection


INPUT_ID = re.compile(r"sha256:[0-9a-f]{64}")


def actual_input_id(context):
    if context["ti"].task_id != "write_result":
        return None
    known = context.get("b1_input_id")
    if known is None:
        try:
            snapshot = context["ti"].xcom_pull(task_ids="reconcile_window")
            known = snapshot["result"]["input_id"]
        except Exception:
            # A failed XCom read must still leave a receipt without a settlement reference.
            return None
    return known if isinstance(known, str) and INPUT_ID.fullmatch(known) else None


def publish_failure(record, settlement_id):
    from psycopg import sql

    table = sql.Identifier(required_env("B1_SETTLEMENT_SCHEMA"), "b1_settlement_incident_outbox")
    with settlement_connection() as connection, connection.transaction():
        connection.execute("SET LOCAL statement_timeout = '3s'")
        connection.execute(sql.SQL("""
            INSERT INTO {} (run_id, task_id, try_number, error_code, settlement_id)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
        """).format(table), (record["run_id"], record["task_id"], record["try_number"],
                            record["error_code"], settlement_id))
