"""Connect to PostgreSQL and save immutable settlement versions."""

from contextlib import contextmanager
import os

from jammy_b1_settlement.inputs import required_env
from jammy_b1_settlement.settlement import Blocked, Retryable, canonical_json, utc


def persist(connection, schema, result, supersedes_input_id, run_id):
    from psycopg import sql
    from psycopg.types.json import Jsonb

    table = sql.Identifier(schema, "b1_settlement_results")
    key = tuple(result[column] for column in ("instruction_id", "asset_id", "valid_from", "valid_until"))
    with connection.transaction(), connection.cursor() as cursor:
        cursor.execute("SET LOCAL statement_timeout = '30s'")
        cursor.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (canonical_json([schema, *key]),),
        )
        cursor.execute(sql.SQL("""
            SELECT input_id, supersedes_input_id, command_id, effective_from, sealed_hour, sealed_until,
                   decision, details
            FROM {}
            WHERE instruction_id = %s AND asset_id = %s AND valid_from = %s AND valid_until = %s
            """).format(table), key)
        versions = {row[0]: row[1:] for row in cursor.fetchall()}
        prior = versions.get(result["input_id"])
        if prior is not None:
            parent, command, effective_from, hour, sealed_until, decision, details = prior
            if (
                (supersedes_input_id is not None and supersedes_input_id != parent)
                or command != result["command_id"]
                or (utc(effective_from) if effective_from is not None else None) != result["effective_from"]
                or utc(hour) != result["sealed_hour"]
                or (utc(sealed_until) if sealed_until is not None else None) != result.get("sealed_until")
                or decision != result["decision"]
                or details != result["details"]
            ):
                raise Blocked("stored_result_conflict", "The stored version differs from this result")
            return 0

        current = set(versions) - {row[0] for row in versions.values()}
        if (
            (current and current != {supersedes_input_id})
            or (not current and (versions or supersedes_input_id is not None))
        ):
            raise Blocked("correction_required", "Select the current input version explicitly before saving a correction")
        cursor.execute(sql.SQL("""
            INSERT INTO {} (
                instruction_id, asset_id, valid_from, valid_until, input_id, supersedes_input_id,
                command_id, effective_from, sealed_hour, sealed_until, decision, details, first_run_id
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """).format(table), (
                *key, result["input_id"], supersedes_input_id, result["command_id"],
                result["effective_from"], result["sealed_hour"], result.get("sealed_until"),
                result["decision"], Jsonb(result["details"]), run_id,
            ))
        return 1


@contextmanager
def settlement_connection(*, dsn=None):
    import psycopg
    from psycopg import IsolationLevel

    dsn = dsn or os.environ.get("B1_SETTLEMENT_DSN")
    if not dsn:
        for name in ("PGHOST", "PGDATABASE", "PGUSER"):
            required_env(name)
    try:
        with psycopg.connect(dsn or "", connect_timeout=10) as connection:
            connection.isolation_level = IsolationLevel.READ_COMMITTED
            yield connection
    except psycopg.Error as error:
        state = error.sqlstate or ""
        invalid_connection = any(
            fragment in str(error).lower()
            for fragment in ("authentication", "certificate", "pg_hba", "invalid connection", "does not exist")
        )
        if (
            state.startswith(("08", "40"))
            or state in {"53300", "55P03", "57014", "57P01", "57P02", "57P03"}
            or (not state and isinstance(error, psycopg.OperationalError) and not invalid_connection)
        ):
            raise Retryable("database_unavailable", "Temporary PostgreSQL connection or transaction failure") from None
        raise Blocked("database_rejected", f"PostgreSQL rejected the operation (SQLSTATE {state or 'unknown'})") from None


def save_result(result, supersedes_input_id, run_id):
    schema = required_env("B1_SETTLEMENT_SCHEMA")
    with settlement_connection() as connection:
        return persist(connection, schema, result, supersedes_input_id, run_id)
