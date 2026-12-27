"""Read committed B1 output and add only missing input identities to the iMac catalog."""
from contextlib import closing
from http.client import HTTPException
import os
from pathlib import Path
import re
import sqlite3
import sys
import time

import psycopg


from catalog_client import Catalog, PIPELINE_SERVICE
from incident_relay import IncidentRelay
from register_b1_settlements import register

DIRECTORY = Path.home() / ".local/share/jammy-lineage"
INPUT = re.compile(r"sha256:[0-9a-f]{64}")
CHANNEL = "b1_settlement_lineage"
RETRY_SECONDS = 600
DAILY_SECONDS = 86400
POLL_SECONDS = 60
FETCH = """
SELECT jsonb_build_object(
    'input_id', input_id, 'instruction_id', instruction_id, 'asset_id', asset_id,
    'valid_from', valid_from, 'valid_until', valid_until, 'supersedes_input_id', supersedes_input_id,
    'first_run_id', first_run_id, 'decision', decision,
    'seals', details->'inputs'->'seal_sha256', 'parquet', details->'inputs'->'parquet_sha256')
FROM settle_test.b1_settlement_results
WHERE input_id = %s
"""


def register_candidate(connection, checkpoint, deliver, identifier):
    if not INPUT.fullmatch(identifier):
        return "ignored"
    if checkpoint.execute("SELECT 1 FROM delivered WHERE input_id=?", (identifier,)).fetchone():
        return "present"
    rows = connection.execute(FETCH, (identifier,)).fetchmany(2)
    if len(rows) != 1:
        raise ValueError("settlement identity wasn't unique")
    deliver(rows[0][0])
    with checkpoint:
        checkpoint.execute("INSERT OR IGNORE INTO delivered VALUES (?)", (identifier,))
    return "registered"


def reconcile(connection, checkpoint, deliver):
    identities = connection.execute(
        "SELECT DISTINCT input_id FROM settle_test.b1_settlement_results ORDER BY input_id"
    )
    # Take the ID snapshot before contacting the catalog. No PostgreSQL transaction
    # stays open across catalog I/O. Missed notifications are retried next reconnect.
    identifiers = [row[0] for row in identities]
    results = [process_candidate(connection, checkpoint, deliver, identifier) for identifier in identifiers]
    return all(results)


def process_candidate(connection, checkpoint, deliver, identifier):
    try:
        register_candidate(connection, checkpoint, deliver, identifier)
        return True
    except psycopg.Error:
        raise
    except Exception as error:
        # One bad row must not stop the others. Retry it at the next reconciliation. The
        # exception body may contain a remote endpoint, so log only the failure type.
        print(f"Catalog registration deferred: {type(error).__name__}", file=sys.stderr, flush=True)
        return False


def serve(dsn, deliver, incident_relay=None):
    with closing(sqlite3.connect(DIRECTORY / "config/registered.sqlite")) as checkpoint:
        with checkpoint:
            checkpoint.execute("CREATE TABLE IF NOT EXISTS delivered(input_id TEXT PRIMARY KEY)")
        with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as connection:
            database, port, role = connection.execute(
                "SELECT current_database(), current_setting('port'), current_user"
            ).fetchone()
            if (database, port, role) != ("jammy_analysis", "5432", "lineage_reader"):
                raise ValueError("the B1 analysis database on port 5432 is required")
            connection.execute("SET default_transaction_read_only = on")
            connection.execute("SET statement_timeout = '10s'")
            connection.execute("LISTEN " + CHANNEL)
            complete = reconcile(connection, checkpoint, deliver)
            next_scan = time.monotonic() + (DAILY_SECONDS if complete else RETRY_SECONDS)
            while True:
                if incident_relay is not None:
                    try:
                        incident_relay.flush(connection, checkpoint)
                    except (HTTPException, OSError, ValueError, psycopg.Error, sqlite3.Error) as error:
                        print(f"B1 incident publication deferred: {type(error).__name__}", file=sys.stderr, flush=True)
                notifications = list(connection.notifies(timeout=POLL_SECONDS, stop_after=1))
                for notice in notifications:
                    if not process_candidate(connection, checkpoint, deliver, notice.payload):
                        next_scan = min(next_scan, time.monotonic() + RETRY_SECONDS)
                # A small health query surfaces disconnects even in idle periods.
                connection.execute("SELECT 1")
                if time.monotonic() >= next_scan:
                    complete = reconcile(connection, checkpoint, deliver)
                    next_scan = time.monotonic() + (DAILY_SECONDS if complete else RETRY_SECONDS)


def main():
    config = DIRECTORY / "config/b1-reader.dsn"
    if config.stat().st_mode & 0o077:
        raise SystemExit("The B1 DSN file must have owner-only permissions.")
    dsn = config.read_text().strip()
    password_path = DIRECTORY / "admin-password"
    if password_path.stat().st_mode & 0o077:
        raise SystemExit("The catalog credential file must have owner-only permissions.")

    def login():
        return Catalog("admin@open-metadata.org", password_path.read_text().strip())

    catalog = login()
    service = catalog.call("GET", "services/storageServices/name/jammy_settlement_lineage")
    pipeline = catalog.call("GET", "pipelines/name/" + PIPELINE_SERVICE + ".b1_settlement")
    def deliver(row):
        if not row.get("seals") or not row.get("parquet"):
            raise ValueError("settlement has no verified archive inputs")
        register(login(), row, service, pipeline)
    os.umask(0o077)
    port = os.getenv("B1_INCIDENT_FORWARD_PORT")
    relay = IncidentRelay(int(port), DIRECTORY / "config/incident-publisher") if port else None
    serve(dsn, deliver, relay)


if __name__ == "__main__":
    main()
