"""Exercise the B1 DAG on in-memory source fixtures and an isolated PostgreSQL server."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import mkdtemp
from unittest.mock import patch


PROJECT = Path(__file__).resolve().parents[1]
HOUR = datetime(2026, 11, 30, 1, tzinfo=timezone.utc)
PREFIX = "jammy-a/raw/profile=solar/dt=2026-11-30/hour=01"
SEAL = f"{PREFIX}/_SEALED-ingest-a1.json"
METER = f"{PREFIX}/ingest-a1-1-4.parquet"


def fixture():
    import pyarrow as pa
    import pyarrow.parquet as pq
    from jammy_b1_settlement.settlement import sha256

    schema = pa.schema([
        ("event_id", pa.string()), ("routing_key", pa.string()), ("profile", pa.string()),
        ("schema_version", pa.int32()), ("event_time", pa.timestamp("ms", tz="UTC")),
        ("received_at", pa.timestamp("ms", tz="UTC")), ("ingest_id", pa.string()),
        ("primary_value", pa.float64()), ("payload", pa.binary()),
    ])
    times = [HOUR + timedelta(minutes=15 * i) for i in range(4)]
    rows = [
        {
            "event_id": f"meter-{i}", "routing_key": "trial-solar", "profile": "solar",
            "schema_version": 1, "event_time": instant, "received_at": instant,
            "ingest_id": "ingest-a1", "primary_value": 8.0, "payload": b"",
        }
        for i, instant in enumerate(times)
    ]
    buf = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), buf, compression="zstd")
    content = buf.getvalue().to_pybytes()
    next_hour = (HOUR + timedelta(hours=1)).isoformat()
    seal = {"files": [METER], "rows": 4, "watermark": next_hour, "sealed_at": next_hour}
    manifest = {
        "manifest_version": 1, "source": "jetstream", "schema_version": 1, "rows": 4,
        "sha256": sha256(content), "min_event_time": times[0].isoformat(),
        "max_event_time": times[-1].isoformat(), "stream": "raw-a1",
        "first_seq": 1, "last_seq": 4, "sequence_ranges": [[1, 4]], "partition_name": None,
    }
    events = [
        {"schema_version": 1, "event_id": "instruction-event", "instruction_id": "trial-instruction",
         "event_type": "instruction.received", "data": {
             "status": "accepted", "valid_from": HOUR.isoformat(), "valid_until": next_hour,
         }},
        {"schema_version": 1, "event_id": "command-event", "instruction_id": "trial-instruction",
         "event_type": "command.result", "data": {
             "command_id": "trial-command", "asset_id": "trial-solar", "reduction_kw": "2.000",
             "status": "acked", "sent_at": HOUR.isoformat(), "acked_at": HOUR.isoformat(),
         }},
    ]
    conf = {
        "hour": HOUR.isoformat(), "instruction_id": "trial-instruction", "asset_id": "trial-solar",
        "seal_keys": [SEAL], "history_refs": [
            {"stream": "evt-instruction", "sequences": [1]}, {"stream": "evt-status", "sequences": [2]},
        ],
        "baseline_kw": "11.000", "baseline_reference": "trial baseline", "sample_period_seconds": 900,
    }
    return conf, events, {
        SEAL: json.dumps(seal).encode(),
        METER.removesuffix(".parquet") + ".manifest.json": json.dumps(manifest).encode(),
        METER: content,
    }


def verify(root, pg_bin, dsn):
    import psycopg
    from psycopg import sql

    from b1_settlement import b1_settlement
    import b1_settlement as module
    from jammy_b1_settlement.inputs import sealed_metering
    from jammy_b1_settlement.settlement import Blocked, Retryable, WindowRequest, reconcile
    from jammy_b1_settlement.store import save_result

    conf, events, objects = fixture()
    graph = b1_settlement()
    observations = {}
    alerts = []
    save_counts = []

    def archive_read(key, limit):
        return objects[key]

    def history_source(refs):
        return events

    def create_schema(schema):
        subprocess.run([
            str(pg_bin / "psql"), "-X", dsn, "-v", "ON_ERROR_STOP=1", "-v", f"settlement_schema={schema}",
            "-f", str(PROJECT / "sql/b1_settlement_results.sql"),
        ], check=True, stdout=subprocess.DEVNULL)
        os.environ["B1_SETTLEMENT_SCHEMA"] = schema

    def rows_in(schema):
        with psycopg.connect(dsn) as connection:
            return connection.execute(sql.SQL("SELECT count(*) FROM {}").format(
                sql.Identifier(schema, "b1_settlement_results"),
            )).fetchone()[0]

    def run_case(name, slot, read=archive_read, after_commit=False, expected_state="success",
                 reconcile_attempts=1, write_attempts=1, expected_count=1, expected_alert=None,
                 expected_insertions=(), expected_rows_on_write_failure=()):
        saved_calls = 0
        alerts.clear()
        save_counts.clear()
        rows_on_write_failure = []

        def write(result, prior, run_id):
            nonlocal saved_calls
            saved_calls += 1
            try:
                count = save_result(result, prior, run_id)
                save_counts.append(count)
                if after_commit and saved_calls == 1:
                    raise Retryable("database_unavailable", "Test lost the database reply after commit")
            except Retryable:
                rows_on_write_failure.append(rows_in(os.environ["B1_SETTLEMENT_SCHEMA"]))
                raise
            return count

        def logged_error(message, *args):
            if message.startswith("B1_SETTLEMENT_FINAL_FAILURE "):
                alerts.append(json.loads(args[0]))

        with (
            patch.object(module, "garage_reader", return_value=read),
            patch.object(module, "read_history", side_effect=history_source),
            patch.object(module, "save_result", side_effect=write),
            patch.object(module.logger, "error", side_effect=logged_error),
        ):
            date = HOUR + timedelta(days=1, minutes=slot)
            run = graph.test(logical_date=date, run_after=date, run_conf=conf)
        schema = os.environ["B1_SETTLEMENT_SCHEMA"]
        state = run.state
        read_tries = run.get_task_instance("reconcile_window").try_number
        write_tries = run.get_task_instance("write_result").try_number
        count = rows_in(schema)
        assert (state, read_tries, write_tries, count) == (
            expected_state, reconcile_attempts, write_attempts, expected_count,
        ), (name, state, read_tries, write_tries, count)
        assert save_counts == list(expected_insertions), (name, save_counts)
        assert rows_on_write_failure == list(expected_rows_on_write_failure), (name, rows_on_write_failure)
        if expected_alert:
            assert len(alerts) == 1 and (alerts[0]["error_code"], alerts[0]["disposition"]) == expected_alert, alerts
        else:
            assert not alerts, alerts
        observations[name] = {
            "run_id": run.run_id, "state": state, "reconcile_attempts": read_tries,
            "write_attempts": write_tries, "stored_rows": count, "insertions": save_counts.copy(),
            "rows_on_write_failure": rows_on_write_failure,
            "final_failure": alerts.copy(),
        }

    create_schema("normal")
    run_case("first", 1, expected_insertions=(1,))
    run_case("same_input_replay", 2, expected_insertions=(0,))

    create_schema("read_retry")
    failed_once = False

    def intermittent_read(key, limit):
        nonlocal failed_once
        if not failed_once:
            failed_once = True
            raise Retryable("garage_unavailable", "Test temporary read failure")
        return archive_read(key, limit)

    run_case("read_timeout_once", 3, read=intermittent_read, reconcile_attempts=2, expected_insertions=(1,))

    create_schema("db_retry")
    run_case("database_reply_lost_after_commit", 4, after_commit=True, write_attempts=2,
             expected_insertions=(1, 0), expected_rows_on_write_failure=(1,))

    create_schema("before_commit")
    with psycopg.connect(dsn) as connection:
        connection.execute("""
            CREATE SEQUENCE before_commit.attempt;
            CREATE FUNCTION before_commit.fail_first_insert() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF nextval('before_commit.attempt') = 1 THEN
                    RAISE EXCEPTION 'test transaction failure' USING ERRCODE = '40001';
                END IF;
                RETURN NEW;
            END
            $$;
            CREATE TRIGGER test_before_commit BEFORE INSERT ON before_commit.b1_settlement_results
                FOR EACH ROW EXECUTE FUNCTION before_commit.fail_first_insert();
            """)
    run_case("database_transaction_failed_before_commit", 7, write_attempts=2,
             expected_insertions=(1,), expected_rows_on_write_failure=(0,))

    create_schema("bad_input")

    def failed_read(key, limit):
        raise Retryable("garage_unavailable", "Test permanent timeout")

    run_case("timeout_exhausted", 5, read=failed_read, expected_state="failed",
             reconcile_attempts=3, write_attempts=0, expected_count=0,
             expected_alert=("garage_unavailable", "replay_pending"))
    run_case("bad_sha256", 6, read=lambda key, limit: b"corrupt" if key == METER else archive_read(key, limit),
             expected_state="failed", write_attempts=0, expected_count=0,
             expected_alert=("sha256_mismatch", "blocked"))

    request = WindowRequest.from_conf(conf)
    readings, seals, files = sealed_metering(request, archive_read)
    result = reconcile(request, events, readings, seals, files)
    assert result["decision"] == "compliant" and result["details"]["meter_count"] == 4
    without_baseline = {**conf, "baseline_kw": None, "baseline_reference": None}
    pending = reconcile(WindowRequest.from_conf(without_baseline), events, readings, seals, files)
    assert (pending["decision"], pending["details"]["reason"]) == ("pending", "baseline_reference_missing")
    correction_request = WindowRequest.from_conf({**conf, "baseline_kw": "9"})
    correction = reconcile(correction_request, events, readings, seals, files)
    assert correction["decision"] == "non_compliant"

    create_schema("concurrent")
    with ThreadPoolExecutor(2) as executor:
        inserted = sorted(executor.map(lambda i: save_result(result, None, f"concurrent-{i}"), range(2)))
    assert inserted == [0, 1] and rows_in("concurrent") == 1
    for rejected, expected_code in (
        (correction, "correction_required"), ({**result, "command_id": "changed"}, "stored_result_conflict"),
    ):
        try:
            save_result(rejected, None, "rejected")
        except Blocked as failure:
            assert failure.code == expected_code
        else:
            raise AssertionError(f"Expected {expected_code}")
    assert save_result(correction, result["input_id"], "correction") == 1
    assert save_result(result, None, "old-version-replay") == 0 and rows_in("concurrent") == 2
    create_schema("secret_environment")
    with patch.dict(os.environ, {
        "PGHOST": str(root), "PGPORT": "55432", "PGDATABASE": "postgres", "PGUSER": "postgres",
    }):
        os.environ.pop("B1_SETTLEMENT_DSN", None)
        assert save_result(pending, None, "pg-secret-environment") == 1
        assert save_result(pending, None, "pg-secret-environment-replay") == 0
    assert rows_in("secret_environment") == 1
    with sqlite3.connect(root / "airflow/airflow.db") as metadata:
        assert metadata.execute("SELECT count(*) FROM import_error").fetchone()[0] == 0
    with psycopg.connect(dsn) as connection:
        version = connection.execute("SHOW server_version").fetchone()[0]
    observations["postgresql"] = {
        "concurrent_inserts": inserted, "conflict_rejected": True,
        "explicit_correction": True, "stored_versions": 2, "pending_without_baseline": True,
        "server_version": version, "pg_secret_environment": {"insertions": [1, 0], "decision": "pending"},
    }
    report = root / "settlement-summary.json"
    report.write_text(json.dumps(observations, indent=2) + "\n")
    print(f"Evidence: {report}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres-bin", type=Path, required=True, help="directory containing initdb, pg_ctl and psql")
    args = parser.parse_args()
    pg_bin = args.postgres_bin.resolve()
    root = Path(mkdtemp(prefix="b1-settlement.", dir="/tmp")).resolve()
    airflow = root / "airflow"
    dsn = f"host={root} port=55432 dbname=postgres user=postgres"
    os.environ.update({
        "AIRFLOW_HOME": str(airflow), "AIRFLOW_CONFIG": str(airflow / "airflow.cfg"),
        "AIRFLOW__CORE__DAGS_FOLDER": str(PROJECT / "dags"), "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{airflow / 'airflow.db'}",
        "AIRFLOW__LOGGING__REMOTE_LOGGING": "False", "B1_SETTLEMENT_DSN": dsn,
        "PYTHONPATH": os.pathsep.join(filter(None, (str(PROJECT), os.environ.get("PYTHONPATH")))),
    })
    os.environ.pop("B1_SETTLEMENT_ALERT_WEBHOOK", None)
    sys.path.insert(0, str(PROJECT))
    sys.path.insert(0, str(PROJECT / "dags"))
    print(f"Evidence directory: {root}", flush=True)
    subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True, stdout=subprocess.DEVNULL)
    pgdata = root / "postgres"
    subprocess.run([str(pg_bin / "initdb"), "-D", str(pgdata), "--auth=trust", "--encoding=UTF8",
                    "--no-locale", "-U", "postgres"],
                   check=True, stdout=subprocess.DEVNULL)
    ctl = [str(pg_bin / "pg_ctl"), "-D", str(pgdata)]
    subprocess.run([*ctl, "-l", str(root / "postgres.log"), "-o", f"-k {root} -p 55432 -c listen_addresses=''",
                    "-w", "start"], check=True, stdout=subprocess.DEVNULL)
    try:
        verify(root, pg_bin, dsn)
    finally:
        subprocess.run([*ctl, "-m", "fast", "-w", "stop"], check=True, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    main()
