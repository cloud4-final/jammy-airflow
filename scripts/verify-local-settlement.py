"""Exercise the B1 DAG on in-memory source fixtures and an isolated PostgreSQL server."""

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import mkdtemp
from time import monotonic, sleep
from unittest.mock import patch
from uuid import NAMESPACE_URL, uuid5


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


def canonical_history_events(events):
    return [
        {**event, "event_id": str(uuid5(NAMESPACE_URL, event["event_id"])), "site_id": "jammy-a",
         "occurred_at": HOUR.isoformat()}
        for event in events
    ]


def verify_writer_access(pg_bin, dsn, result, correction, pending):
    import psycopg
    from psycopg.conninfo import make_conninfo
    from psycopg.errors import InsufficientPrivilege

    from jammy_b1_settlement.store import save_result

    database = "b1_role_rehearsal"
    writer = "b1_test_writer"
    owner = "b1_test_owner"
    admin_dsn = make_conninfo(dsn, dbname=database)
    writer_dsn = make_conninfo(admin_dsn, user=writer)
    psql = str(pg_bin / "psql")
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute("CREATE ROLE b1_test_writer LOGIN")
        admin.execute("CREATE DATABASE b1_role_rehearsal")
        admin.execute("GRANT CREATE ON DATABASE b1_role_rehearsal TO b1_test_writer")
    subprocess.run([
        psql, "-X", writer_dsn, "-v", "ON_ERROR_STOP=1", "-v", "settlement_schema=settle_test",
        "-f", str(PROJECT / "sql/b1_settlement_results.sql"),
    ], check=True, stdout=subprocess.DEVNULL)
    with psycopg.connect(admin_dsn) as admin:
        admin.execute("""
            CREATE SCHEMA unrelated;
            CREATE TABLE unrelated.untouched (marker text);
            INSERT INTO unrelated.untouched VALUES ('keep');
            GRANT CREATE ON SCHEMA unrelated TO PUBLIC;
        """)
    migration = [
        psql, "-X", admin_dsn, "-v", f"settlement_database={database}", "-v", "settlement_schema=settle_test",
        "-v", f"settlement_owner={owner}", "-v", f"settlement_writer={writer}",
        "-f", str(PROJECT / "sql/b1_settlement_writer_access.sql"),
    ]
    wrong_database = subprocess.run(
        [*migration, "-v", "settlement_database=postgres"], capture_output=True, text=True,
    )
    assert wrong_database.returncode != 0 and "specified settlement database" in wrong_database.stderr
    database_create = subprocess.run(migration, capture_output=True, text=True)
    assert database_create.returncode != 0 and "still has database CREATE" in database_create.stderr
    with psycopg.connect(admin_dsn) as admin:
        admin.execute("REVOKE CREATE ON DATABASE b1_role_rehearsal FROM b1_test_writer")
        database_state = admin.execute(
            "SELECT datdba::regrole::text, datacl::text FROM pg_database WHERE datname = current_database()"
        ).fetchone()
    inherited = subprocess.run(migration, capture_output=True, text=True)
    assert inherited.returncode != 0 and "CREATE on schema unrelated" in inherited.stderr
    with psycopg.connect(admin_dsn) as admin:
        assert admin.execute(
            "SELECT nspowner::regrole::text FROM pg_namespace WHERE nspname = 'settle_test'"
        ).fetchone()[0] == writer
        assert admin.execute(
            "SELECT relowner::regrole::text FROM pg_class WHERE oid = 'settle_test.b1_settlement_results'::regclass"
        ).fetchone()[0] == writer
        assert not admin.execute("SELECT EXISTS (SELECT FROM pg_roles WHERE rolname = %s)", (owner,)).fetchone()[0]
        admin.execute("REVOKE CREATE ON SCHEMA unrelated FROM PUBLIC")
    subprocess.run(migration, check=True, stdout=subprocess.DEVNULL)

    with patch.dict(os.environ, {"B1_SETTLEMENT_DSN": writer_dsn, "B1_SETTLEMENT_SCHEMA": "settle_test"}):
        inserted = [
            save_result(result, None, "writer-first"),
            save_result(result, None, "writer-replay"),
            save_result(correction, result["input_id"], "writer-correction"),
        ]
    assert inserted == [1, 0, 1]
    table = "settle_test.b1_settlement_results"
    forbidden = {
        "create_schema": "CREATE SCHEMA forbidden",
        "create_table": "CREATE TABLE settle_test.forbidden (id integer)",
        "alter": f"ALTER TABLE {table} ADD COLUMN forbidden text",
        "drop": f"DROP TABLE {table}",
        "update": f"UPDATE {table} SET first_run_id = 'forbidden' WHERE false",
        "delete": f"DELETE FROM {table} WHERE false",
        "truncate": f"TRUNCATE {table}",
    }
    with psycopg.connect(writer_dsn, autocommit=True) as login:
        assert login.execute("SELECT current_user").fetchone()[0] == writer
        assert login.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 2
        for action, statement in forbidden.items():
            try:
                login.execute(statement)
            except InsufficientPrivilege:
                continue
            raise AssertionError(f"Writer unexpectedly allowed to {action}")
    with psycopg.connect(admin_dsn) as admin:
        admin.execute("GRANT pg_write_all_data TO b1_test_writer WITH INHERIT FALSE")
        assert not admin.execute("SELECT has_table_privilege(%s, %s, 'UPDATE')", (writer, table)).fetchone()[0]
    set_role = subprocess.run(migration, capture_output=True, text=True)
    assert set_role.returncode != 0 and "pg_write_all_data retains elevated result privileges" in set_role.stderr
    with psycopg.connect(admin_dsn) as admin:
        admin.execute("REVOKE pg_write_all_data FROM b1_test_writer")
    subprocess.run(migration, check=True, stdout=subprocess.DEVNULL)
    with psycopg.connect(admin_dsn) as admin:
        owners = admin.execute("""
            SELECT n.nspowner::regrole::text, c.relowner::regrole::text
            FROM pg_namespace n
            JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = 'b1_settlement_results'
            WHERE n.nspname = 'settle_test'
        """).fetchone()
        assert owners == (owner, owner)
        assert admin.execute(
            "SELECT datdba::regrole::text, datacl::text FROM pg_database WHERE datname = current_database()"
        ).fetchone() == database_state
        assert admin.execute("SELECT rolcanlogin FROM pg_roles WHERE rolname = %s", (owner,)).fetchone() == (False,)
        assert admin.execute("SELECT marker FROM unrelated.untouched").fetchall() == [("keep",)]
        assert admin.execute(
            "SELECT relowner::regrole::text FROM pg_class WHERE oid = 'unrelated.untouched'::regclass"
        ).fetchone()[0] == "postgres"
        assert admin.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 2

    transfer = [*migration, "-v", "settlement_transfer_database_owner=on"]
    unexpected_owner = subprocess.run(transfer, capture_output=True, text=True)
    assert unexpected_owner.returncode != 0 and "Database owner is neither" in unexpected_owner.stderr
    with psycopg.connect(admin_dsn) as admin:
        admin.execute("ALTER DATABASE b1_role_rehearsal OWNER TO b1_test_writer")
        admin.execute("ALTER SCHEMA settle_test OWNER TO b1_test_writer")
        admin.execute("ALTER TABLE settle_test.b1_settlement_results OWNER TO b1_test_writer")
        admin.execute("GRANT CREATE ON SCHEMA unrelated TO PUBLIC")
    default_scope = subprocess.run(migration, capture_output=True, text=True)
    assert default_scope.returncode != 0 and "Writer owns the database" in default_scope.stderr
    unsafe_transfer = subprocess.run(transfer, capture_output=True, text=True)
    assert unsafe_transfer.returncode != 0 and "CREATE on schema unrelated" in unsafe_transfer.stderr
    with psycopg.connect(admin_dsn) as admin:
        assert admin.execute(
            "SELECT datdba::regrole::text FROM pg_database WHERE datname = current_database()"
        ).fetchone() == (writer,)
        admin.execute("REVOKE CREATE ON SCHEMA unrelated FROM PUBLIC")
    subprocess.run(transfer, check=True, stdout=subprocess.DEVNULL)
    subprocess.run(transfer, check=True, stdout=subprocess.DEVNULL)
    with psycopg.connect(writer_dsn) as login:
        assert login.execute("""
            SELECT datdba::regrole::text, has_database_privilege(oid, 'CREATE'),
                   has_schema_privilege('public', 'CREATE')
            FROM pg_database WHERE datname = current_database()
        """).fetchone() == (owner, False, False)
        assert login.execute(f"SELECT count(*) FROM {table}").fetchone() == (2,)
    with patch.dict(os.environ, {"B1_SETTLEMENT_DSN": writer_dsn, "B1_SETTLEMENT_SCHEMA": "settle_test"}):
        after_transfer = [
            save_result(pending, correction["input_id"], "writer-insert-after-owner-transfer"),
            save_result(pending, correction["input_id"], "writer-replay-after-owner-transfer"),
        ]
    assert after_transfer == [1, 0]
    return {
        "owner": owner, "owner_can_login": False, "writer": writer, "insertions": inserted,
        "stored_versions": 2, "denied": list(forbidden), "reapply_preserved_rows": True,
        "unrelated_table_unchanged": True, "wrong_database_rejected": True, "inherited_create_rolled_back": True,
        "database_owner_and_acl_unchanged": True, "database_create_rejected": True, "set_role_rejected": True,
        "database_owner_transfer": {
            "opt_in_required": True, "unexpected_owner_rejected": True, "inherited_create_rolled_back": True,
            "owner_changed": True, "writer_database_and_public_create_removed": True, "insertions": after_transfer,
        },
    }


def verify_history_access(pg_bin, dsn):
    import psycopg
    from psycopg.conninfo import make_conninfo
    from psycopg.errors import InsufficientPrivilege

    with psycopg.connect(dsn) as admin:
        admin.execute("""
            CREATE ROLE control_ingest_trial_writer LOGIN;
            CREATE ROLE control_ingest_trial_reader LOGIN;
            CREATE ROLE control_ingest_trial_inherited NOLOGIN;
            CREATE SCHEMA prior_settlement;
            CREATE TABLE prior_settlement.b1_settlement_results (id integer PRIMARY KEY);
            GRANT USAGE ON SCHEMA prior_settlement TO control_ingest_trial_reader;
            GRANT SELECT, INSERT ON prior_settlement.b1_settlement_results TO control_ingest_trial_reader;
        """)
    command = [
        str(pg_bin / "psql"), "-X", dsn, "-v", "ON_ERROR_STOP=1", "-v", "history_schema=control_ingest_trial",
        "-v", "history_writer=control_ingest_trial_writer", "-v", "history_reader=control_ingest_trial_reader",
        "-f", str(PROJECT / "sql/b1_control_history_access.sql"),
    ]

    def migrate(database):
        return subprocess.run([*command, "-v", f"history_database={database}"], capture_output=True, text=True)

    wrong_target = migrate("incorrect_database")
    assert wrong_target.returncode != 0 and "designated B1 history database" in wrong_target.stderr
    for _ in range(2):
        result = migrate("postgres")
        assert result.returncode == 0, result.stderr

    reader = make_conninfo(dsn, user="control_ingest_trial_reader")
    writer = make_conninfo(dsn, user="control_ingest_trial_writer")
    with psycopg.connect(reader) as connection:
        for table in ("b1_control_events", "b1_control_event_refs"):
            connection.execute(f"SELECT count(*) FROM control_ingest_trial.{table}")
        connection.execute("INSERT INTO prior_settlement.b1_settlement_results VALUES (1)")
    for role, query in (
        (reader, "SELECT count(*) FROM control_ingest_trial.b1_control_event_quarantine"),
        (reader, "INSERT INTO control_ingest_trial.b1_control_events DEFAULT VALUES"),
        (writer, "DELETE FROM control_ingest_trial.b1_control_events"),
        (writer, "UPDATE control_ingest_trial.b1_control_event_quarantine SET payload = payload"),
    ):
        try:
            with psycopg.connect(role) as connection:
                connection.execute(query)
        except InsufficientPrivilege:
            pass
        else:
            raise AssertionError(f"Unexpected privilege for {query}")

    with psycopg.connect(dsn) as admin:
        admin.execute("""
            GRANT SELECT ON control_ingest_trial.b1_control_event_quarantine TO control_ingest_trial_inherited;
            GRANT control_ingest_trial_inherited TO control_ingest_trial_reader;
        """)
    try:
        inherited = migrate("postgres")
        assert inherited.returncode != 0 and "Reader has unexpected access" in inherited.stderr
    finally:
        with psycopg.connect(dsn) as admin:
            admin.execute("REVOKE control_ingest_trial_inherited FROM control_ingest_trial_reader")
    with psycopg.connect(reader) as connection:
        assert connection.execute("SELECT id FROM prior_settlement.b1_settlement_results").fetchall() == [(1,)]
    return make_conninfo(writer, options="-c lock_timeout=150ms")


def verify_control_ingest(root, pg_bin, dsn, nats_server, events):
    """Exercise the real pull and ACK protocol without a team server or account."""
    import nats
    from nats.aio.msg import Msg
    from nats.errors import TimeoutError as NatsTimeout
    from nats.js.api import AckPolicy, ConsumerConfig
    import psycopg

    from b1_control_history import b1_control_history
    from jammy_b1_settlement import history_ingest
    from jammy_b1_settlement.history_ingest import archive_pending_history
    from jammy_b1_settlement.settlement import Retryable, canonical_json, sha256

    schema = "control_ingest_trial"
    outage_hold_seconds = 3
    with psycopg.connect(dsn) as admin:
        admin.execute("CREATE SCHEMA control_ingest_trial")
    subprocess.run([
        str(pg_bin / "psql"), "-X", dsn, "-v", "ON_ERROR_STOP=1", "-v", f"history_schema={schema}",
        "-f", str(PROJECT / "sql/b1_control_history.sql"),
        "-f", str(PROJECT / "sql/b1_control_history_quarantine.sql"),
    ], check=True, stdout=subprocess.DEVNULL)
    writer = verify_history_access(pg_bin, dsn)
    consumers = {"evt-instruction": "trial-instructions", "evt-status": "trial-status"}
    permissions = [
        subject for stream, consumer in consumers.items() for subject in (
            f"$JS.API.CONSUMER.INFO.{stream}.{consumer}", f"$JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer}",
            f"$JS.ACK.{stream}.{consumer}.>",
        )
    ]
    config = root / "nats-trial.conf"
    config.write_text(f"""authorization {{
      users: [
        {{user: trial-admin, password: local-admin}},
        {{user: trial-writer, password: local-writer, permissions: {{
          publish: {{allow: {json.dumps(permissions)}}}, subscribe: {{allow: [\"_INBOX.>\"]}}
        }}}}
      ]
    }}
    """)

    async def broker(action, *args):
        client = await nats.connect(f"nats://trial-admin:local-admin@127.0.0.1:{port}", allow_reconnect=False)
        try:
            return await action(client.jetstream(), *args)
        finally:
            await client.close()

    async def seed(js):
        for stream, consumer in consumers.items():
            await js.add_stream(name=stream, subjects=[f"trial.{stream}"])
            await js.add_consumer(stream, ConsumerConfig(
                durable_name=consumer, ack_policy=AckPolicy.EXPLICIT, ack_wait=1,
            ))
        await publish(js, "evt-instruction", events[0])
        await publish(js, "evt-instruction", events[0])
        await publish(js, "evt-status", events[1])

    async def publish(js, stream, event):
        payload = event if isinstance(event, bytes) else canonical_json(event).encode()
        return (await js.publish(f"trial.{stream}", payload)).seq

    async def pending(js, stream):
        info = await js.consumer_info(stream, consumers[stream])
        return info.num_ack_pending, info.num_pending, info.ack_floor.stream_seq

    def rows():
        with psycopg.connect(dsn) as db:
            return db.execute("""
                SELECT (SELECT count(*) FROM control_ingest_trial.b1_control_events),
                       (SELECT count(*) FROM control_ingest_trial.b1_control_event_refs),
                       (SELECT count(*) FROM control_ingest_trial.b1_control_event_quarantine)
            """).fetchone()

    def assert_failure(error_type, code):
        try:
            archive_pending_history()
        except error_type as failure:
            assert failure.code == code, (failure.code, code)
        else:
            raise AssertionError(f"Expected {code}")

    log = root / "nats-trial.log"
    with log.open("wb") as output, subprocess.Popen([
        str(nats_server), "-c", str(config), "-a", "127.0.0.1", "-p", "-1", "-js", "-sd", str(root / "nats"),
    ], stdout=output, stderr=output) as server:
        try:
            deadline = monotonic() + 8
            while monotonic() < deadline and server.poll() is None:
                current = log.read_text()
                address = next((line for line in current.splitlines() if "Listening for client connections on 127.0.0.1:" in line), None)
                if address and "Server is ready" in current:
                    port = int(address.rsplit(":", 1)[1])
                    break
                sleep(0.05)
            else:
                raise RuntimeError(f"Local NATS server did not start. See {log}")

            with patch.dict(os.environ, {
                "B1_CONTROL_HISTORY_NATS_URL": f"nats://trial-writer:local-writer@127.0.0.1:{port}",
                "B1_CONTROL_HISTORY_WRITER_DSN": writer,
                "B1_CONTROL_HISTORY_SCHEMA": schema,
                "B1_CONTROL_HISTORY_CONSUMERS": json.dumps(consumers),
                "B1_JETSTREAM_DOMAIN": "",
            }):
                asyncio.run(broker(seed))
                run_date = HOUR + timedelta(days=1)
                run = b1_control_history().test(logical_date=run_date, run_after=run_date)
                assert run.state == "success"
                assert rows() == (2, 3, 0)
                assert asyncio.run(broker(pending, "evt-instruction")) == (0, 0, 2)
                assert asyncio.run(broker(pending, "evt-status")) == (0, 0, 1)

                later = {**events[0], "event_id": str(uuid5(NAMESPACE_URL, "trial-lock-timeout"))}
                seq = asyncio.run(broker(publish, "evt-instruction", later))
                with psycopg.connect(dsn) as lock:
                    lock.execute("LOCK TABLE control_ingest_trial.b1_control_event_refs IN ACCESS EXCLUSIVE MODE")
                    assert_failure(Retryable, "database_unavailable")
                    assert asyncio.run(broker(pending, "evt-instruction")) == (1, 0, seq - 1)
                assert rows() == (2, 3, 0)
                assert archive_pending_history()["evt-instruction"]["inserted_events"] == 1
                assert asyncio.run(broker(pending, "evt-instruction")) == (0, 0, seq)

                committed = {**events[0], "event_id": str(uuid5(NAMESPACE_URL, "trial-ack-timeout"))}
                seq = asyncio.run(broker(publish, "evt-instruction", committed))

                async def unconfirmed_ack(message, timeout):
                    assert message.metadata.sequence.stream == seq and rows() == (4, 5, 0)
                    raise NatsTimeout()

                with patch.object(Msg, "ack_sync", unconfirmed_ack):
                    assert_failure(Retryable, "history_jetstream_unavailable")
                assert asyncio.run(broker(pending, "evt-instruction")) == (1, 0, seq - 1)
                retry = archive_pending_history()["evt-instruction"]
                assert (retry["inserted_events"], retry["duplicate_events"], retry["redelivered_messages"]) == (0, 1, 1)
                assert rows() == (4, 5, 0)
                assert asyncio.run(broker(pending, "evt-instruction")) == (0, 0, seq)

                bad_payload = b"{invalid-json"
                seq = asyncio.run(broker(publish, "evt-instruction", bad_payload))
                with psycopg.connect(dsn) as lock:
                    lock.execute("LOCK TABLE control_ingest_trial.b1_control_event_quarantine IN ACCESS EXCLUSIVE MODE")
                    assert_failure(Retryable, "database_unavailable")
                    assert asyncio.run(broker(pending, "evt-instruction")) == (1, 0, seq - 1)
                assert rows() == (4, 5, 0)

                async def unconfirmed_quarantine_ack(message, timeout):
                    assert message.metadata.sequence.stream == seq and rows() == (4, 5, 1)
                    raise NatsTimeout()

                with patch.object(Msg, "ack_sync", unconfirmed_quarantine_ack):
                    assert_failure(Retryable, "history_jetstream_unavailable")
                assert asyncio.run(broker(pending, "evt-instruction")) == (1, 0, seq - 1)
                retry = archive_pending_history()["evt-instruction"]
                assert (retry["quarantined_events"], retry["quarantine_redeliveries"], retry["redelivered_messages"]) == (0, 1, 1)
                assert rows() == (4, 5, 1)
                assert asyncio.run(broker(pending, "evt-instruction")) == (0, 0, seq)

                # Mix normal, conflicting, and normal records on the same stream. Leave a second stream queued too.
                before = {**events[0], "event_id": str(uuid5(NAMESPACE_URL, "trial-before-outage"))}
                conflict = canonical_json({**before, "site_id": "conflict"}).encode()
                after = {**events[0], "event_id": str(uuid5(NAMESPACE_URL, "trial-after-conflict"))}
                status = {**events[1], "event_id": str(uuid5(NAMESPACE_URL, "trial-status-outage"))}
                first_sequence = asyncio.run(broker(publish, "evt-instruction", before))
                conflict_sequence = asyncio.run(broker(publish, "evt-instruction", conflict))
                last_sequence = asyncio.run(broker(publish, "evt-instruction", after))
                assert (conflict_sequence, last_sequence) == (first_sequence + 1, first_sequence + 2)

                timeline = {"intake_started": monotonic()}
                pg_ctl = [str(pg_bin / "pg_ctl"), "-D", str(root / "postgres")]
                archive = history_ingest.archive_control_event
                ack_sync = Msg.ack_sync

                def archive_with_outage(connection, schema, stream, sequence, event):
                    if stream == "evt-instruction" and sequence == last_sequence and "db_stopped" not in timeline:
                        subprocess.run([*pg_ctl, "-m", "fast", "-w", "stop"], check=True, stdout=subprocess.DEVNULL)
                        timeline["db_stopped"] = monotonic()
                    result = archive(connection, schema, stream, sequence, event)
                    if stream == "evt-instruction" and sequence == last_sequence:
                        timeline.setdefault("first_commit_after_restart", monotonic())
                    return result

                async def track_final_ack(message, timeout):
                    await ack_sync(message, timeout=timeout)
                    if message.metadata.stream == "evt-status" and message.metadata.sequence.stream == status_sequence:
                        timeline["last_recovery_ack"] = monotonic()

                with patch.object(history_ingest, "archive_control_event", archive_with_outage):
                    try:
                        assert_failure(Retryable, "database_unavailable")
                        assert "db_stopped" in timeline
                        status_sequence = asyncio.run(broker(publish, "evt-status", status))
                        timeline["status_published_during_outage"] = monotonic()
                        assert_failure(Retryable, "database_unavailable")
                        # Keep PostgreSQL stopped while JetStream accepts a new status message.
                        sleep(max(0, outage_hold_seconds - (monotonic() - timeline["db_stopped"])))
                        during = {
                            "evt-instruction": asyncio.run(broker(pending, "evt-instruction")),
                            "evt-status": asyncio.run(broker(pending, "evt-status")),
                        }
                        assert during == {"evt-instruction": (1, 0, conflict_sequence), "evt-status": (0, 1, status_sequence - 1)}
                        timeline["unacknowledged_verified"] = monotonic()
                    finally:
                        if "db_stopped" in timeline:
                            start_trial_postgres(root, pg_ctl)
                            timeline["db_ready"] = monotonic()
                    assert rows() == (5, 6, 2), "The two preceding writes must survive restart and the interrupted write must be absent"
                    with patch.object(Msg, "ack_sync", track_final_ack):
                        recovered = archive_pending_history()

                instr = recovered["evt-instruction"]
                assert (instr["inserted_events"], instr["duplicate_events"], instr["redelivered_messages"]) == (1, 0, 1)
                assert recovered["evt-status"]["inserted_events"] == 1
                assert rows() == (7, 8, 2)
                assert asyncio.run(broker(pending, "evt-instruction")) == (0, 0, last_sequence)
                assert asyncio.run(broker(pending, "evt-status")) == (0, 0, status_sequence)
                with psycopg.connect(dsn) as db:
                    original = db.execute(
                        "SELECT site_id FROM control_ingest_trial.b1_control_events WHERE event_id = %s",
                        (before["event_id"],),
                    ).fetchone()[0]
                    quarantine = db.execute("""
                        SELECT error_code, payload_sha256, payload FROM control_ingest_trial.b1_control_event_quarantine
                        WHERE stream = 'evt-instruction' AND stream_sequence = %s
                        """, (conflict_sequence,)).fetchone()
                    excluded = db.execute("""
                        SELECT count(*) FROM control_ingest_trial.b1_control_event_refs
                        WHERE stream = 'evt-instruction' AND stream_sequence = %s
                        """, (conflict_sequence,)).fetchone()[0]
                assert original == before["site_id"]
                assert quarantine == ("control_event_conflict", sha256(conflict), conflict) and excluded == 0
                assert timeline["db_ready"] <= timeline["first_commit_after_restart"] <= timeline["last_recovery_ack"]
                elapsed = {name: round(value - timeline["intake_started"], 6) for name, value in timeline.items()}
        finally:
            server.terminate()
            server.wait(timeout=6)

    return {
        "airflow_run": "success", "initial_events": 2, "initial_references": 3,
        "db_failure_rolled_back_and_redelivered": True, "ack_timeout_redelivered_without_duplicate": True,
        "quarantine_failure_unacknowledged": True, "quarantine_ack_loss_deduplicated": True,
        "conflicting_payload_quarantined_and_original_preserved": True,
        "client_bound_existing_consumers_with_scoped_permissions": True,
        "history_roles": {"scoped_grants": True, "idempotent_reapply": True, "wrong_database_rejected": True,
                          "inherited_reader_access_rejected": True, "existing_settlement_insert_preserved": True},
        "postgres_outage": {
            "timeline_seconds": elapsed,
            "planned_offline_hold_seconds": outage_hold_seconds,
            "offline_seconds": round(timeline["db_ready"] - timeline["db_stopped"], 6),
            "restart_to_first_commit_seconds": round(timeline["first_commit_after_restart"] - timeline["db_ready"], 6),
            "restart_to_last_ack_seconds": round(timeline["last_recovery_ack"] - timeline["db_ready"], 6),
            "mixed_deliveries": 4, "normal_events": 3, "conflicts_quarantined": 1,
            "normal_duplicates_added": 0, "pending_before_restart": 1, "unacknowledged_before_restart": 1,
            "pending_after_recovery": 0, "unacknowledged_after_recovery": 0,
            "recovery_summary": recovered,
        },
    }


def verify(root, pg_bin, dsn, nats_server=None):
    import psycopg
    from psycopg import errors, sql
    from psycopg.conninfo import make_conninfo

    from b1_settlement import b1_settlement
    import b1_settlement as module
    from jammy_b1_settlement.history_store import archive_control_event, read_archived_history
    from jammy_b1_settlement.inputs import sealed_metering
    from jammy_b1_settlement.settlement import Blocked, Retryable, WindowRequest, reconcile
    from jammy_b1_settlement.store import save_result

    conf, events, objects = fixture()
    graph = b1_settlement()
    observations = {}
    if nats_server is not None:
        observations["control_history_ingest"] = verify_control_ingest(
            root, pg_bin, dsn, nats_server, canonical_history_events(events),
        )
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
                 expected_insertions=(), expected_rows_on_write_failure=(), run_conf=None):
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
            patch.object(module, "read_history", side_effect=history_source) as jetstream,
            patch.object(module, "save_result", side_effect=write),
            patch.object(module.logger, "error", side_effect=logged_error),
        ):
            date = HOUR + timedelta(days=1, minutes=slot)
            run = graph.test(logical_date=date, run_after=date, run_conf=run_conf or conf)
            source = (run_conf or conf).get("history_source", os.environ.get("B1_SETTLEMENT_HISTORY_SOURCE"))
            if source == "db-b1":
                jetstream.assert_not_called()
            elif run_conf and run_conf.get("history_source") == "jetstream":
                jetstream.assert_called_once()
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

    create_schema("archived")
    subprocess.run([
        str(pg_bin / "psql"), "-X", dsn, "-v", "ON_ERROR_STOP=1", "-v", "history_schema=archived",
        "-f", str(PROJECT / "sql/b1_control_history.sql"),
    ], check=True, stdout=subprocess.DEVNULL)
    events = canonical_history_events(events)
    stream = "b1-control-test"
    archive_conf = {**conf, "history_refs": [{"stream": stream, "sequences": [101, 102]}], "history_source": "db-b1"}
    archive_request = WindowRequest.from_conf(archive_conf)
    with psycopg.connect(dsn, autocommit=True) as connection:
        connection.execute("""
            CREATE ROLE control_archive_writer LOGIN;
            CREATE ROLE control_archive_reader LOGIN;
            GRANT USAGE ON SCHEMA archived TO control_archive_writer, control_archive_reader;
            GRANT SELECT, INSERT ON archived.b1_control_events, archived.b1_control_event_refs TO control_archive_writer;
            GRANT SELECT ON archived.b1_control_events, archived.b1_control_event_refs TO control_archive_reader;
            GRANT SELECT, INSERT ON archived.b1_settlement_results TO control_archive_reader;
        """)
        connection.execute("SET ROLE control_archive_writer")
        assert archive_control_event(connection, "archived", stream, 101, events[0]) is True
        assert archive_control_event(connection, "archived", stream, 101, events[0]) is False
        assert archive_control_event(connection, "archived", stream, 103, events[0]) is False
        for rejected, expected_code in (
            ({**events[0], "site_id": "jammy-b"}, "control_event_conflict"),
            (events[1], "control_reference_conflict"),
        ):
            try:
                archive_control_event(connection, "archived", stream, 101, rejected)
            except Blocked as failure:
                assert failure.code == expected_code
            else:
                raise AssertionError(f"Expected {expected_code}")
        assert connection.execute("SELECT count(*) FROM archived.b1_control_events").fetchone()[0] == 1
        try:
            read_archived_history(archive_request.history_refs)
        except Retryable as failure:
            assert failure.code == "control_history_unavailable"
        else:
            raise AssertionError("Incomplete history must wait for the missing B1 message")
        assert archive_control_event(connection, "archived", stream, 102, events[1]) is True
        assert connection.execute("SELECT count(*) FROM archived.b1_control_event_refs").fetchone()[0] == 3
        connection.execute("SET ROLE control_archive_reader")
        try:
            connection.execute("DELETE FROM archived.b1_control_events")
        except errors.InsufficientPrivilege:
            pass
        else:
            raise AssertionError("Airflow must have read-only rights on the history tables")

    assert read_archived_history(archive_request.history_refs) == events
    archive_input = reconcile(archive_request, events, readings, seals, files)["input_id"]
    replay_conf = {**archive_conf, "expected_input_id": archive_input}
    reader_dsn = make_conninfo(dsn, user="control_archive_reader")
    with patch.dict(os.environ, {"B1_SETTLEMENT_DSN": reader_dsn}):
        run_case("archived_history_first", 8, run_conf=archive_conf, expected_insertions=(1,))
        run_case("archived_history_replay", 9, run_conf=replay_conf, expected_insertions=(0,))
    with patch.dict(os.environ, {"B1_SETTLEMENT_DSN": reader_dsn, "B1_SETTLEMENT_HISTORY_SOURCE": "db-b1"}):
        run_case("same_input_via_jetstream", 10, run_conf={**replay_conf, "history_source": "jetstream"},
                 expected_insertions=(0,))
        implicit_history_conf = {key: value for key, value in replay_conf.items() if key != "history_source"}
        run_case("history_db_overlay_default", 11, run_conf=implicit_history_conf, expected_insertions=(0,))
    observations["control_history"] = {
        "archived_events": 2, "stored_references": 3, "conflicts_rejected": True,
        "missing_reference_retries": True, "archive_reader_read_only": True,
        "same_input_id_across_sources": True,
    }

    with sqlite3.connect(root / "airflow/airflow.db") as metadata:
        assert metadata.execute("SELECT count(*) FROM import_error").fetchone()[0] == 0
    with psycopg.connect(dsn) as connection:
        version = connection.execute("SHOW server_version").fetchone()[0]
    observations["postgresql"] = {
        "concurrent_inserts": inserted, "conflict_rejected": True,
        "explicit_correction": True, "stored_versions": 2, "pending_without_baseline": True,
        "server_version": version, "pg_secret_environment": {"insertions": [1, 0], "decision": "pending"},
    }
    observations["writer_access"] = verify_writer_access(pg_bin, dsn, result, correction, pending)
    report = root / "settlement-summary.json"
    report.write_text(json.dumps(observations, indent=2) + "\n")
    print(f"Evidence: {report}")


def start_trial_postgres(root, ctl):
    subprocess.run([*ctl, "-l", str(root / "postgres.log"), "-o", f"-k {root} -p 55432 -c listen_addresses=''",
                    "-w", "start"], check=True, stdout=subprocess.DEVNULL)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres-bin", type=Path, required=True, help="directory containing initdb, pg_ctl and psql")
    parser.add_argument("--nats-server", type=Path, help="optional local nats-server executable for pull and ACK verification")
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
    os.environ.pop("B1_SETTLEMENT_HISTORY_SOURCE", None)
    sys.path.insert(0, str(PROJECT))
    sys.path.insert(0, str(PROJECT / "dags"))
    print(f"Evidence directory: {root}", flush=True)
    subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True, stdout=subprocess.DEVNULL)
    pgdata = root / "postgres"
    subprocess.run([str(pg_bin / "initdb"), "-D", str(pgdata), "--auth=trust", "--encoding=UTF8",
                    "--no-locale", "-U", "postgres"],
                   check=True, stdout=subprocess.DEVNULL)
    ctl = [str(pg_bin / "pg_ctl"), "-D", str(pgdata)]
    start_trial_postgres(root, ctl)
    try:
        verify(root, pg_bin, dsn, args.nats_server.resolve() if args.nats_server else None)
    finally:
        subprocess.run([*ctl, "-m", "fast", "-w", "stop"], check=True, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    main()
