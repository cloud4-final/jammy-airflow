"""Rehearse a new-only B1 consumer and one settlement against local fixtures."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import re
import runpy
from secrets import token_hex
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from unittest.mock import patch
from uuid import NAMESPACE_URL, uuid5

import nats
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy
import psycopg
from psycopg.conninfo import make_conninfo
from psycopg.errors import InsufficientPrivilege

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT))

from jammy_b1_settlement.history_ingest import archive_pending_history
from jammy_b1_settlement.history_store import read_archived_history
from jammy_b1_settlement.inputs import sealed_metering
from jammy_b1_settlement.settlement import Blocked, Retryable, WindowRequest, canonical_json, reconcile
from jammy_b1_settlement.store import persist


STREAM = "control-jammy-a"
CONSUMER = "b1-first-window"
SUBJECT = "trial.control"
SCHEMA = "b1_history_test"
ARCHIVE_ROLE = "trial_b1_archive"
SETTLEMENT_ROLE = "trial_b1_settlement"


async def publish_trial(url, events, nats_auth, *, provision=False):
    client = await nats.connect(url, allow_reconnect=False, **nats_auth)
    try:
        jetstream = client.jetstream()
        if provision:
            await jetstream.add_stream(name=STREAM, subjects=[SUBJECT])
            earlier = {**events[0], "event_id": str(uuid5(NAMESPACE_URL, "previous-team-trial")),
                       "instruction_id": "previous-team-trial"}
            await jetstream.publish(SUBJECT, canonical_json(earlier).encode())
            await jetstream.add_consumer(STREAM, ConsumerConfig(
                durable_name=CONSUMER, ack_policy=AckPolicy.EXPLICIT, deliver_policy=DeliverPolicy.NEW,
            ))
        for event in events:
            await jetstream.publish(SUBJECT, canonical_json(event).encode())
    finally:
        await client.close()


def verify_roles(psql, dsn):
    from psycopg import sql

    with psycopg.connect(dsn) as admin:
        for role in (ARCHIVE_ROLE, SETTLEMENT_ROLE):
            admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(role)))
        settlement = sql.Identifier(SETTLEMENT_ROLE)
        admin.execute(sql.SQL("GRANT USAGE ON SCHEMA settle_test TO {}").format(settlement))
        admin.execute(sql.SQL("GRANT SELECT, INSERT ON settle_test.b1_settlement_results TO {}").format(settlement))

    base = [*psql, "-v", "history_database=postgres", "-v", f"history_schema={SCHEMA}",
            "-v", f"history_reader={SETTLEMENT_ROLE}"]
    preflight = [*base, "-qAt", "-f", str(PROJECT / "tools/b1-history-permissions-check.sql")]
    for writer, expected in (
        (None, "archive_writer_pending"),
        (SETTLEMENT_ROLE, "same_login"),
        (ARCHIVE_ROLE, "distinct_login_roles"),
    ):
        options = ["-v", f"history_writer={writer}"] if writer else []
        report = subprocess.check_output([*preflight, *options], text=True)
        assert expected in report.splitlines(), report

    grant = [*base, "-f", str(PROJECT / "sql/b1_control_history_access.sql")]
    shared = subprocess.run([*grant, "-v", f"history_writer={SETTLEMENT_ROLE}"], capture_output=True, text=True)
    assert shared.returncode != 0 and "Supply two distinct existing login roles" in shared.stderr
    subprocess.run([*grant, "-v", f"history_writer={ARCHIVE_ROLE}"], check=True, stdout=subprocess.DEVNULL)
    archive_dsn = make_conninfo(dsn, user=ARCHIVE_ROLE)
    settlement_dsn = make_conninfo(dsn, user=SETTLEMENT_ROLE)
    for connection_string, query in (
        (settlement_dsn, f"SELECT count(*) FROM {SCHEMA}.b1_control_event_quarantine"),
        (settlement_dsn, f"INSERT INTO {SCHEMA}.b1_control_events DEFAULT VALUES"),
        (archive_dsn, "INSERT INTO settle_test.b1_settlement_results DEFAULT VALUES"),
        (archive_dsn, f"DELETE FROM {SCHEMA}.b1_control_events"),
    ):
        with psycopg.connect(connection_string) as connection:
            try:
                with connection.transaction():
                    connection.execute(query)
            except InsufficientPrivilege:
                continue
        raise AssertionError(f"Unexpected privilege for {query}")
    return archive_dsn, settlement_dsn


def add_other_assets(events):
    instruction, selected = events
    others = [
        {**selected, "event_id": f"command-event-{index}", "data": {
            **selected["data"], "asset_id": f"trial-solar-{index}", "command_id": f"trial-command-{index}",
            "reduction_kw": reduction,
        }}
        for index, reduction in ((2, "8.000"), (3, "10.000"))
    ]
    allocated = {**instruction, "event_id": "allocation-event", "event_type": "instruction.allocated",
                 "data": {"commands": [event["data"] for event in (selected, *others)]}}
    return [instruction, allocated, *others, selected]


def verify(root, postgres_bin, url, nats_auth, *, multi_asset=False):
    dsn = f"host={root} port=55432 dbname=postgres user=postgres"
    psql = [str(postgres_bin / "psql"), "-X", dsn, "-v", "ON_ERROR_STOP=1"]
    subprocess.run([*psql, "-c", f"CREATE SCHEMA {SCHEMA}"], check=True, stdout=subprocess.DEVNULL)
    subprocess.run([*psql, "-v", f"history_schema={SCHEMA}",
                    "-f", str(PROJECT / "sql/b1_control_history.sql"),
                    "-f", str(PROJECT / "sql/b1_control_history_quarantine.sql"),
                    "-v", "settlement_schema=settle_test", "-f", str(PROJECT / "sql/b1_settlement_results.sql")],
                   check=True, stdout=subprocess.DEVNULL)
    archive_dsn, settlement_dsn = verify_roles(psql, dsn)
    fixtures = runpy.run_path(str(PROJECT / "scripts/verify-local-settlement.py"))
    conf, events, objects = fixtures["fixture"]()
    if multi_asset:
        events = add_other_assets(events)
    events = fixtures["canonical_history_events"](events)
    garage_copy = root / "garage"
    for key, content in objects.items():
        path = garage_copy / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    first_delivery = events[:-1] if multi_asset else [*events, events[-1]]
    asyncio.run(publish_trial(url, first_delivery, nats_auth, provision=True))
    settings = {"B1_CONTROL_HISTORY_NATS_URL": url, "B1_CONTROL_HISTORY_WRITER_DSN": archive_dsn,
                "B1_CONTROL_HISTORY_SCHEMA": SCHEMA, "B1_JETSTREAM_DOMAIN": "", "B1_SETTLEMENT_DSN": settlement_dsn,
                "B1_CONTROL_HISTORY_CONSUMERS": json.dumps({STREAM: CONSUMER})}
    settings.update({f"B1_CONTROL_HISTORY_NATS_{key.upper()}": value for key, value in nats_auth.items()})
    with patch.dict(os.environ, settings):
        if nats_auth:
            with patch.dict(os.environ, {"B1_CONTROL_HISTORY_NATS_PASSWORD": ""}):
                try:
                    archive_pending_history()
                except Blocked as error:
                    assert error.code == "invalid_history_nats_auth"
                else:
                    raise AssertionError("A partial JetStream credential pair was accepted")
        prepare = runpy.run_path(str(PROJECT / "tools/prepare-b1-first-run.py"))["prepare"]
        input_args = argparse.Namespace(
            history_schema=SCHEMA, garage_copy=garage_copy, hour=conf["hour"],
            instruction_id=conf["instruction_id"], asset_id=conf["asset_id"], seal_key=conf["seal_keys"],
            baseline_kw=conf["baseline_kw"], baseline_reference=conf["baseline_reference"],
            sample_period_seconds=conf["sample_period_seconds"],
        )
        before_target_ack = None
        if multi_asset:
            before_target_ack = archive_pending_history()[STREAM]
            assert before_target_ack["inserted_events"] == before_target_ack["acknowledged_messages"] == 4
            try:
                prepare(input_args)
            except Retryable as error:
                assert error.code == "control_history_unavailable"
            else:
                raise AssertionError("Other assets' ACKs must not satisfy the selected asset")
            with psycopg.connect(settlement_dsn) as connection:
                assert connection.execute("SELECT count(*) FROM settle_test.b1_settlement_results").fetchone() == (0,)
            asyncio.run(publish_trial(url, [events[-1], events[-1]], nats_auth))

        counts = archive_pending_history()[STREAM]
        again = archive_pending_history()[STREAM]
        with psycopg.connect(settlement_dsn) as connection:
            archived = connection.execute(f"SELECT instruction_id FROM {SCHEMA}.b1_control_events").fetchall()
        assert archived == [(conf["instruction_id"],)] * len(events)
        added = 1 if multi_asset else 2
        assert counts["inserted_events"] == added and counts["duplicate_events"] == 1
        assert counts["acknowledged_messages"] == added + 1 and again["acknowledged_messages"] == 0

        prepared, review = prepare(input_args)
        request = WindowRequest.from_conf(prepared)
        expected_sequences = (2, 3, 6) if multi_asset else (2, 3)
        assert prepared["history_source"] == "db-b1"
        assert request.history_refs == tuple((STREAM, sequence) for sequence in expected_sequences)
        readings, seals, manifests = sealed_metering(request, lambda key, limit: objects[key])
        result = reconcile(request, read_archived_history(request.history_refs), readings, seals, manifests)
        assert result["input_id"] == prepared["expected_input_id"] and review["meter_count"] == 4
        with psycopg.connect(settlement_dsn) as connection:
            saved = [persist(connection, "settle_test", result, None, run) for run in ("first", "replay")]
            stored = connection.execute("SELECT input_id FROM settle_test.b1_settlement_results").fetchall()
        assert saved == [1, 0] and stored == [(result["input_id"],)] and result["decision"] == "compliant"

    report = {"environment": "local synthetic JetStream and PostgreSQL", "stream": STREAM,
            "nats_authentication": "separate_user_and_password" if nats_auth else "local_unauthenticated",
            "database_access": {"shared_role_rejected": True, "separate_roles": True,
                                "unexpected_privilege_queries_denied": 4},
            "consumer_delivery_policy": "new", "old_events_published": 1, "old_events_archived": 0,
            "history": counts, "prepared_history_refs": prepared["history_refs"], "meter_count": review["meter_count"],
            "settlement_insertions": saved, "settlement_rows": len(stored),
            "decision": result["decision"], "input_id": result["input_id"]}
    if before_target_ack is not None:
        report["multi_asset_trial"] = {"assets": 3, "requested_total_kw": 20,
                                       "history_before_selected_ack": before_target_ack,
                                       "missing_selected_ack_blocked": True, "rows_before_selected_ack": 0}
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres-bin", type=Path, required=True)
    parser.add_argument("--nats-server", type=Path, required=True)
    parser.add_argument("--nats-auth", action="store_true", help="require a synthetic username and password")
    parser.add_argument("--multi-asset", action="store_true", help="rehearse a three-asset instruction with a late ACK")
    args = parser.parse_args()
    nats_auth = {"user": "trial-b1-reader", "password": f"{token_hex(8)}:@%"} if args.nats_auth else {}
    auth_args = ["--user", nats_auth["user"], "--pass", nats_auth["password"]] if nats_auth else []
    with TemporaryDirectory(prefix="b1-new-window-", dir="/tmp") as folder:
        root = Path(folder)
        pgdata = root / "postgres"
        subprocess.run([str(args.postgres_bin / "initdb"), "-D", str(pgdata), "--auth=trust",
                        "--encoding=UTF8", "--no-locale", "-U", "postgres"], check=True, stdout=subprocess.DEVNULL)
        ctl = [str(args.postgres_bin / "pg_ctl"), "-D", str(pgdata)]
        helpers = runpy.run_path(str(PROJECT / "scripts/verify-local-settlement.py"))
        helpers["start_trial_postgres"](root, ctl)
        try:
            log = root / "nats.log"
            with log.open("wb") as output, subprocess.Popen(
                [str(args.nats_server), "-a", "127.0.0.1", "-p", "-1", "-js", "-sd", str(root / "nats"), *auth_args],
                stdout=output, stderr=output,
            ) as server:
                try:
                    deadline = monotonic() + 8
                    while monotonic() < deadline and server.poll() is None:
                        current = log.read_text()
                        address = re.search(r"Listening for client connections on 127\.0\.0\.1:(\d+)", current)
                        if address and "Server is ready" in current:
                            report = verify(root, args.postgres_bin, f"nats://127.0.0.1:{address.group(1)}", nats_auth,
                                            multi_asset=args.multi_asset)
                            print(json.dumps(report, indent=2))
                            break
                        sleep(0.05)
                    else:
                        raise RuntimeError(f"Local NATS failed to start: {log.read_text()[-800:]}")
                finally:
                    if server.poll() is None:
                        server.terminate()
        finally:
            subprocess.run([*ctl, "-m", "fast", "-w", "stop"], check=True, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    main()
