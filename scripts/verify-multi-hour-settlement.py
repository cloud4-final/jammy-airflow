"""Verify multi-hour input, upgrade, and replay on an isolated PostgreSQL."""

import argparse
from copy import deepcopy
from datetime import timedelta
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

import psycopg
from psycopg.errors import CheckViolation, RaiseException
import pyarrow as pa
import pyarrow.parquet as pq

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT))

from jammy_b1_settlement.inputs import sealed_metering
from jammy_b1_settlement.settlement import Blocked, WindowRequest, archive_hour, reconcile, select_control, sha256, utc
from jammy_b1_settlement.store import persist


def calculate(conf, events, objects):
    request = WindowRequest.from_conf(conf)
    readings, seals, files = sealed_metering(request, lambda key, limit: objects[key])
    return reconcile(request, events, readings, seals, files)


def add_next_hour(objects, seal_key):
    seal = json.loads(objects[seal_key])
    [source] = seal["files"]
    manifest_suffix = ".manifest.json"
    manifest = json.loads(objects[source.removesuffix(".parquet") + manifest_suffix])
    table = pq.read_table(pa.BufferReader(objects[source]))
    rows = table.to_pylist()
    for row in rows:
        row["event_id"] += "-next-hour"
        for name in ("event_time", "received_at"):
            row[name] += timedelta(hours=1)
    buffer = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), buffer)
    content = buffer.getvalue().to_pybytes()
    file_key = source.replace("/hour=01/", "/hour=02/")
    next_seal = seal_key.replace("/hour=01/", "/hour=02/")
    boundary = utc(archive_hour(next_seal) + timedelta(hours=1))
    seal.update(files=[file_key], watermark=boundary, sealed_at=boundary)
    manifest.update(sha256=sha256(content), min_event_time=utc(rows[0]["event_time"]),
                    max_event_time=utc(rows[-1]["event_time"]))
    objects.update({
        next_seal: json.dumps(seal).encode(),
        file_key: content,
        file_key.removesuffix(".parquet") + manifest_suffix: json.dumps(manifest).encode(),
    })
    return next_seal


def verify_inputs(fixture):
    conf, events, objects = fixture()
    one_hour = calculate(conf, events, objects)
    assert one_hour["decision"] == "compliant"
    assert "sealed_until" not in one_hour and "sealed_until" not in one_hour["details"]["inputs"]
    request = WindowRequest.from_conf(conf)
    start, end = (request.hour + timedelta(minutes=30), request.hour + timedelta(minutes=90))
    cross_events = deepcopy(events)
    for event in cross_events:
        event["instruction_id"] = "trial-cross-hour"
    cross_events[0]["data"].update(valid_from=utc(start), valid_until=utc(end))
    cross_events[1]["data"].update(sent_at=utc(start), acked_at=utc(start))

    [original_seal] = conf["seal_keys"]
    next_seal = add_next_hour(objects, original_seal)
    cross_conf = {**conf, "instruction_id": "trial-cross-hour", "seal_keys": [next_seal, original_seal]}
    cross_result = calculate(cross_conf, cross_events, objects)
    assert cross_result["decision"] == "compliant" and cross_result["details"]["meter_count"] == 4
    assert cross_result["sealed_until"] == utc(request.hour + timedelta(hours=2))
    assert calculate({**cross_conf, "seal_keys": list(reversed(cross_conf["seal_keys"])),
                      "expected_input_id": cross_result["input_id"]}, cross_events, objects) == cross_result

    cases = [
        ({**cross_conf, "seal_keys": [original_seal]}, "invalid_control_history"),
        ({**cross_conf, "seal_keys": [next_seal]}, "invalid_run_configuration"),
        ({**cross_conf, "seal_keys": [original_seal, next_seal.replace("/hour=02/", "/hour=03/")]},
         "invalid_run_configuration"),
        ({**cross_conf, "expected_input_id": one_hour["input_id"]}, "input_version_changed"),
    ]
    for invalid, expected in cases:
        try:
            candidate = WindowRequest.from_conf(invalid)
            select_control(candidate, cross_events)
            calculate(invalid, cross_events, objects)
        except Blocked as error:
            assert error.code == expected, error
        else:
            raise AssertionError(f"Expected rejection: {expected}")

    next_hour_seal = json.loads(objects[next_seal])
    next_hour_seal["files"] = json.loads(objects[original_seal])["files"]
    try:
        calculate(cross_conf, cross_events, {**objects, next_seal: json.dumps(next_hour_seal).encode()})
    except Blocked as error:
        assert error.code == "invalid_archive" and "outside its UTC hour" in str(error)
    else:
        raise AssertionError("A file assigned to the wrong hour was accepted")
    return one_hour, cross_result, {**cross_conf, "expected_input_id": cross_result["input_id"]}, cross_events, objects


def verify_dag(root, dsn, conf, events, objects):
    airflow = root / "airflow"
    airflow.mkdir()
    env = {
        "AIRFLOW_HOME": str(airflow),
        "AIRFLOW_CONFIG": str(airflow / "airflow.cfg"),
        "AIRFLOW__CORE__DAGS_FOLDER": str(PROJECT / "dags"),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{airflow / 'airflow.db'}",
        "AIRFLOW__LOGGING__REMOTE_LOGGING": "False",
        "B1_SETTLEMENT_DSN": dsn,
        "B1_SETTLEMENT_SCHEMA": "settle_test",
    }
    sys.path.insert(0, str(PROJECT / "dags"))
    with patch.dict(os.environ, env):
        os.environ.pop("B1_SETTLEMENT_ALERT_WEBHOOK", None)
        subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True, stdout=subprocess.DEVNULL)
        import b1_settlement as module

        graph = module.b1_settlement()
        original_save = module.save_result
        inserted_rows = []

        def record_save(*args):
            inserted = original_save(*args)
            inserted_rows.append(inserted)
            return inserted

        date = WindowRequest.from_conf(conf).hour + timedelta(days=1)
        with (
            patch.object(module, "garage_reader", return_value=lambda key, limit: objects[key]),
            patch.object(module, "read_archived_history", return_value=events),
            patch.object(module, "save_result", side_effect=record_save),
        ):
            run_conf = {**conf, "history_source": "db-b1"}
            first = graph.test(logical_date=date, run_after=date, run_conf=run_conf)
            replay_date = date + timedelta(minutes=1)
            replay = graph.test(logical_date=replay_date, run_after=replay_date, run_conf=run_conf)
            assert first.state == replay.state == "success"
            assert inserted_rows == [1, 0]
            return first.run_id


def verify_database(pg_bin, start_postgres, one_hour, cross_result, conf, events, objects):
    with TemporaryDirectory(prefix="b1-multi-hour-", dir="/tmp") as directory:
        root = Path(directory)
        data = root / "postgres"
        subprocess.run([str(pg_bin / "initdb"), "-D", str(data), "--auth=trust", "--encoding=UTF8",
                        "--no-locale", "-U", "postgres"], check=True, stdout=subprocess.DEVNULL)
        ctl = [str(pg_bin / "pg_ctl"), "-D", str(data)]
        start_postgres(root, ctl)
        try:
            dsn = f"host={root} port=55432 dbname=postgres user=postgres"
            with psycopg.connect(dsn, autocommit=True) as db:
                initial = (PROJECT / "sql/b1_settlement_results.sql").read_text()
                db.execute(initial.replace(':"settlement_schema"', '"settle_test"'))
                migration = (PROJECT / "sql/b1_settlement_multi_hour.sql").read_text().replace(
                    ":'settlement_schema'", "'settle_test'"
                )
                rollback = (PROJECT / "sql/b1_settlement_multi_hour_rollback.sql").read_text().replace(
                    ":'settlement_schema'", "'settle_test'"
                )
                result_identity = "SELECT input_id, first_run_id, decision FROM settle_test.b1_settlement_results"
                db.execute(migration)
                assert persist(db, "settle_test", one_hour, None, "one-hour-first") == 1
                legacy_row = (one_hour["input_id"], "one-hour-first", "compliant")
                # Restore the deployed schema, including its original one-hour constraint.
                for _ in range(2):
                    db.execute(rollback)
                assert not db.execute("""SELECT 1 FROM information_schema.columns
                    WHERE table_schema = 'settle_test' AND table_name = 'b1_settlement_results'
                      AND column_name = 'sealed_until'""").fetchone()
                assert db.execute(result_identity).fetchall() == [legacy_row]
                for _ in range(2):
                    db.execute(migration)
                assert db.execute(result_identity).fetchall() == [legacy_row]
                assert persist(db, "settle_test", one_hour, None, "one-hour-replay") == 0
                first_run_id = verify_dag(root, dsn, conf, events, objects)
                assert persist(db, "settle_test", cross_result, None, "store-recheck") == 0
                try:
                    db.execute(rollback)
                except RaiseException as error:
                    db.execute("ROLLBACK")
                    assert "Multi-hour settlement rows exist" in str(error)
                else:
                    raise AssertionError("Schema rollback proceeded with a multi-hour result present")
                for invalid_end in (None, cross_result["valid_until"]):
                    invalid = {**cross_result, "instruction_id": "invalid-window", "sealed_until": invalid_end}
                    try:
                        persist(db, "settle_test", invalid, None, "invalid-run")
                    except CheckViolation:
                        continue
                    raise AssertionError(f"Invalid archive end was accepted: {invalid_end}")
                assert db.execute(
                    "SELECT first_run_id, sealed_until FROM settle_test.b1_settlement_results ORDER BY instruction_id"
                ).fetchall() == [(first_run_id, WindowRequest.from_conf(conf).sealed_until),
                                 ("one-hour-first", None)]
        finally:
            subprocess.run([*ctl, "-m", "fast", "-w", "stop"], check=True, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres-bin", type=Path, required=True)
    args = parser.parse_args()
    helpers = runpy.run_path(str(PROJECT / "scripts/verify-local-settlement.py"))
    evidence = verify_inputs(helpers["fixture"])
    verify_database(args.postgres_bin.resolve(), helpers["start_trial_postgres"], *evidence)
    print(json.dumps({"single_hour_replay": [1, 0], "multi_hour_replay": [1, 0],
                      "multi_hour_meter_count": evidence[1]["details"]["meter_count"],
                      "migration_reapplied": True, "partition_and_window_rejections": True,
                      "schema_rollback_without_multi_hour_rows": True,
                      "schema_rollback_blocked_with_multi_hour_rows": True}))
