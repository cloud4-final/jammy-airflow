"""Verify recovery and retries against isolated local Airflow result databases."""

from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys


DAG_ID = "b1_replay_smoke"
PERSIST_TASK_ID = "replay_frozen_window"
VERIFY_TASK_ID = "verify_fixture"


def task_states(metadata_db):
    with closing(sqlite3.connect(metadata_db.as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute(
            """SELECT run.run_id, run.state, storage.state, storage.try_number, verify.state
               FROM dag_run AS run
               JOIN task_instance AS storage
                 ON storage.dag_id = run.dag_id
                AND storage.run_id = run.run_id
                AND storage.task_id = ?
               LEFT JOIN task_instance AS verify
                 ON verify.dag_id = run.dag_id
                AND verify.run_id = run.run_id
                AND verify.task_id = ?
               WHERE run.dag_id = ?""",
            (PERSIST_TASK_ID, VERIFY_TASK_ID, DAG_ID),
        ).fetchall()
    return {
        run_id: {
            "run_id": run_id, "state": dag_state, "storage_state": storage_state,
            "storage_try_number": try_number, "verification_state": verification_state,
        }
        for run_id, dag_state, storage_state, try_number, verification_state in rows
    }


def test_dag(metadata_db, result_dir, log, hour, fail_stage=None, *,
             expected_state="success", expected_tries=1, failure_reason=None, fixture=None):
    previous_runs = task_states(metadata_db)
    command = [sys.executable, "-m", "airflow", "dags", "test", DAG_ID,
               f"2026-11-30T{hour:02d}:00:00+00:00"]
    if fail_stage:
        command.extend(["-c", json.dumps({"b1_failure_stage": fail_stage})])
    env = {
        **os.environ,
        "B1_TEST_ROOT": str(result_dir),
        "B1_ENABLE_FAILURE_TESTS": "1",
    }
    if fixture is not None:
        env["B1_TEST_FIXTURE"] = str(fixture)
    with log.open("w") as output:
        result = subprocess.run(command, env=env, stdout=output, stderr=subprocess.STDOUT)
    current_runs = task_states(metadata_db)
    new_runs = current_runs.keys() - previous_runs.keys()
    expected_verification = "upstream_failed" if expected_state == "failed" else "success"
    if len(new_runs) != 1:
        raise SystemExit(f"Expected one new Airflow run. See {log}")
    attempt = current_runs[new_runs.pop()]
    if (attempt["state"], attempt["storage_state"], attempt["storage_try_number"],
            attempt["verification_state"]) != (expected_state, expected_state, expected_tries, expected_verification):
        raise SystemExit(f"Unexpected Airflow states {attempt}. See {log}")
    if failure_reason is not None:
        if failure_reason not in log.read_text():
            raise SystemExit(f"Trial failed at an unexpected point. See {log}")
        attempt["failure_reason"] = failure_reason
    if expected_state == "success":
        result.check_returncode()
    return attempt


def committed_rows(result_dir):
    database = result_dir / "b1-results.sqlite"
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute("SELECT input_id, result_key, payload FROM results ORDER BY result_key")
        return [
            {"input_id": input_id, "key": key, "result": json.loads(payload)}
            for input_id, key, payload in rows
        ]


def main(trial):
    metadata_db = trial / "airflow/airflow.db"
    baseline = json.loads((trial / "first.json").read_text())
    expected_rows = [
        {"input_id": baseline["input_id"], **row}
        for row in sorted(baseline["rows"], key=lambda row: row["key"])
    ]
    report = {"input_id": baseline["input_id"], "scenarios": {}}

    for stage, hour, expected_after_failure in (("before-commit", 3, []),
                                                 ("after-commit", 5, expected_rows)):
        result_dir = trial / stage
        result_dir.mkdir()
        failure = test_dag(
            metadata_db, result_dir, result_dir / "failure.log", hour, stage,
            expected_state="failed", failure_reason=f"injected failure: {stage}",
        )
        after_failure = committed_rows(result_dir)
        (result_dir / "after-failure.json").write_text(json.dumps(after_failure, indent=2) + "\n")
        if after_failure != expected_after_failure:
            raise SystemExit(f"{stage}: committed rows after failure differ from expected")

        retry = test_dag(metadata_db, result_dir, result_dir / "retry.log", hour + 1)
        retry_key = hashlib.sha256(retry["run_id"].encode()).hexdigest()
        snapshot = json.loads((result_dir / f"snapshot-{retry_key}.json").read_text())
        after_retry = committed_rows(result_dir)
        inserted = len(expected_rows) - len(expected_after_failure)
        if (snapshot["input_id"] != baseline["input_id"] or snapshot["inserted_rows"] != inserted
                or snapshot["rows"] != baseline["rows"] or after_retry != expected_rows):
            raise SystemExit(f"{stage}: retry result differs from the normal baseline")
        report["scenarios"][stage] = {
            "failure": {**failure, "committed_rows": len(after_failure)},
            "rerun": {**retry, "inserted_rows": inserted, "committed_rows": len(after_retry)},
            "comparison": "match",
        }

    (trial / "recovery-summary.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))


def verify_retries(trial):
    metadata_db = trial / "airflow/airflow.db"
    baseline = json.loads((trial / "first.json").read_text())
    expected = [{"input_id": baseline["input_id"], **row}
                for row in sorted(baseline["rows"], key=lambda row: row["key"])]
    original_fixture = Path(os.environ["B1_TEST_FIXTURE"])
    bad_fixture = trial / "invalid-fixture"
    shutil.copytree(original_fixture, bad_fixture)
    manifest_path = bad_fixture / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    meter = next(entry for entry in manifest["files"] if entry["path"] == "metering.parquet")
    digest = meter["sha256"]
    meter["sha256"] = ("0" if digest[0] != "0" else "1") + digest[1:]
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")

    report = {"input_id": baseline["input_id"], "window": manifest["window"],
              "alert_sink": "local JSON and task log", "scenarios": {}}
    for hour, case, stage, state, count, code, fixture in (
        (7, "timeout-once", "timeout-once", "success", 2, "simulated_read_timeout", None),
        (8, "timeout-always", "timeout-always", "failed", 3, "simulated_read_timeout", None),
        (9, "hash-mismatch", None, "failed", 1, "sha256_mismatch", bad_fixture),
    ):
        result_dir = trial / case
        result_dir.mkdir()
        log = result_dir / "airflow.log"
        run = test_dag(metadata_db, result_dir, log, hour, stage, expected_state=state,
                       expected_tries=count, failure_reason=code, fixture=fixture)
        with closing(sqlite3.connect(metadata_db.as_uri() + "?mode=ro", uri=True)) as db:
            earlier = db.execute(
                """SELECT try_number, state FROM task_instance_history
                   WHERE dag_id=? AND run_id=? AND task_id=? ORDER BY try_number""",
                (DAG_ID, run["run_id"], PERSIST_TASK_ID),
            ).fetchall()
        log_text = log.read_text()
        retry_count = log_text.count("new_state=up_for_retry")
        if earlier != [(i, "failed") for i in range(1, count)] or retry_count != count - 1:
            raise SystemExit(f"{case}: incorrect same-run retry history. See {log}")

        database_exists = (result_dir / "b1-results.sqlite").is_file()
        rows = committed_rows(result_dir) if database_exists else []
        alerts = [json.loads(p.read_text()) for p in result_dir.glob("failure-*.json")]
        alert_count = log_text.count("B1_FINAL_FAILURE")
        snapshots = [json.loads(p.read_text()) for p in result_dir.glob("snapshot-*.json")]
        if state == "success":
            if (rows != expected or alerts or alert_count or len(snapshots) != 1
                    or snapshots[0]["run_id"] != run["run_id"]
                    or snapshots[0]["inserted_rows"] != len(expected)):
                raise SystemExit(f"{case}: result differs from normal baseline or unexpected alert. See {log}")
        else:
            disposition = "replay_pending" if stage == "timeout-always" else "blocked"
            alert = alerts[0] if len(alerts) == 1 else {}
            if (database_exists or rows or snapshots or alert_count != 1 or alert.get("run_id") != run["run_id"]
                    or alert.get("try_number") != count or alert.get("error_code") != code
                    or alert.get("disposition") != disposition):
                raise SystemExit(f"{case}: incorrect terminal disposition or output. See {log}")

        report["scenarios"][case] = {
            **run, "attempts": [dict(try_number=n, state=attempt_state)
                               for n, attempt_state in [*earlier, (count, state)]],
            "automatic_retries": retry_count,
            "rows": rows, "committed_rows": len(rows), "result_database_created": database_exists,
            "alerts": alerts, "matches_normal_result": rows == expected,
        }

    (trial / "retry-summary.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(f"Confirmed all three retry scenarios. Evidence: {trial / 'retry-summary.json'}")


if __name__ == "__main__":
    trial = Path(sys.argv[1]).resolve()
    if len(sys.argv) > 2 and sys.argv[2] == "retries":
        verify_retries(trial)
    else:
        main(trial)
