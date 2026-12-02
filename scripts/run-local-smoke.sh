#!/bin/sh
# Establish the normal Airflow baseline and optionally verify recovery.
set -eu
umask 077

mode=${1:-smoke}
case "$mode" in
    smoke|recovery|retries) ;;
    *) printf 'Usage: sh scripts/run-local-smoke.sh [smoke|recovery|retries]\n' >&2; exit 2 ;;
esac

project=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
python_bin=${B1_AIRFLOW_PYTHON:-python3}
trial=$(mktemp -d "${TMPDIR:-/tmp}/jammy-airflow.XXXXXXXX")

export AIRFLOW_HOME="$trial/airflow"
export AIRFLOW_CONFIG="$AIRFLOW_HOME/airflow.cfg"
export AIRFLOW__CORE__DAGS_FOLDER="$project/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
export AIRFLOW__LOGGING__REMOTE_LOGGING=False
export PYTHONPATH="$project${PYTHONPATH:+:$PYTHONPATH}"
export B1_TEST_ROOT="$trial/results"
export B1_TEST_TOOLS="$project/tools/local-run"
export B1_TEST_FIXTURE="$project/fixtures/synthetic"
mkdir -p "$AIRFLOW_HOME"
printf 'Evidence directory: %s\n' "$trial"

"$python_bin" -m airflow db migrate > "$trial/migrate.log" 2>&1
"$python_bin" -m airflow dags test b1_replay_smoke '2026-11-30T01:00:00+00:00' > "$trial/first.log" 2>&1
"$python_bin" -m airflow dags test b1_replay_smoke '2026-11-30T02:00:00+00:00' > "$trial/second.log" 2>&1

"$python_bin" - "$trial" "$project/tools" <<'PY'
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

trial, tools = map(Path, sys.argv[1:])
root = trial / "results"
snapshots = [json.loads(path.read_text()) for path in root.glob("snapshot-*.json")]
if len(snapshots) != 2:
    raise SystemExit(f"Expected exactly two snapshots, found {len(snapshots)}")
first, second = sorted(snapshots, key=lambda snapshot: snapshot["run_id"])
inserted = [first["inserted_rows"], second["inserted_rows"]]
if inserted != [2, 0]:
    raise SystemExit(f"Expected two inserts then zero, found {inserted}")

airflow_db = trial / "airflow/airflow.db"
with sqlite3.connect(airflow_db.as_uri() + "?mode=ro", uri=True) as db:
    states = dict(db.execute("SELECT run_id, state FROM dag_run WHERE dag_id=?", ("b1_replay_smoke",)))
if states != {first["run_id"]: "success", second["run_id"]: "success"}:
    raise SystemExit(f"Unexpected Airflow run states: {states}")

results_db = root / "b1-results.sqlite"
with sqlite3.connect(results_db.as_uri() + "?mode=ro", uri=True) as db:
    count = db.execute("SELECT COUNT(*) FROM results").fetchone()[0]
if count != 2:
    raise SystemExit(f"Expected two stored rows, found {count}")

first_path, second_path = trial / "first.json", trial / "second.json"
first_path.write_text(json.dumps(first, indent=2) + "\n")
second_path.write_text(json.dumps(second, indent=2) + "\n")
with (trial / "comparison.json").open("w") as output:
    subprocess.run(
        [sys.executable, str(tools / "compare-b1-replays.py"), str(first_path), str(second_path),
         "--expected-rows", "2"],
        stdout=output,
        check=True,
    )
print(json.dumps({"dag_runs": ["success", "success"], "inserted_rows": inserted,
                  "sqlite_rows": count, "comparison": "match"}))
PY

if [ "$mode" != smoke ]; then
    "$python_bin" "$project/scripts/verify-local-recovery.py" "$trial" "$mode"
fi
