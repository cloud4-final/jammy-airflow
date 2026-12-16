"""End-to-end check with synthetic Airflow records and isolated PostgreSQL 16/17."""

import argparse
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import re
import secrets
import select
import shutil
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from cryptography.fernet import Fernet


TOOL = Path(__file__).resolve().parents[1]
DB_USER = "airflow_lab"
AUTH_MANAGER = "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"
SNAPSHOT = re.compile(r"[0-9A-Fa-f]+-[0-9A-Fa-f]+-[0-9]+")


def run(command, env, *, cwd=None, success=True, timeout=120):
    result = subprocess.run(
        command, cwd=cwd, env=env, check=False, text=True, capture_output=True, timeout=timeout,
    )
    if (result.returncode == 0) != success:
        # All input here is synthetic. Keep passwords, keys and DSNs out of the transcript.
        raise AssertionError(
            f"{Path(command[0]).name}: unexpected exit {result.returncode}; "
            f"{len(result.stderr)} stderr bytes"
        )
    return result.stdout


@contextmanager
def cluster(base, name, port, binaries, env):
    home = base / name
    home.mkdir(mode=0o700)
    data = home / "data"
    run([binaries / "initdb", "-D", data, "-U", DB_USER, "-A", "trust", "-E", "UTF8", "--no-locale"], env)
    control = [binaries / "pg_ctl", "-D", data, "-w"]
    run([*control, "-l", home / "postgres.log", "-o", f"-k {home} -p {port} -c listen_addresses=''", "start"], env)
    try:
        yield home, port
    finally:
        run([*control, "-m", "fast", "stop"], env)


def connection(env, service):
    return {**env, "PGSERVICE": service}


def psql(env, service, statement):
    return run(["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-c", statement], connection(env, service))


def evidence(env, service, path):
    contents = run(["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-f", TOOL / "collect-evidence.sql"],
                   connection(env, service))
    path.write_text(contents, encoding="utf-8")
    return json.loads(contents)


def airflow_env(base, env, location, database, fernet, token_keys):
    home = base / f"airflow-{database}"
    home.mkdir(mode=0o700, exist_ok=True)
    host, port = location
    query = urlencode({"host": str(host), "port": port})
    return {
        **env,
        "AIRFLOW_HOME": str(home),
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"postgresql+psycopg://{DB_USER}@/{database}?{query}",
        "AIRFLOW__CORE__AUTH_MANAGER": AUTH_MANAGER,
        "AIRFLOW__CORE__FERNET_KEY": fernet,
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__API__SECRET_KEY": token_keys[0],
        "AIRFLOW__API_AUTH__JWT_SECRET": token_keys[1],
        "AIRFLOW__LOGGING__LOGGING_LEVEL": "ERROR",
    }


def seed_airflow(env, airflow, settings, password, connection_probe):
    cli = [airflow, "-m", "airflow"]
    run([*cli, "db", "migrate"], settings)
    run([*cli, "users", "create", "--username", "b1-meta-lab", "--firstname", "Lab",
         "--lastname", "Operator", "--role", "Admin", "--email", "lab@example.invalid",
         "--password", password], settings)
    run([*cli, "connections", "add", "b1-meta-lab", "--conn-type", "generic",
         "--conn-password", connection_probe], settings)
    psql(env, "source", """
        INSERT INTO dag_bundle (name) VALUES ('dags-folder') ON CONFLICT DO NOTHING;
        INSERT INTO dag (dag_id, is_paused, is_stale, bundle_name, timetable_type,
                         max_active_tasks, max_consecutive_failed_dag_runs, has_task_concurrency_limits)
        SELECT dag_id, true, false, 'dags-folder', 'NullTimetable', 4, 0, false
        FROM (VALUES ('b1_control_history'), ('b1_settlement')) AS selected(dag_id);

        INSERT INTO dag_run (dag_id, run_id, run_type, run_after, logical_date, end_date, state)
        SELECT dag_id, 'manual__lab_' || n, 'manual', now(), now() + n * interval '1 minute',
               now() + n * interval '1 minute', 'success'
        FROM dag CROSS JOIN generate_series(1, 12) AS n;
        INSERT INTO task_instance (id, dag_id, task_id, run_id, map_index, try_number, pool, pool_slots, state)
        SELECT gen_random_uuid(), dag_id, 'lab_task', run_id, -1, 1, 'default_pool', 1, 'success'
        FROM dag_run;
    """)


def verify_airflow_api(base, airflow, env, password, probe, original_keys):
    assert env["AIRFLOW__API__SECRET_KEY"] != original_keys[0]
    assert env["AIRFLOW__API_AUTH__JWT_SECRET"] != original_keys[1]
    check_connection = """
import os
from airflow.models.connection import Connection
from airflow.utils.session import create_session
from cryptography.fernet import InvalidToken

expect_invalid = os.environ.get("LAB_EXPECT_INVALID_FERNET") == "1"
with create_session() as session:
    try:
        row = session.query(Connection).filter_by(conn_id="b1-meta-lab").one()
        value = row.get_password()
    except InvalidToken:
        assert expect_invalid
    else:
        assert not expect_invalid and value == os.environ["LAB_CONNECTION_PROBE"]
"""
    secret_env = {**env, "LAB_CONNECTION_PROBE": probe}
    run([airflow, "-c", check_connection], secret_env)
    run([airflow, "-c", check_connection],
        {**secret_env, "AIRFLOW__CORE__FERNET_KEY": Fernet.generate_key().decode(),
         "LAB_EXPECT_INVALID_FERNET": "1"})

    with socket.socket() as port_socket:
        port_socket.bind(("127.0.0.1", 0))
        port = port_socket.getsockname()[1]
    cli = [airflow, "-m", "airflow", "api-server", "--host", "127.0.0.1", "--port", str(port), "--workers", "1"]
    endpoint = f"http://127.0.0.1:{port}"
    with (base / "api-local.log").open("w", encoding="utf-8") as log:
        api = subprocess.Popen(cli, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            for _ in range(80):
                if api.poll() is not None:
                    raise AssertionError("isolated Airflow API process exited")
                try:
                    with urlopen(f"{endpoint}/api/v2/monitor/health", timeout=2) as response:
                        health = json.load(response)
                    break
                except URLError:
                    time.sleep(0.25)
            else:
                raise AssertionError("isolated Airflow API did not become ready")
            assert health["scheduler"]["latest_scheduler_heartbeat"] is None
            payload = json.dumps({"username": "b1-meta-lab", "password": password}).encode()
            request = Request(f"{endpoint}/auth/token", data=payload, headers={"Content-Type": "application/json"})
            with urlopen(request, timeout=10) as response:
                token = json.load(response)["access_token"]
            request = Request(
                f"{endpoint}/api/v2/dags/~/dagRuns?limit=50",
                headers={"Authorization": f"Bearer {token}"},
            )
            with urlopen(request, timeout=10) as response:
                runs = json.load(response)["dag_runs"]
            settlement_runs = [run for run in runs if run["dag_id"] == "b1_settlement"]
            assert len(runs) == 24 and len(settlement_runs) == 12
            assert all(run["state"] == "success" for run in runs)
        finally:
            api.terminate()
            api.wait(timeout=15)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("pg16", "pg17", "client", "airflow-python"):
        parser.add_argument(f"--{option}", type=lambda p: Path(p).absolute(), required=True)
    args = parser.parse_args()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PG", "AIRFLOW"))}
    env["PATH"] = f"{args.client}:{env.get('PATH', '')}"
    with TemporaryDirectory(prefix="b1-meta-", dir="/tmp") as temporary, ExitStack() as stack:
        base = Path(temporary)
        source = stack.enter_context(cluster(base, "source", 56161, args.pg16, env))
        target16 = stack.enter_context(cluster(base, "target16", 56162, args.pg16, env))
        target17 = stack.enter_context(cluster(base, "target17", 56171, args.pg17, env))
        services = base / "pg_service.conf"
        env["PGSERVICEFILE"] = str(services)
        services.write_text("\n".join(
            f"[{service}]\nhost={host}\nport={port}\ndbname={db}\nuser={DB_USER}\n"
            for service, (host, port), db in (
                ("source-admin", source, "postgres"), ("source", source, "source_meta"),
                ("target16-admin", target16, "postgres"), ("target16", target16, "restore_meta"),
                ("busy", target16, "busy_meta"),
                ("target17-admin", target17, "postgres"), ("target17", target17, "restore_meta"),
            )
        ), encoding="utf-8")
        for service, db in (("source-admin", "source_meta"), ("target16-admin", "restore_meta"),
                            ("target16-admin", "busy_meta"), ("target17-admin", "restore_meta")):
            psql(env, service, f"CREATE DATABASE {db}")
        psql(env, "busy", "CREATE TABLE sentinel(value integer)")

        fernet = Fernet.generate_key().decode()
        source_keys = secrets.token_hex(32), secrets.token_hex(32)
        password, connection_probe = secrets.token_urlsafe(20), secrets.token_urlsafe(20)
        origin_settings = airflow_env(base, env, source, "source_meta", fernet, source_keys)
        seed_airflow(env, args.airflow_python, origin_settings, password, connection_probe)
        print("PASS: Airflow 3.2.2 schema, FAB account and encrypted Connection fixture", flush=True)

        snapshot_command = ["psql", "-XqAt", "-f", TOOL / "source-snapshot.psql", "-f", "-"]
        exporter = subprocess.Popen(snapshot_command, cwd=base, env=connection(env, "source"),
                                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            assert select.select([exporter.stdout], [], [], 10)[0], "snapshot exporter did not respond"
            snapshot_id = exporter.stdout.readline().strip()
            assert SNAPSHOT.fullmatch(snapshot_id), snapshot_id
            psql(env, "source", """
                INSERT INTO dag_run (dag_id, run_id, run_type, run_after, logical_date, state)
                VALUES ('b1_settlement', 'added_after_snapshot', 'manual', now(), now(), 'running')
            """)
            origin_file = base / "airflow-meta-source.json"
            assert json.loads(origin_file.read_text())["dag_run_count"] == 24
            assert psql(env, "source", "SELECT count(*) FROM dag_run").strip() == "25"
            bundle = base / "bundle"
            run(["bash", TOOL / "dump-and-hash.sh", snapshot_id, bundle], connection(env, "source"))
        finally:
            exporter.communicate(input="ROLLBACK;\n", timeout=10)
        assert exporter.returncode == 0
        run(["bash", TOOL / "dump-and-hash.sh", snapshot_id, base / "expired"], connection(env, "source"), success=False)
        assert not (base / "expired" / "dump-manifest.json").exists()
        print("PASS: one snapshot under concurrent insert; expired snapshot rejected", flush=True)

        def restore(service, location, database="restore_meta", major="16", success=True, archive=bundle):
            host, port = location
            run(["bash", TOOL / "restore-isolated.sh", archive, host, str(port), database, major],
                connection(env, service), success=success)

        altered = base / "altered"
        shutil.copytree(bundle, altered)
        file = altered / "airflow-meta.dump"
        with file.open("r+b") as archive:
            value = archive.read(1)
            archive.seek(0)
            archive.write(bytes([value[0] ^ 1]))
        restore("target16", target16, success=False, archive=altered)
        restore("target16", (source[0], target16[1]), success=False)
        restore("target16", target16, database="wrong_name", success=False)
        restore("target16", (target16[0], source[1]), success=False)
        restore("target17", target17, success=False)
        restore("busy", target16, database="busy_meta", success=False)
        assert psql(env, "busy", "SELECT to_regclass('public.sentinel')").strip() == "sentinel"
        for service in ("target16", "target17"):
            assert psql(env, service, "SELECT to_regclass('public.dag_run') IS NULL").strip() == "t"
        print("PASS: tamper, wrong host/DB/port/PG major, nonempty target all refused", flush=True)

        started_at = str(int(time.time()))
        for service, location, major in (("target16", target16, "16"), ("target17", target17, "17")):
            restore(service, location, major=major)
            actual_file = base / f"{service}-restored.json"
            actual = evidence(env, service, actual_file)
            assert actual["dag_run_count"] == 24 and actual["task_instance_count"] == 24
            run([sys.executable, TOOL / "compare-evidence.py", origin_file, actual_file,
                 "--started-at", started_at, "--output", base / f"{service}-verdict.json"], env)
        print("PASS: PG16 and PG17 restore, 24 DAG runs and 24 task instances each verified", flush=True)

        psql(env, "target16", "UPDATE task_instance SET state='failed' WHERE dag_id='b1_settlement' AND run_id='manual__lab_1'")
        actual_file = base / "altered-history.json"
        evidence(env, "target16", actual_file)
        verdict_file = base / "altered-history-verdict.json"
        run([sys.executable, TOOL / "compare-evidence.py", origin_file, actual_file,
             "--started-at", started_at, "--output", verdict_file], env, success=False)
        verdict = json.loads(verdict_file.read_text())
        assert verdict["mismatched_fields"] == ["task_instance_sha256"], verdict
        print("PASS: older task change rejected despite identical row counts and latest run", flush=True)

        restored_keys = secrets.token_hex(32), secrets.token_hex(32)
        restored_settings = airflow_env(base, env, target16, "restore_meta", fernet, restored_keys)
        verify_airflow_api(base, args.airflow_python, restored_settings, password, connection_probe, source_keys)
        print("PASS: isolated API authentication and run listing, no scheduler; incorrect Fernet key rejected", flush=True)


if __name__ == "__main__":
    main()
