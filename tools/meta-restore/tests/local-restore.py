"""End-to-end check with synthetic Airflow records and isolated PostgreSQL 16/17."""

import argparse
from contextlib import ExitStack, contextmanager
import hashlib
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
from urllib.request import urlopen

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


@contextmanager
def source_snapshot(cwd, env):
    command = ["psql", "-XqAt", "-f", TOOL / "source-snapshot.psql", "-f", "-"]
    exporter = subprocess.Popen(command, cwd=cwd, env=connection(env, "source"),
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        assert select.select([exporter.stdout], [], [], 10)[0], "snapshot exporter did not respond"
        snapshot_id = exporter.stdout.readline().strip()
        assert SNAPSHOT.fullmatch(snapshot_id), snapshot_id
        yield snapshot_id
    finally:
        exporter.communicate(input="ROLLBACK;\n", timeout=10)
    assert exporter.returncode == 0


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
        CREATE ROLE lab_source_policy_role;
        CREATE TABLE public.lab_policy_probe (value integer);
        ALTER TABLE public.lab_policy_probe ENABLE ROW LEVEL SECURITY;
        CREATE POLICY lab_policy ON public.lab_policy_probe TO lab_source_policy_role USING (true);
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
        INSERT INTO task_instance (id, dag_id, task_id, run_id, map_index, try_number, pool, pool_slots, state)
        SELECT gen_random_uuid(), 'b1_settlement', 'lab_mapped', 'manual__lab_12', n, 1, 'default_pool', 1, 'success'
        FROM generate_series(0, 100) AS n;
        INSERT INTO job (job_type, state, latest_heartbeat) VALUES ('SchedulerJob', 'success', now() - interval '1 hour');
    """)
    # The task-list API looks up the persisted DAG version for the run.
    fixture = Path(settings["AIRFLOW_HOME"]) / "serialize-fixture.py"
    fixture.write_text("""
from airflow.models.serialized_dag import SerializedDagModel
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG
from airflow.utils.session import create_session

with create_session() as session:
    for dag_id in ("b1_control_history", "b1_settlement"):
        with DAG(dag_id=dag_id, schedule=None) as dag:
            EmptyOperator(task_id="lab_task")
            if dag_id == "b1_settlement":
                EmptyOperator(task_id="lab_mapped")
        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag)), "dags-folder", session=session
        )
""", encoding="utf-8")
    run([airflow, fixture], settings)


def verify_airflow_api(base, airflow, env, password, probe, original_keys, origin_file, verdict, changed):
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
            assert health["scheduler"]["latest_scheduler_heartbeat"] is not None
            image_id = f"sha256:{'a' * 64}"

            def verify(label, *, login=password, restored_image=image_id, success=False):
                output = base / f"api-{label}.json"
                completed = subprocess.run([sys.executable, TOOL / "verify-isolated-api.py", origin_file, verdict,
                     "--api-url", endpoint, "--username", "b1-meta-lab",
                     "--source-image-id", image_id, "--restored-image-id", restored_image,
                     "--scheduler-pods", "0", "--dag-processor-pods", "0", "--triggerer-pods", "0",
                     "--output", output],
                    env={**env, "AIRFLOW_META_VERIFY_PASSWORD": login}, capture_output=True, timeout=90)
                result = json.loads(output.read_text())
                assert (completed.returncode == 0) == success and result["passed"] is success, result
                assert password not in output.read_text()
                return result["checks"]

            assert all(verify("correct", success=True).values())
            assert not verify("wrong-image", restored_image=f"sha256:{'b' * 64}")["image_digest"]
            assert not verify("wrong-password", login="synthetic-wrong-password")["login"]
            changed("UPDATE dag_run SET state='failed' WHERE dag_id='b1_settlement' AND run_id='manual__lab_12'")
            assert not verify("changed-run")["runs"]
            changed("UPDATE dag_run SET state='success' WHERE dag_id='b1_settlement' AND run_id='manual__lab_12'")
            changed("UPDATE task_instance SET state='failed' WHERE task_id='lab_mapped' AND map_index=100")
            assert not verify("changed-mapped-task")["tasks"]
            changed("UPDATE task_instance SET state='success' WHERE task_id='lab_mapped' AND map_index=100")
            changed("UPDATE job SET latest_heartbeat=clock_timestamp() WHERE job_type='SchedulerJob'")
            assert not verify("new-heartbeat")["scheduler"]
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

        with source_snapshot(base, env) as snapshot_id:
            psql(env, "source", """
                INSERT INTO dag_run (dag_id, run_id, run_type, run_after, logical_date, state)
                VALUES ('b1_settlement', 'added_after_snapshot', 'manual', now(), now(), 'running')
            """)
            origin_file = base / "airflow-meta-source.json"
            assert json.loads(origin_file.read_text())["dag_run_count"] == 24
            assert psql(env, "source", "SELECT count(*) FROM dag_run").strip() == "25"
            bundle = base / "bundle"
            run(["bash", TOOL / "dump-and-hash.sh", snapshot_id, bundle, origin_file], connection(env, "source"))
        second = base / "second"
        second.mkdir()
        with source_snapshot(second, env) as other_snapshot_id:
            assert snapshot_id != other_snapshot_id
            second_origin = second / "airflow-meta-source.json"
            second_bundle = second / "bundle"
            run(["bash", TOOL / "dump-and-hash.sh", other_snapshot_id, second_bundle, second_origin],
                connection(env, "source"))
            run(["bash", TOOL / "dump-and-hash.sh", other_snapshot_id, second / "mixed", origin_file],
                connection(env, "source"), success=False)
        trusted = base / "trusted-source-manifest.json"
        shutil.copyfile(bundle / "dump-manifest.json", trusted)
        run(["bash", TOOL / "dump-and-hash.sh", snapshot_id, base / "expired", origin_file],
            connection(env, "source"), success=False)
        assert not (base / "expired" / "dump-manifest.json").exists()
        print("PASS: one snapshot under concurrent insert; expired snapshot rejected", flush=True)

        def restore(service, location, database="restore_meta", major="16", success=True, archive=bundle,
                    verification=None, manifest=trusted, expected_error=None):
            host, port = location
            command = ["bash", TOOL / "restore-isolated.sh", archive, host, str(port), database, major,
                       "--trusted-manifest", manifest, "--log-dir", base,
                       "--transfer", "s3" if verification else "direct"]
            if verification:
                command.extend(["--s3-verdict", verification])
            result = subprocess.run(command, env=connection(env, service), text=True, capture_output=True, timeout=120)
            assert (result.returncode == 0) == success, result.stderr
            if expected_error:
                assert expected_error in result.stderr, result.stderr
                log = Path(result.stderr.split("Private log: ", 1)[1].strip())
                assert log.stat().st_mode & 0o777 == 0o600
                return log.read_text()
            if success:
                receipt = Path(result.stdout.split("Restore receipt: ", 1)[1].strip())
                assert (receipt.parent / "restore.log").stat().st_mode & 0o777 == 0o600
                return receipt

        altered = base / "altered"
        shutil.copytree(bundle, altered)
        file = altered / "airflow-meta.dump"
        with file.open("r+b") as archive:
            value = archive.read(1)
            archive.seek(0)
            archive.write(bytes([value[0] ^ 1]))
        wrong_manifest = json.loads(trusted.read_text())
        wrong_manifest["sha256"] = hashlib.sha256(file.read_bytes()).hexdigest()
        (altered / "dump-manifest.json").write_text(json.dumps(wrong_manifest))
        restore("target16", target16, success=False, archive=altered)
        restore("target16", target16, success=False, archive=altered, manifest=altered / "dump-manifest.json")
        restore("target16", target16, success=False, archive=second_bundle)
        run(["bash", TOOL / "restore-isolated.sh", bundle, target16[0], str(target16[1]), "restore_meta"],
            connection(env, "target16"), success=False)
        upload, download = base / "upload.json", base / "download.json"
        upload.write_text(json.dumps({"VersionId": "synthetic-source-version"}))
        download.write_text(json.dumps({"VersionId": "synthetic-source-version", "ContentLength": file.stat().st_size}))
        response = run([sys.executable, TOOL / "verify-metadata-copy.py", trusted, upload, download,
                        bundle / "airflow-meta.dump"], env)
        s3_verdict = base / "s3-verdict.json"
        s3_verdict.write_text(response)
        wrong_s3_verdict = base / "wrong-s3-verdict.json"
        wrong_s3_verdict.write_text(json.dumps({**json.loads(response), "downloaded_sha256": "f" * 64}))
        restore("target16", target16, success=False, verification=wrong_s3_verdict)
        run(["bash", TOOL / "restore-isolated.sh", bundle, target16[0], str(target16[1]), "restore_meta",
             "--trusted-manifest", trusted, "--log-dir", base, "--transfer", "s3"],
            connection(env, "target16"), success=False)
        wrong_target = restore("target16", (source[0], target16[1]), success=False,
                               expected_error="target connection or guard failed")
        assert "target does not match the approved empty test database" in wrong_target
        restore("target16", target16, database="wrong_name", success=False)
        restore("target16", (target16[0], source[1]), success=False)
        restore("target17", target17, success=False)
        restore("busy", target16, database="busy_meta", success=False, expected_error="target connection or guard failed")
        assert psql(env, "busy", "SELECT to_regclass('public.sentinel')").strip() == "sentinel"
        sql_error = restore("target16", target16, success=False, expected_error="SQL failed after target approval")
        assert 'role "lab_source_policy_role" does not exist' in sql_error
        for service in ("target16", "target17"):
            assert psql(env, service, "SELECT to_regclass('public.dag_run') IS NULL AND "
                        "to_regclass('public.lab_policy_probe') IS NULL").strip() == "t"
            psql(env, service, "CREATE ROLE lab_source_policy_role")
        print("PASS: tamper, cross-round copy, target guard and transactional rollback for a missing role", flush=True)

        started_at = str(int(time.time()))
        receipts = {}
        for service, location, major in (("target16", target16, "16"), ("target17", target17, "17")):
            receipt = restore(service, location, major=major, verification=s3_verdict if major == "16" else None)
            receipts[service] = receipt
            actual_file = base / f"{service}-restored.json"
            actual = evidence(env, service, actual_file)
            assert actual["dag_run_count"] == 24 and actual["task_instance_count"] == 125
            run([sys.executable, TOOL / "compare-evidence.py", origin_file, actual_file,
                 "--trusted-manifest", trusted, "--restore-receipt", receipt,
                 "--started-at", started_at, "--output", base / f"{service}-verdict.json"], env)
        print("PASS: PG16 and PG17 restore, 24 DAG runs and 125 task instances each verified", flush=True)

        wrong_trusted = base / "other-trusted.json"
        shutil.copyfile(second_bundle / "dump-manifest.json", wrong_trusted)
        for serial, (source, manifest) in enumerate(((second_origin, trusted), (origin_file, wrong_trusted),
                                                     (second_origin, wrong_trusted))):
            output = base / f"mixed-{serial}.json"
            run([sys.executable, TOOL / "compare-evidence.py", source, base / "target16-restored.json",
                 "--trusted-manifest", manifest, "--restore-receipt", receipts["target16"],
                 "--started-at", started_at, "--output", output], env, success=False)
            assert json.loads(output.read_text())["mismatched_fields"]

        psql(env, "target16", "UPDATE task_instance SET state='failed' WHERE dag_id='b1_settlement' AND run_id='manual__lab_1'")
        actual_file = base / "altered-history.json"
        evidence(env, "target16", actual_file)
        verdict_file = base / "altered-history-verdict.json"
        run([sys.executable, TOOL / "compare-evidence.py", origin_file, actual_file,
             "--trusted-manifest", trusted, "--restore-receipt", receipts["target16"],
             "--started-at", started_at, "--output", verdict_file], env, success=False)
        verdict = json.loads(verdict_file.read_text())
        assert verdict["mismatched_fields"] == ["task_instance_sha256"], verdict
        print("PASS: older task change rejected despite identical row counts and latest run", flush=True)

        restored_keys = secrets.token_hex(32), secrets.token_hex(32)
        restored_settings = airflow_env(base, env, target16, "restore_meta", fernet, restored_keys)
        verify_airflow_api(base, args.airflow_python, restored_settings, password, connection_probe,
                           source_keys, origin_file, base / "target16-verdict.json",
                           lambda statement: psql(env, "target16", statement))
        print("PASS: API auth, paginated history, old heartbeat and wrong image, login, run, task and heartbeat checks", flush=True)


if __name__ == "__main__":
    main()
