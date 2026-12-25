import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))
import receive_settlements as receiver


def identity(number):
    return f"sha256:{number:064x}"


class Settlements:
    def __init__(self, *rows):
        self.rows = {key: {"input_id": key} for key in rows}

    def execute(self, sql, args=None):
        if args:
            rows = [(self.rows[args[0]],)] if args[0] in self.rows else []
            return Result(rows)
        return Result([(identifier,) for identifier in sorted(self.rows)])


class Result(list):
    def fetchmany(self, count):
        return self[:count]


class SettlementReceiverTest(unittest.TestCase):
    def setUp(self):
        self.checkpoint = sqlite3.connect(":memory:")
        self.addCleanup(self.checkpoint.close)
        self.checkpoint.execute("CREATE TABLE delivered(input_id TEXT PRIMARY KEY)")
        self.catalog = []

    def deliver(self, row):
        self.catalog.append(row["input_id"])

    def test_bad_graph_does_not_stop_other_inputs(self):
        def deliver(row):
            if row["input_id"] == identity(1):
                raise AssertionError("Incorrect graph")
            self.deliver(row)

        self.assertFalse(receiver.reconcile(Settlements(*map(identity, (1, 2, 3))), self.checkpoint, deliver))
        self.assertEqual(self.catalog, [identity(2), identity(3)])

    def test_transient_failure_remains_retryable_and_success_is_deduplicated(self):
        db = Settlements(identity(1), identity(2))
        def unavailable_once(row):
            if row["input_id"] == identity(1):
                raise RuntimeError("Temporary catalog error")
            self.deliver(row)

        self.assertFalse(receiver.reconcile(db, self.checkpoint, unavailable_once))
        self.assertTrue(receiver.reconcile(db, self.checkpoint, self.deliver))
        self.assertTrue(receiver.reconcile(db, self.checkpoint, self.deliver))
        self.assertEqual(self.catalog, [identity(2), identity(1)])

    def test_six_notifications_do_not_register_twice(self):
        ids = list(map(identity, range(1, 7)))
        db = Settlements(*ids)
        for key in ids + ids + ["unrelated"]:
            receiver.register_candidate(db, self.checkpoint, self.deliver, key)
        self.assertEqual(self.catalog, ids)


@unittest.skipUnless(os.getenv("JAMMY_LINEAGE_TEST_POSTGRES_BIN"), "local PostgreSQL test binary not set")
class PostgresNotificationTest(unittest.TestCase):
    def test_notifications_and_reconnect_catch_up(self):
        binaries = Path(os.environ["JAMMY_LINEAGE_TEST_POSTGRES_BIN"])
        migration = Path(__file__).with_name("install-notification.sql").read_text().splitlines()
        sql = "\n".join(line for line in migration if not line.startswith("\\"))
        with TemporaryDirectory(prefix="b1-lineage-notify-", dir="/tmp") as temp:
            data = Path(temp) / "db"

            def command(name, *args):
                subprocess.run([binaries / name, *args], check=True, stdout=subprocess.DEVNULL)

            command("initdb", "-D", str(data), "--auth=trust", "--encoding=UTF8", "--no-locale", "-U", "postgres")
            command("pg_ctl", "-D", str(data), "-l", str(Path(temp) / "postgres.log"), "-w", "start",
                    "-o", f"-k {temp} -p 55349 -c listen_addresses=''")
            try:
                host = f"host={temp} port=55349 user=postgres"
                with psycopg.connect(host + " dbname=postgres", autocommit=True) as admin:
                    admin.execute("CREATE DATABASE jammy_analysis")
                with psycopg.connect(host + " dbname=jammy_analysis", autocommit=True) as writer:
                    writer.execute("CREATE SCHEMA settle_test")
                    writer.execute("""CREATE TABLE settle_test.b1_settlement_results (
                        input_id text PRIMARY KEY, instruction_id text, asset_id text,
                        valid_from timestamptz, valid_until timestamptz, supersedes_input_id text,
                        first_run_id text, decision text, created_at timestamptz DEFAULT now(), details jsonb)""")
                    writer.execute(sql)
                    self.verify_delivery(host + " dbname=jammy_analysis", writer)
            finally:
                command("pg_ctl", "-D", str(data), "-w", "stop", "-m", "fast")

    def verify_delivery(self, dsn, writer):
        catalog = []
        checkpoint = sqlite3.connect(":memory:")
        self.addCleanup(checkpoint.close)
        checkpoint.execute("CREATE TABLE delivered(input_id TEXT PRIMARY KEY)")

        def deliver(row):
            catalog.append(row["input_id"])

        def insert(key):
            writer.execute("INSERT INTO settle_test.b1_settlement_results (input_id) VALUES (%s)", (key,))

        keys = list(map(identity, range(1, 7)))
        with psycopg.connect(dsn, autocommit=True) as listener:
            listener.execute("LISTEN b1_settlement_lineage")
            with writer.transaction():
                for key in keys:
                    insert(key)
                self.assertEqual(list(listener.notifies(timeout=0.1)), [])
            notifications = list(listener.notifies(timeout=3, stop_after=len(keys)))
            self.assertEqual([notice.payload for notice in notifications], keys)
            for notice in notifications:
                receiver.register_candidate(listener, checkpoint, deliver, notice.payload)
        insert(identity(0))
        with psycopg.connect(dsn, autocommit=True) as listener:
            listener.execute("LISTEN b1_settlement_lineage")
            self.assertTrue(receiver.reconcile(listener, checkpoint, deliver))
            self.assertTrue(receiver.reconcile(listener, checkpoint, deliver))
        self.assertEqual(catalog, keys + [identity(0)])


if __name__ == "__main__":
    unittest.main()
