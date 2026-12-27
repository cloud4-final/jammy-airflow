"""Forward B1 failure events over the existing SSH management connection."""

import http.client
import json
from datetime import datetime
from pathlib import Path
import re


FETCH = """
SELECT run_id, task_id, try_number, error_code, settlement_id, occurred_at
FROM settle_test.b1_settlement_incident_outbox
WHERE (occurred_at, run_id, task_id, try_number) > (%s, %s, %s, %s)
  AND occurred_at < clock_timestamp() - interval '10 seconds'
ORDER BY occurred_at, run_id, task_id, try_number
LIMIT 50
"""
FIELDS = ("run_id", "task_id", "try_number", "error_code", "settlement_id", "occurred_at")


class IncidentRelay:
    def __init__(self, port, token_file):
        if not 1 <= port <= 65535:
            raise ValueError("Set the local SSH forwarding port")
        self.port = port
        self.token_file = Path(token_file)

    def send(self, row):
        with self.token_file.open("r", encoding="ascii") as file:
            token = file.read(257).strip()
        if not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token) or self.token_file.stat().st_mode & 0o077:
            raise ValueError("Use a private incident publisher credential file")
        event = dict(zip(FIELDS, row))
        event["occurred_at"] = row[-1].isoformat()
        bridge = http.client.HTTPConnection("127.0.0.1", self.port, timeout=4)
        try:
            bridge.request("POST", "/alerts", json.dumps(event).encode(), {
                "Content-Type": "application/vnd.jammy.b1-settlement-failure+json",
                "Authorization": "Bearer " + token,
            })
            with bridge.getresponse() as response:
                if response.status != 202:
                    raise OSError("Incident receiver did not accept the B1 event")
        finally:
            bridge.close()

    def flush(self, connection, checkpoint):
        with checkpoint:
            checkpoint.execute("CREATE TABLE IF NOT EXISTS incident_publisher (id INTEGER PRIMARY KEY, cursor TEXT)")
            saved = checkpoint.execute("SELECT cursor FROM incident_publisher WHERE id=1").fetchone()
        if saved is None:
            first = connection.execute("SELECT clock_timestamp() - interval '1 day'").fetchone()[0]
            after = (first, "", "", 0)
        else:
            stamp, *keys = json.loads(saved[0])
            after = (datetime.fromisoformat(stamp), *keys)
        for row in connection.execute(FETCH, after).fetchall():
            self.send(row)
            after = (row[-1].isoformat(), row[0], row[1], row[2])
            with checkpoint:
                checkpoint.execute("INSERT INTO incident_publisher VALUES (1, ?) "
                                   "ON CONFLICT (id) DO UPDATE SET cursor=excluded.cursor", (json.dumps(after),))
