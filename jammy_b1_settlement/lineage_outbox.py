"""Store OpenLineage settlement events on a durable volume before delivery."""

from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import NAMESPACE_URL, uuid5


SCHEMA = """CREATE TABLE IF NOT EXISTS outbox (
    id TEXT PRIMARY KEY,
    payload TEXT NOT NULL,
    queued_at INTEGER NOT NULL,
    sent INTEGER NOT NULL DEFAULT 0,
    tried_at REAL NOT NULL DEFAULT 0
)"""


def enabled_path():
    value = os.environ.get("B1_LINEAGE_OUTBOX")
    if not value:
        return None
    path = Path(value)
    if not path.is_absolute() or not path.parent.is_dir():
        raise ValueError("B1_LINEAGE_OUTBOX must name a database in the mounted persistent directory")
    return path


def _has_tried_at(db):
    return "tried_at" in {row[1] for row in db.execute("PRAGMA table_info(outbox)")}


def connect(path):
    db = sqlite3.connect(path, timeout=3)
    db.execute(SCHEMA)
    if not _has_tried_at(db):
        try:
            # Take the write lock before re-checking: another process may be migrating too.
            db.execute("BEGIN IMMEDIATE")
            with db:
                if not _has_tried_at(db):
                    db.execute("ALTER TABLE outbox ADD COLUMN tried_at REAL NOT NULL DEFAULT 0")
        except BaseException:
            db.close()
            raise
    return db


def enqueue(path, result):
    destinations = {
        "garage": os.environ["B1_LINEAGE_GARAGE_NAMESPACE"],
        "aws": os.environ["B1_LINEAGE_AWS_NAMESPACE"],
        "database": os.environ["B1_LINEAGE_POSTGRES_NAMESPACE"],
        "output": os.environ["B1_LINEAGE_OUTPUT_NAME"],
    }
    details = result["details"]["inputs"]
    files = details["seal_sha256"] | details["parquet_sha256"]
    if details.get("supplement"):
        supplement = details["supplement"]
        files[supplement["key"]] = supplement["sha256"]
    inputs = []
    for key, checksum in sorted(files.items()):
        name = key.removeprefix("jammy-meter/")
        if name.startswith(("jammy-b/", "jammy-a/")):
            namespace = destinations["aws" if name.startswith("jammy-b/") else "garage"]
        else:
            raise ValueError("archive source outside the configured lineage namespaces")
        inputs.append({"namespace": namespace, "name": name,
                       "facets": {"version": {"_producer": PRODUCER,
                                              "_schemaURL": VERSION_SCHEMA,
                                              "datasetVersion": checksum}}})
    if not inputs:
        raise ValueError("no verified input objects for settlement lineage")

    identifier = str(uuid5(NAMESPACE_URL, "jammy:b1_settlement:" + result["input_id"]))
    event = {
        "eventType": "COMPLETE",
        "eventTime": datetime.now(timezone.utc).isoformat(),
        "run": {"runId": identifier},
        "job": {"namespace": "jammy-airflow", "name": "b1_settlement"},
        "inputs": inputs,
        "outputs": [{"namespace": destinations["database"], "name": destinations["output"]}],
        "producer": PRODUCER,
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/definitions/RunEvent",
    }
    with closing(connect(path)) as db, db:
        return db.execute("INSERT OR IGNORE INTO outbox (id, payload, queued_at) VALUES (?, ?, ?)",
                          (identifier, json.dumps(event, sort_keys=True), int(time.time()))).rowcount


PRODUCER = "https://github.com/cloud4-final/jammy-airflow"
VERSION_SCHEMA = "https://openlineage.io/spec/facets/1-0-0/DatasetVersionDatasetFacet.json"
DELIVERY_SECONDS = 20
REQUEST_SECONDS = 5
MAX_EVENTS_PER_RUN = 20
ITEM_REJECTION_CODES = {400, 404, 409, 422}


def flush(path, send):
    """Deliver a bounded batch as the single scheduled writer."""
    deadline = time.monotonic() + DELIVERY_SECONDS
    sent, rejected = 0, 0
    with closing(connect(path)) as db:
        # Keep the transaction out of catalog I/O so settlements can enqueue meanwhile.
        rows = db.execute(
            "SELECT id, payload FROM outbox WHERE sent=0 ORDER BY tried_at,queued_at,id LIMIT ?",
            (MAX_EVENTS_PER_RUN,),
        ).fetchall()
        for identifier, payload in rows:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            with db:
                db.execute("UPDATE outbox SET tried_at=? WHERE id=?", (time.time(), identifier))
            try:
                reply = send(json.loads(payload), timeout=min(REQUEST_SECONDS, remaining))
            except HTTPError as error:
                if error.code not in ITEM_REJECTION_CODES:
                    raise
                rejected += 1
                continue
            if (reply.get("status") != "success" or reply.get("unresolvedDatasets") != []
                    or reply.get("unresolvedJobs") != []):
                rejected += 1
                continue
            with db:
                db.execute("UPDATE outbox SET sent=1 WHERE id=?", (identifier,))
            sent += 1
    if rejected:
        raise ValueError(f"OpenMetadata has {rejected} unresolved or rejected lineage events")
    return sent


def pending(path):
    with closing(connect(path)) as db:
        count, earliest = db.execute("SELECT count(*), min(queued_at) FROM outbox WHERE sent=0").fetchone()
        return count, max(0, int(time.time()) - earliest) if earliest is not None else 0


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def send_to_catalog(event, *, timeout):
    base = os.environ["B1_LINEAGE_CATALOG_URL"]
    url = urlsplit(base)
    if url.scheme != "https" or not url.hostname or url.username or url.password or url.query or url.fragment:
        raise ValueError("B1_LINEAGE_CATALOG_URL must be an HTTPS catalog API base URL")
    token = os.environ["B1_LINEAGE_CATALOG_TOKEN"]
    request = Request(base.rstrip("/") + "/openlineage/lineage", data=json.dumps(event).encode(),
                      headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
                      method="POST")
    with build_opener(NoRedirect).open(request, timeout=timeout) as response:
        return json.loads(response.read(1048576))
