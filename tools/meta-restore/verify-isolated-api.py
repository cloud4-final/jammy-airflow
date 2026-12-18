"""Verify the approved restored Airflow API and combine its evidence with the restore verdict."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
from urllib.error import HTTPError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import build_opener, HTTPRedirectHandler, ProxyHandler, Request


TASK_FIELDS = ("task_id", "map_index", "state", "try_number")
EXPECTED_DAGS = {"b1_control_history", "b1_settlement"}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def timestamp(value):
    parsed = datetime.fromisoformat(value.removesuffix("Z") + "+00:00" if value.endswith("Z") else value)
    if parsed.utcoffset() is None:
        raise ValueError("expected a timestamp with timezone")
    return parsed


def image_digest(image_id):
    found = re.search(r"(?:^|@|://)(sha256:[a-f0-9]{64})\Z", image_id)
    return found.group(1) if found else None


def api_client(endpoint):
    opener = build_opener(ProxyHandler({}), NoRedirect())

    def request(path, *, token=None, credentials=None):
        headers = {"Accept": "application/json"}
        if credentials is not None:
            headers["Content-Type"] = "application/json"
        if token:
            headers["Authorization"] = f"Bearer {token}"
        payload = None if credentials is None else json.dumps(credentials).encode()
        with opener.open(Request(endpoint + path, data=payload, headers=headers), timeout=10) as response:
            return json.load(response)

    return request


def matches_tasks(fetch, path, token, expected):
    def fields(row):
        return tuple(row[key] for key in TASK_FIELDS)

    observed = []
    while len(observed) < len(expected):
        params = urlencode({"limit": 100, "offset": len(observed), "order_by": "id"})
        page = fetch(f"{path}/taskInstances?{params}", token=token)
        if page["total_entries"] != len(expected) or not page["task_instances"]:
            return False
        observed.extend(fields(row) for row in page["task_instances"])
    return sorted(observed, key=lambda row: row[:2]) == sorted(map(fields, expected), key=lambda row: row[:2])


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("restore_verdict", type=Path)
    parser.add_argument("--api-url", required=True)
    parser.add_argument("--username", required=True)
    parser.add_argument("--source-image-id", required=True)
    parser.add_argument("--restored-image-id", required=True)
    parser.add_argument("--scheduler-pods", required=True, type=int)
    parser.add_argument("--dag-processor-pods", required=True, type=int)
    parser.add_argument("--triggerer-pods", required=True, type=int)
    parser.add_argument("--output", type=Path, default=Path("api-verdict.json"))
    args = parser.parse_args()
    endpoint = urlsplit(args.api_url)
    if (
        not endpoint.hostname or endpoint.username or endpoint.password or endpoint.query or endpoint.fragment
        or endpoint.path not in ("", "/")
        or (endpoint.scheme != "https" and
            (endpoint.scheme != "http" or endpoint.hostname not in ("127.0.0.1", "::1", "localhost")))
    ):
        parser.error("use an approved HTTPS API origin or a local loopback tunnel")
    password = os.environ.get("AIRFLOW_META_VERIFY_PASSWORD")
    if not password:
        parser.error("set AIRFLOW_META_VERIFY_PASSWORD in the verification process environment")

    checks = dict.fromkeys(("restore_evidence", "image_digest", "login", "runs", "tasks", "scheduler"), False)
    pod_counts = {
        "scheduler": args.scheduler_pods, "dag_processor": args.dag_processor_pods, "triggerer": args.triggerer_pods,
    }
    original_image = image_digest(args.source_image_id)
    restored_image = image_digest(args.restored_image_id)
    checks["image_digest"] = original_image is not None and original_image == restored_image
    error_stage = "restore evidence"
    before = after = None
    http_status = None
    snapshot_id = dump_hash = None
    try:
        raw = args.source.read_bytes()
        source = json.loads(raw)
        restore = json.loads(args.restore_verdict.read_bytes())
        snapshot_id, dump_hash = source["snapshot_id"], restore["dump_sha256"]
        snapshot_start = timestamp(source["snapshot_started_at"])
        runs = source["runs"]
        checks["restore_evidence"] = (
            source["ready"] is True and restore["passed"] is True
            and restore["source_evidence_sha256"] == hashlib.sha256(raw).hexdigest()
            and restore["snapshot_id"] == snapshot_id
            and len(runs) == len(EXPECTED_DAGS)
            and {run["dag_id"] for run in runs} == EXPECTED_DAGS
            and all(run["run_id"] and run["tasks"] for run in runs)
        )
        error_stage = "prerequisites"
        if checks["restore_evidence"] and checks["image_digest"] and all(count == 0 for count in pod_counts.values()):
            fetch = api_client(args.api_url.rstrip("/"))
            error_stage = "scheduler before verification"
            before = fetch("/api/v2/monitor/health")["scheduler"]["latest_scheduler_heartbeat"]
            error_stage = "login"
            token = fetch("/auth/token", credentials={"username": args.username, "password": password})["access_token"]
            checks["login"] = isinstance(token, str) and bool(token)
            if not checks["login"]:
                raise ValueError("missing session token")
            error_stage = "run and task history"
            run_checks = []
            task_checks = []
            for run in runs:
                dag_id, run_id = (quote(run[key], safe="") for key in ("dag_id", "run_id"))
                path = f"/api/v2/dags/{dag_id}/dagRuns/{run_id}"
                observed = fetch(path, token=token)
                run_checks.append(
                    (observed["dag_id"], observed["dag_run_id"], observed["state"])
                    == (run["dag_id"], run["run_id"], run["state"])
                )
                task_checks.append(matches_tasks(fetch, path, token, run["tasks"]))
            checks["runs"], checks["tasks"] = all(run_checks), all(task_checks)
            error_stage = "scheduler after verification"
            after = fetch("/api/v2/monitor/health")["scheduler"]["latest_scheduler_heartbeat"]
            checks["scheduler"] = (before is None and after is None) or (
                before is not None and after is not None and timestamp(before) == timestamp(after) <= snapshot_start
            )
            error_stage = None
    except HTTPError as error:
        http_status = error.code
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        pass  # Keep server responses, tokens and credentials out of the verdict.

    passed = all(checks.values())
    result = {
        "passed": passed, "checks": checks, "error_stage": error_stage, "http_status": http_status,
        "snapshot_id": snapshot_id, "dump_sha256": dump_hash,
        "source_image_digest": original_image, "restored_image_digest": restored_image,
        "pod_counts": pod_counts, "scheduler_heartbeat_before": before, "scheduler_heartbeat_after": after,
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }
    try:
        with args.output.open("x", encoding="utf-8") as output:
            json.dump(result, output, indent=2)
            output.write("\n")
    except OSError:
        parser.exit(2, "Could not write a new private API verdict.\n")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
