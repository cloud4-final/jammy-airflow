"""Compare Airflow metadata evidence without logging database records."""

import argparse
import hashlib
import json
import os
import re
import time
from datetime import datetime
from pathlib import Path


REQUIRED_FIELDS = {
    "format_version", "ready", "alembic_versions", "runs",
    "dag_run_count", "task_instance_count", "dag_run_sha256", "task_instance_sha256",
}
SNAPSHOT_FIELDS = {"snapshot_id", "snapshot_started_at"}


def read_evidence(raw):
    evidence = json.loads(raw)
    if (
        not isinstance(evidence, dict)
        or not REQUIRED_FIELDS.issubset(evidence)
        or evidence["format_version"] != 2
        or type(evidence["ready"]) is not bool
    ):
        raise ValueError("unexpected evidence schema")
    return evidence


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("restored", type=Path)
    parser.add_argument("--trusted-manifest", type=Path, required=True)
    parser.add_argument("--restore-receipt", type=Path, required=True)
    parser.add_argument("--started-at", type=int, required=True, help="Unix seconds from the observer at restore start")
    parser.add_argument("--output", type=Path, default=Path("restore-verdict.json"))
    args = parser.parse_args()
    elapsed = time.time() - args.started_at
    if args.started_at <= 0 or elapsed < 0:
        parser.error("restore start must be a Unix timestamp in the past")

    try:
        source_raw = args.source.read_bytes()
        source, restored = read_evidence(source_raw), read_evidence(args.restored.read_bytes())
        manifest_raw = args.trusted_manifest.read_bytes()
        manifest_digest = hashlib.sha256(manifest_raw).hexdigest()
        manifest = json.loads(manifest_raw)
        if not isinstance(manifest, dict) or manifest.get("format_version") != 2:
            raise ValueError("expected an original version-2 manifest")
        receipt = json.loads(args.restore_receipt.read_bytes())
        if not isinstance(receipt, dict):
            raise ValueError("expected an isolated restore receipt")
        source_digest = hashlib.sha256(source_raw).hexdigest()
        snapshot_id = source.get("snapshot_id")
        snapshot_started_at = source.get("snapshot_started_at")
        dump_digest = manifest.get("sha256")
        binding_checks = {
            "snapshot_id": bool(
                isinstance(snapshot_id, str) and re.fullmatch(r"[\dA-Fa-f]+-[\dA-Fa-f]+-\d+", snapshot_id)
                and snapshot_id == manifest.get("snapshot_id")
            ),
            "snapshot_started_at": isinstance(snapshot_started_at, str) and snapshot_started_at.endswith("Z"),
            "source_evidence_sha256": source_digest == manifest.get("source_evidence_sha256"),
            "dump_sha256": bool(isinstance(dump_digest, str) and re.fullmatch(r"[0-9a-f]{64}", dump_digest)),
            "restore_receipt": receipt.get("manifest_sha256") == manifest_digest
            and receipt.get("snapshot_id") == manifest.get("snapshot_id")
            and receipt.get("dump_sha256") == dump_digest,
        }
        if binding_checks["snapshot_started_at"]:
            try:
                datetime.fromisoformat(snapshot_started_at.removesuffix("Z") + "+00:00")
            except ValueError:
                binding_checks["snapshot_started_at"] = False
        mismatched = sorted(
            key for key in (source.keys() - SNAPSHOT_FIELDS) | restored.keys()
            if key not in source or key not in restored or source[key] != restored[key]
        )
        mismatched.extend(key for key, matched in binding_checks.items() if not matched)
        mismatched.extend(key for key in SNAPSHOT_FIELDS & restored.keys() if key not in mismatched)
        mismatched.sort()
        passed = source["ready"] and restored["ready"] and not mismatched
        result = {
            "passed": passed,
            "source_ready": source["ready"],
            "restored_ready": restored["ready"],
            "mismatched_fields": mismatched,
            "snapshot_id": snapshot_id,
            "snapshot_started_at": snapshot_started_at,
            "source_evidence_sha256": source_digest,
            "manifest_sha256": manifest_digest,
            "dump_sha256": dump_digest,
            "elapsed_seconds": round(elapsed, 3),
        }
        with args.output.open("x", encoding="utf-8") as output:
            json.dump(result, output, indent=2)
            output.write("\n")
    except (OSError, ValueError):
        parser.exit(2, "Unable to compare evidence or write a new verdict file.\n")

    raise SystemExit(0 if passed else 1)


if __name__ == "__main__":
    main()
