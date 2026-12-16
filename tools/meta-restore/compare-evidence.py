"""Compare Airflow metadata evidence without logging database records."""

import argparse
import json
import os
import time
from pathlib import Path


REQUIRED_FIELDS = {
    "format_version", "ready", "alembic_versions", "runs",
    "dag_run_count", "task_instance_count", "dag_run_sha256", "task_instance_sha256",
}


def read_evidence(path):
    with path.open(encoding="utf-8") as source:
        evidence = json.load(source)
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
    parser.add_argument("--started-at", type=int, required=True, help="Unix seconds from the observer at restore start")
    parser.add_argument("--output", type=Path, default=Path("restore-verdict.json"))
    args = parser.parse_args()
    elapsed = time.time() - args.started_at
    if args.started_at <= 0 or elapsed < 0:
        parser.error("restore start must be a Unix timestamp in the past")

    try:
        source, restored = read_evidence(args.source), read_evidence(args.restored)
        mismatched = sorted(
            key for key in source.keys() | restored.keys()
            if key not in source or key not in restored or source[key] != restored[key]
        )
        passed = source["ready"] and restored["ready"] and not mismatched
        result = {
            "passed": passed,
            "source_ready": source["ready"],
            "restored_ready": restored["ready"],
            "mismatched_fields": mismatched,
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
