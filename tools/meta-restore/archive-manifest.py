"""Write or verify the size and SHA-256 of a linked Airflow metadata archive."""

import argparse
import hashlib
import json
import os
import re
from pathlib import Path


ARCHIVE = "airflow-meta.dump"
MANIFEST = "dump-manifest.json"
SNAPSHOT = r"[0-9A-Fa-f]+-[0-9A-Fa-f]+-[0-9]+"


def read_object(path):
    raw = path.read_bytes()
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("expected JSON object")
    return value, hashlib.sha256(raw).hexdigest()


def measure(path):
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
            size += len(chunk)
    return {"bytes": size, "sha256": digest.hexdigest()}


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--create", metavar="PG_DUMP_VERSION")
    parser.add_argument("--snapshot-id")
    parser.add_argument("--source-evidence", type=Path)
    parser.add_argument("--trusted-manifest", type=Path)
    parser.add_argument("--s3-verdict", type=Path)
    args = parser.parse_args()
    if args.create is not None:
        if not args.source_evidence or not re.fullmatch(SNAPSHOT, args.snapshot_id or ""):
            parser.error("--create requires --snapshot-id and --source-evidence")
        if args.trusted_manifest or args.s3_verdict:
            parser.error("--create does not accept verification inputs")
    elif not args.trusted_manifest:
        parser.error("verification requires --trusted-manifest")

    try:
        actual = measure(args.directory / ARCHIVE)
        if args.create is not None:
            if actual["bytes"] == 0 or not re.fullmatch(r"pg_dump \(PostgreSQL\) [\w. +()-]+", args.create):
                raise ValueError("invalid archive size or pg_dump version")
            evidence, evidence_hash = read_object(args.source_evidence)
            if (
                evidence.get("format_version") != 2 or evidence.get("ready") is not True
                or evidence.get("snapshot_id") != args.snapshot_id
                or not isinstance(evidence.get("snapshot_started_at"), str)
            ):
                raise ValueError("source evidence does not belong to the requested snapshot")
            with (args.directory / MANIFEST).open("x", encoding="utf-8") as output:
                json.dump({
                    "format_version": 2, "file": ARCHIVE, "pg_dump": args.create,
                    "snapshot_id": args.snapshot_id,
                    "source_evidence_sha256": evidence_hash, **actual,
                }, output)
                output.write("\n")
            return

        bundled_manifest = args.directory / MANIFEST
        if bundled_manifest.exists() and args.trusted_manifest.samefile(bundled_manifest):
            raise ValueError("trusted manifest must come from outside the received bundle")
        expected, manifest_hash = read_object(args.trusted_manifest)
        if (
            expected.get("format_version") != 2
            or expected.get("file") != ARCHIVE
            or type(expected.get("bytes")) is not int
            or expected["bytes"] <= 0
            or not re.fullmatch(SNAPSHOT, str(expected.get("snapshot_id")))
            or not re.fullmatch(r"[0-9a-f]{64}", str(expected.get("source_evidence_sha256")))
            or any(expected.get(field) != value for field, value in actual.items())
        ):
            raise ValueError("archive size or SHA-256 does not match the manifest")
        if args.s3_verdict:
            verdict, _ = read_object(args.s3_verdict)
            version = verdict.get("downloaded_version_id")
            if (
                verdict.get("passed") is not True
                or verdict.get("manifest_sha256") != manifest_hash
                or not isinstance(version, str) or not version.strip() or version.strip() == "null"
                or version != verdict.get("requested_version_id")
                or verdict.get("downloaded_sha256") != actual["sha256"]
                or verdict.get("downloaded_bytes") != actual["bytes"]
            ):
                raise ValueError("S3 verification result does not match the trusted manifest and restore copy")
    except OSError:
        parser.exit(1, "Archive verification failed. Check the files and their permissions.\n")
    except (ValueError, TypeError) as error:
        parser.exit(1, f"Archive verification failed: {error}\n")

    print(f"Archive verified: {actual['bytes']} bytes, SHA-256 {actual['sha256']}")


if __name__ == "__main__":
    main()
