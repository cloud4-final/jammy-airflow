"""Write or verify the size and SHA-256 of a linked Airflow metadata archive."""

import argparse
import hashlib
import json
import re
from pathlib import Path


ARCHIVE = "airflow-meta.dump"
MANIFEST = "dump-manifest.json"


def measure(path):
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
            size += len(chunk)
    return {"bytes": size, "sha256": digest.hexdigest()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--create", metavar="PG_DUMP_VERSION")
    args = parser.parse_args()
    manifest = args.directory / MANIFEST

    try:
        actual = measure(args.directory / ARCHIVE)
        if args.create is not None:
            if actual["bytes"] == 0 or not re.fullmatch(r"pg_dump \(PostgreSQL\) [\w. +()-]+", args.create):
                raise ValueError("invalid archive size or pg_dump version")
            with manifest.open("x", encoding="utf-8") as output:
                json.dump({"format_version": 1, "file": ARCHIVE, "pg_dump": args.create, **actual}, output)
                output.write("\n")
            return

        expected = json.loads(manifest.read_text(encoding="utf-8"))
        if (
            not isinstance(expected, dict)
            or expected.get("format_version") != 1
            or expected.get("file") != ARCHIVE
            or type(expected.get("bytes")) is not int
            or expected["bytes"] <= 0
            or any(expected.get(field) != value for field, value in actual.items())
        ):
            raise ValueError("archive size or SHA-256 does not match the manifest")
    except (OSError, ValueError):
        parser.exit(1, "Archive verification failed. Check the archive and its trusted manifest.\n")

    print(f"Archive verified: {actual['bytes']} bytes, SHA-256 {actual['sha256']}")


if __name__ == "__main__":
    main()
