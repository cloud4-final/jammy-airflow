"""Compare a versioned S3 download with the receipt and trusted source manifest."""

import argparse
import hashlib
import json
import re
from pathlib import Path


def read_object(path):
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError("expected a JSON object")
    return value


def explicit_version(receipt):
    version = receipt.get("VersionId")
    if not isinstance(version, str) or not version.strip() or version.strip() == "null":
        raise ValueError("S3 receipt has no explicit object version")
    return version


def measure_archive(path):
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as archive:
        for chunk in iter(lambda: archive.read(1024 * 1024), b""):
            digest.update(chunk)
            size += len(chunk)
    return size, digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source_manifest", type=Path, help="manifest kept from the original dump")
    parser.add_argument("upload_receipt", type=Path, help="S3 put-object JSON response")
    parser.add_argument("download_receipt", type=Path, help="S3 get-object JSON response")
    parser.add_argument("downloaded_dump", type=Path)
    args = parser.parse_args()

    try:
        manifest_raw = args.source_manifest.read_bytes()
        manifest = json.loads(manifest_raw)
        if not isinstance(manifest, dict):
            raise ValueError("expected source manifest object")
        format_version = manifest.get("format_version")
        expected_size = manifest.get("bytes")
        expected_hash = manifest.get("sha256")
        if (
            type(format_version) is not int or format_version not in (1, 2)
            or manifest.get("file") != "airflow-meta.dump"
            or type(expected_size) is not int
            or expected_size <= 0
            or not isinstance(expected_hash, str)
            or not re.fullmatch(r"[0-9a-f]{64}", expected_hash)
        ):
            raise ValueError("invalid source manifest")
        if format_version == 2 and (
            not re.fullmatch(r"[0-9A-Fa-f]+-[0-9A-Fa-f]+-[0-9]+", str(manifest.get("snapshot_id")))
            or not re.fullmatch(r"[0-9a-f]{64}", str(manifest.get("source_evidence_sha256")))
        ):
            raise ValueError("missing original snapshot or source evidence digest")
        expected_version = explicit_version(read_object(args.upload_receipt))
        received = read_object(args.download_receipt)
        actual_version = explicit_version(received)
        reported_size = received.get("ContentLength")
        if type(reported_size) is not int or reported_size <= 0:
            raise ValueError("invalid S3 content length")
        actual_size, actual_hash = measure_archive(args.downloaded_dump)
    except (OSError, ValueError) as error:
        parser.exit(2, f"Cannot verify backup copy: {error}\n")

    checks = {
        "version_matches_upload": actual_version == expected_version,
        "length_matches_source": reported_size == expected_size == actual_size,
        "sha256_matches_source": actual_hash == expected_hash,
    }
    passed = all(checks.values())
    print(json.dumps({
        "passed": passed,
        "manifest_sha256": hashlib.sha256(manifest_raw).hexdigest(),
        "requested_version_id": expected_version,
        "downloaded_version_id": actual_version,
        "downloaded_bytes": actual_size,
        "downloaded_sha256": actual_hash,
        "checks": checks,
    }, indent=2))
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
