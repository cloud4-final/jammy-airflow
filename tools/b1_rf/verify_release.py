"""Verify a pinned AWS RF artifact before importing it on B1."""

import argparse
import gzip
from hashlib import sha256
import json
from math import isfinite
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile

from forest import predict_forest


SHA256 = re.compile(r"[0-9a-f]{64}")
RELEASE = re.compile(r"rf-[0-9]{8}T[0-9]{6}Z")
MAX_COMPRESSED = 16 * 1024**2
MAX_EXPANDED = 80 * 1024**2


def qualified_bundle(content, expected_digest):
    if not 0 < len(content) <= MAX_COMPRESSED or sha256(content).hexdigest() != expected_digest:
        raise ValueError("Model bundle size or SHA-256 differs from the deployment pin")
    from io import BytesIO

    with gzip.GzipFile(fileobj=BytesIO(content)) as compressed:
        unpacked = compressed.read(MAX_EXPANDED + 1)
    if len(unpacked) > MAX_EXPANDED:
        raise ValueError("Model bundle exceeded the expansion limit")
    bundle = json.loads(unpacked)
    if bundle["lag_hours"] != 2 or set(bundle["models"]) != {"rf_1m", "rf_3m"} or len(bundle["rows"]) != 51:
        raise ValueError("Model bundle is incompatible with the B1 forecast")
    for features, capacity in bundle["rows"]:
        if len(features) != 34 or not all(map(isfinite, features)) or not isfinite(capacity) or capacity <= 0:
            raise ValueError("Model qualification inputs are invalid")
    for model in bundle["models"].values():
        if len(model["trees"]) != 100 or len(model["expected_kw"]) != 51:
            raise ValueError("Model qualification has the wrong number of trees or results")
        for left, right, features, thresholds, outputs in model["trees"]:
            count = len(left)
            if not 0 < count <= 8191 or any(len(values) != count for values in (right, features, thresholds, outputs)):
                raise ValueError("Model tree arrays are inconsistent")
            for index, feature in enumerate(features):
                leaf = left[index] == right[index] == -1
                valid_branch = (index < left[index] < count and index < right[index] < count
                                and 0 <= feature < 34)
                if not (leaf or valid_branch) or not isfinite(thresholds[index]) or not isfinite(outputs[index]):
                    raise ValueError("Model tree contains an invalid branch or value")
        result = predict_forest(model["trees"], bundle["rows"])
        if any(not isfinite(expected) or abs(actual - expected) > 1e-8
               for actual, expected in zip(result, model["expected_kw"])):
            raise ValueError("B1 CPU predictions differ from the AWS qualification run")
    return bundle["input_sha256"]


def stage(source, destination, release_id, expected_digest):
    if not RELEASE.fullmatch(release_id) or not SHA256.fullmatch(expected_digest):
        raise ValueError("Use a versioned release ID and a pinned SHA-256")
    with source.open("rb") as stream:
        content = stream.read(MAX_COMPRESSED + 1)
    input_digest = qualified_bundle(content, expected_digest)
    target = destination / (release_id + ".json.gz")
    if target.is_file():
        if sha256(target.read_bytes()).hexdigest() != expected_digest:
            raise ValueError("The release ID already refers to a different artifact")
        return {"status": "present", "file": target.name, "sha256": expected_digest, "input_sha256": input_digest}
    with NamedTemporaryFile(dir=destination, prefix=".forest-", delete=False) as stream:
        temporary = Path(stream.name)
        stream.write(content)
    try:
        temporary.chmod(0o644)
        try:
            os.link(temporary, target)
        except FileExistsError:
            if sha256(target.read_bytes()).hexdigest() != expected_digest:
                raise ValueError("Another import published a different artifact at the same release")
    finally:
        temporary.unlink(missing_ok=True)
    return {"status": "staged", "file": target.name, "sha256": expected_digest, "input_sha256": input_digest}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("directory", type=Path)
    parser.add_argument("release_id")
    parser.add_argument("sha256")
    args = parser.parse_args()
    print(json.dumps(stage(args.source, args.directory, args.release_id, args.sha256), sort_keys=True))
