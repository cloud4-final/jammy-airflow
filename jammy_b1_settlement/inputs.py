"""Read the team archive and control event contracts without modifying either source."""

import asyncio
from collections import defaultdict
from datetime import timedelta
import json
import os
import re
from urllib.parse import urlsplit

from jammy_b1_settlement.settlement import Blocked, Retryable, archive_hour, kw, nonempty, sha256, timestamp


MAX_JSON_BYTES = 4 * 1024 * 1024
MAX_PARQUET_BYTES = 128 * 1024 * 1024
B_ARCHIVE_PREFIXES = ("jammy-b/raw/", "jammy-meter/jammy-b/raw/")


def json_object(raw, code):
    try:
        parsed = json.loads(raw)
        if not isinstance(parsed, dict):
            raise ValueError("expected a JSON object")
        return parsed
    except (UnicodeError, ValueError) as error:
        raise Blocked(code, f"Invalid JSON object: {error}") from None


def required_env(name):
    value = os.environ.get(name)
    if not value:
        raise Blocked("missing_connection", f"Configure {name} for the Airflow task")
    return value


def garage_reader():
    import boto3
    from botocore.config import Config
    from botocore.exceptions import (
        BotoCoreError, ClientError, ConnectionError, HTTPClientError, IncompleteReadError, SSLError,
    )

    endpoint = required_env("B1_GARAGE_ENDPOINT")
    bucket = os.environ.get("B1_GARAGE_BUCKET", "jammy-meter")
    try:
        parsed = urlsplit(endpoint)
        if parsed.scheme != "https" or not parsed.hostname:
            raise ValueError("Garage endpoint requires HTTPS")
        client = boto3.client(
            "s3", endpoint_url=endpoint, region_name=os.environ.get("B1_GARAGE_REGION", "garage"),
            config=Config(
                s3={"addressing_style": "path"},
                connect_timeout=5, read_timeout=15, retries={"total_max_attempts": 1},
            ),
        )
    except (BotoCoreError, ValueError):
        raise Blocked("garage_configuration", "Could not configure the Garage client") from None

    def read(key, limit):
        try:
            reply = client.get_object(Bucket=bucket, Key=key)
            with reply["Body"] as body:
                if reply["ContentLength"] > limit:
                    raise Blocked("garage_object_too_large", "Object exceeds the single-hour trial size limit")
                raw = body.read(limit + 1)
                if len(raw) != reply["ContentLength"]:
                    raise Retryable("garage_incomplete_read", "Garage response ended before the complete object was read")
                return raw
        except ClientError as error:
            status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            code = error.response.get("Error", {}).get("Code")
            if status == 404 and code != "NoSuchBucket":
                raise Retryable("garage_object_unavailable", f"Sealed input is not available: {key}") from None
            if status in (408, 429) or (type(status) is int and status >= 500):
                raise Retryable("garage_unavailable", f"Garage could not serve the input (HTTP {status})") from None
            raise Blocked("garage_access_rejected", f"Garage rejected the read (HTTP {status})") from None
        except SSLError:
            raise Blocked("garage_tls_error", "Garage TLS failed; check the endpoint and CA bundle") from None
        except (ConnectionError, HTTPClientError, IncompleteReadError):
            raise Retryable("garage_unavailable", "Temporary error reading from Garage") from None
        except BotoCoreError:
            raise Blocked("garage_configuration", "Garage credentials or client configuration could not be used") from None

    return read


def early_b_closure(seal_key, seal, sealed_at, watermark):
    closure = seal.get("closure")
    filename = seal_key.rsplit("/", 1)[-1]
    if (
        not seal_key.startswith(B_ARCHIVE_PREFIXES)
        or not re.fullmatch(r"_SEALED-[^/]+\.json", filename)
        or not isinstance(closure, dict)
        or closure.get("reason") != "ingest_stopped"
        or closure.get("stream") != "raw-b"
    ):
        raise ValueError("seal predates the end of the chosen hour without a B ingest closure")
    nonempty(closure["failback_id"])
    if (
        any(type(closure[field]) is not int or closure[field] <= 0
            for field in ("lease_epoch", "stream_last_seq", "first_seq", "final_seq", "rows"))
        or not closure["first_seq"] <= closure["final_seq"] <= closure["stream_last_seq"]
        or closure["rows"] != seal["rows"]
        or not re.fullmatch(r"[a-f0-9]{64}", nonempty(closure["event_ids_sha256"]))
        or not watermark <= timestamp(closure["ingest_gone_at"]) <= sealed_at
    ):
        raise ValueError("B closure time, row count, stream or sequence evidence is inconsistent")
    files = closure["verified_files"]
    if not isinstance(files, list):
        raise ValueError("B closure must list its verified files")
    verified = {}
    for entry in files:
        if not isinstance(entry, dict):
            raise ValueError("B closure file reference must be an object")
        key = nonempty(entry["key"])
        if key in verified or type(entry["rows"]) is not int or entry["rows"] <= 0:
            raise ValueError("B closure has a duplicate or invalid file reference")
        verified[key] = entry
    return closure, filename[len("_SEALED-"):-len(".json")], verified


def verify_b_file(key, owner, manifest, entry):
    first, last = manifest["first_seq"], manifest["last_seq"]
    if (
        manifest["source"] != "jetstream" or manifest["stream"] != "raw-b"
        or type(first) is not int or type(last) is not int or not 0 < first <= last
        or key.rsplit("/", 1)[-1] != f"{owner}-{first}-{last}.parquet"
        or entry["rows"] != manifest["rows"] or entry["sha256"] != manifest["sha256"]
    ):
        raise ValueError("B closure file metadata differs from its manifest")
    return first, last


def sealed_metering(request, read):
    """Verify the seal, object manifests, SHA-256 and Parquet rows before comparison."""
    import pyarrow as pa
    import pyarrow.parquet as parquet

    def read_limited(key, limit):
        raw = read(key, limit)
        if len(raw) > limit:
            raise Blocked("garage_object_too_large", f"Object exceeds the trial size limit: {key}")
        return raw

    def object_manifest(key):
        manifest_key = key.removesuffix(".parquet") + ".manifest.json"
        raw = read_limited(manifest_key, MAX_JSON_BYTES)
        manifest = json_object(raw, "invalid_object_manifest")
        digest = manifest["sha256"]
        if (
            type(manifest["manifest_version"]) is not int or manifest["manifest_version"] != 1
            or type(manifest["schema_version"]) is not int or manifest["schema_version"] != 1
            or manifest["source"] not in ("jetstream", "direct-db")
            or type(manifest["rows"]) is not int or manifest["rows"] <= 0
            or not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest)
        ):
            raise ValueError("invalid object manifest version, source, row count or hash")
        return manifest, sha256(raw)

    required_columns = {
        "event_id": pa.string(),
        "routing_key": pa.string(),
        "profile": pa.string(),
        "schema_version": pa.int32(),
        "event_time": pa.timestamp("ms", tz="UTC"),
        "primary_value": pa.float64(),
    }
    seal_hashes = {}
    manifests = {}
    readings = {}
    by_time = {}
    totals = defaultdict(int)
    late_keys = set()
    closures = {}
    closed_file_owner = {}
    event_ids = defaultdict(list)
    latest_event = {}
    new_samples = 0
    try:
        for seal_key in request.seal_keys:
            raw = read_limited(seal_key, MAX_JSON_BYTES)
            seal_hashes[seal_key] = sha256(raw)
            seal = json_object(raw, "invalid_seal")
            seal_end = archive_hour(seal_key) + timedelta(hours=1)
            sealed_at, watermark = timestamp(seal["sealed_at"]), timestamp(seal["watermark"])
            keys = seal["files"]
            if not isinstance(keys, list) or not keys or type(seal["rows"]) is not int or seal["rows"] < 0:
                raise ValueError("seal must enumerate files and a nonnegative row count")
            early = min(sealed_at, watermark) < seal_end
            ranges = []
            if early:
                closure, owner, verified = early_b_closure(seal_key, seal, sealed_at, watermark)
            prefix = seal_key.rsplit("/", 1)[0]
            filenames = set()
            for key in keys:
                folder, separator, name = nonempty(key).rpartition("/")
                if (
                    not separator or folder != prefix or not name.endswith(".parquet")
                    or name in filenames
                ):
                    raise ValueError("seal contains a repeated key or a file outside its UTC hour")
                filenames.add(name)
                if key not in manifests:
                    manifests[key] = object_manifest(key)
                if early:
                    if key not in verified or key in closed_file_owner:
                        raise ValueError("B closure is missing a file or shares it with another closure")
                    ranges.append(verify_b_file(key, owner, manifests[key][0], verified[key]))
                    closed_file_owner[key] = seal_key
                totals[seal_key] += manifests[key][0]["rows"]
            if totals[seal_key] != seal["rows"]:
                raise ValueError("seal row count differs from the sum of the object manifests")
            if early:
                if (
                    len(verified) != len(keys)
                    or min(first for first, _ in ranges) != closure["first_seq"]
                    or max(last for _, last in ranges) != closure["final_seq"]
                ):
                    raise ValueError("B closure file set or sequence bounds differ")
                closures[seal_key] = (closure, owner, watermark)

        if request.supplement is not None:
            supplement_key, supplement_hash = request.supplement
            raw = read_limited(supplement_key, MAX_JSON_BYTES)
            if sha256(raw) != supplement_hash:
                raise Blocked("supplement_hash_mismatch", "Supplement differs from the selected version")
            supplement = json_object(raw, "invalid_supplement")
            entries = supplement["files"]
            if (
                type(supplement["version"]) is not int or supplement["version"] != 1
                or timestamp(supplement["hour"]) != archive_hour(supplement_key, late=True)
                or supplement["asset_id"] != request.asset_id
                or supplement["base_seals"] != seal_hashes or not isinstance(entries, list) or not entries
            ):
                raise Blocked("invalid_supplement", "Supplement must match the selected asset, hour and original seals")
            prefix = supplement_key.rsplit("/", 1)[0]
            for entry in entries:
                key = nonempty(entry["key"])
                folder, _, name = key.rpartition("/")
                if folder != prefix or not name.endswith(".parquet") or key in late_keys:
                    raise Blocked("invalid_supplement", "Supplement files must be unique and in its raw-late hour")
                manifest, manifest_hash = object_manifest(key)
                if entry["sha256"] != manifest["sha256"] or entry["manifest_sha256"] != manifest_hash:
                    raise Blocked("supplement_file_changed", f"Supplement file or manifest differs from the list: {key}")
                manifests[key] = (manifest, manifest_hash)
                late_keys.add(key)

        files = {}
        for key in sorted(manifests, key=lambda key: (key in late_keys, key)):
            file_hour = archive_hour(key, late=key in late_keys)
            file_end = file_hour + timedelta(hours=1)
            manifest, manifest_hash = manifests[key]
            content = read_limited(key, MAX_PARQUET_BYTES)
            digest = sha256(content)
            if digest != manifest["sha256"]:
                raise Blocked("sha256_mismatch", f"SHA-256 does not match the object manifest: {key}")
            files[key] = {"sha256": digest, "manifest_sha256": manifest_hash, "rows": manifest["rows"]}
            closed_seal = closed_file_owner.get(key)
            columns = {**required_columns, "ingest_id": pa.string()} if closed_seal else required_columns
            with parquet.ParquetFile(pa.BufferReader(content)) as table:
                if table.metadata.num_rows != manifest["rows"] or any(
                    table.schema_arrow.get_field_index(name) < 0
                    or table.schema_arrow.field(name).type != expected_type
                    for name, expected_type in columns.items()
                ):
                    raise ValueError("Parquet row count or column types differ from the contract")
                first = last = None
                for batch in table.iter_batches(batch_size=4096, columns=list(columns)):
                    for row in batch.to_pylist():
                        instant = timestamp(row["event_time"])
                        first = min(first, instant) if first else instant
                        last = max(last, instant) if last else instant
                        if (
                            row["profile"] != "solar" or row["schema_version"] != manifest["schema_version"]
                            or not file_hour <= instant < file_end
                        ):
                            raise ValueError("Parquet contains a row outside its declared version, profile or hour")
                        if closed_seal:
                            identifier = nonempty(row["event_id"])
                            if row["ingest_id"] != closures[closed_seal][1] or "\n" in identifier or "\r" in identifier:
                                raise ValueError("B closure contains an invalid event ID or ingest owner")
                            event_ids[closed_seal].append(identifier.encode("utf-8"))
                        if row["routing_key"] == request.asset_id:
                            event_id = nonempty(row["event_id"])
                            sample = (instant, kw(row["primary_value"]))
                            if readings.setdefault(event_id, sample) != sample:
                                raise ValueError("conflicting copies of the same metering event")
                            if key in late_keys and instant not in by_time:
                                new_samples += 1
                            if by_time.setdefault(instant, sample[1]) != sample[1]:
                                raise ValueError("conflicting metering values at the same timestamp")
                if first != timestamp(manifest["min_event_time"]) or last != timestamp(manifest["max_event_time"]):
                    raise ValueError("Parquet event times differ from the object manifest")
                if closed_seal:
                    latest_event[closed_seal] = max(last, latest_event.get(closed_seal, last))

        for seal_key, (closure, _, watermark) in closures.items():
            ids = event_ids[seal_key]
            if (
                len(ids) != closure["rows"] or len(set(ids)) != len(ids)
                or latest_event.get(seal_key) != watermark
                or sha256(b"\n".join(sorted(ids)) + b"\n") != closure["event_ids_sha256"]
            ):
                raise ValueError("B closure event IDs or newest event time differ from the Parquet rows")
        if late_keys and not new_samples:
            raise Blocked("supplement_no_new_metering", "Supplement has no new sample for the selected asset")
        return list(by_time.items()), seal_hashes, files
    except (KeyError, TypeError, ValueError, ArithmeticError, OSError, OverflowError) as error:
        raise Blocked("invalid_archive", f"Invalid sealed archive input: {error}") from None


async def _read_history(url, refs, domain=None):
    import nats
    from nats import errors as nats_errors
    from nats.js import errors as jetstream_errors

    errors = []

    async def record_connection_error(error):
        errors.append(error)

    try:
        client = await nats.connect(
            servers=[url], connect_timeout=5, max_reconnect_attempts=1,
            reconnect_time_wait=0.25, allow_reconnect=False, error_cb=record_connection_error,
        )
    except (nats_errors.Error, OSError) as error:
        if any(
            fragment in str(cause).lower()
            for cause in [error, *errors]
            for fragment in ("authorization", "authentication", "permissions", "certificate")
        ):
            raise Blocked("jetstream_access_rejected", "Check the JetStream read credentials and TLS") from None
        raise Retryable("jetstream_unavailable", "Could not connect to B1 JetStream") from None

    try:
        jetstream = client.jetstream(timeout=8, domain=domain)
        return [
            json_object((await jetstream.get_msg(stream, seq=seq)).data, "invalid_control_history")
            for stream, seq in refs
        ]
    except jetstream_errors.NotFoundError:
        raise Retryable("control_history_unavailable", "A requested stream or sequence is unavailable in B1") from None
    except jetstream_errors.APIError as error:
        if error.code in (408, 429, 500, 502, 503, 504):
            raise Retryable("jetstream_unavailable", "B1 JetStream could not serve the request") from None
        raise Blocked("jetstream_read_rejected", "B1 JetStream rejected the stream message lookup") from None
    except (nats_errors.Error, OSError):
        if any("permissions" in str(error).lower() for error in errors):
            raise Blocked("jetstream_access_rejected", "The JetStream account cannot read the selected messages") from None
        raise Retryable("jetstream_unavailable", "Temporary error reading B1 JetStream") from None
    finally:
        await client.close()


def read_history(refs):
    url = required_env("B1_JETSTREAM_URL")
    try:
        parsed = urlsplit(url)
        if parsed.scheme not in {"nats", "tls"} or not parsed.hostname:
            raise ValueError("JetStream URL needs a scheme and host")
    except ValueError:
        raise Blocked("jetstream_configuration", "Use a nats:// or tls:// JetStream connection URL") from None
    return asyncio.run(_read_history(url, refs, os.environ.get("B1_JETSTREAM_DOMAIN") or None))
