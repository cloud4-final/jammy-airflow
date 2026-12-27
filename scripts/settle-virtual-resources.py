"""Read sealed Site A virtual ESS and datacenter readings and emit an operating report."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import math
import os
import re
from statistics import fmean
import sys

import boto3
from botocore.config import Config
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
import pyarrow as pa
import pyarrow.parquet as pq


TENANT = "tenant-demo"
ASSETS = {"ess": "ess-test-01", "datacenter": "dc-test-01"}
STEP = 15
SEAL_PATTERN = re.compile(r"_SEALED-(jammy-platform-ingest-a[12])-[-\w]+\.json")


def parse_time(value):
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise ValueError("metering and instruction timestamps require an offset")
    return parsed.astimezone(timezone.utc)


def digest(data):
    return sha256(data).hexdigest()


def ess_message():
    file = descriptor_pb2.FileDescriptorProto(name="jammy_virtual_ess_meter.proto", syntax="proto3")
    message = file.message_type.add(name="EssReading")
    message.field.add(name="soc_pct", number=3, type=descriptor_pb2.FieldDescriptorProto.TYPE_DOUBLE,
                      label=descriptor_pb2.FieldDescriptorProto.LABEL_OPTIONAL)
    pool = descriptor_pool.DescriptorPool()
    pool.Add(file)
    return message_factory.GetMessageClass(pool.FindMessageTypeByName("EssReading"))


class Archive:
    def __init__(self):
        self.bucket = os.environ["B1_GARAGE_BUCKET"]
        self.client = boto3.client(
            "s3", endpoint_url=os.environ["B1_GARAGE_ENDPOINT"], region_name=os.environ["B1_GARAGE_REGION"],
            config=Config(s3={"addressing_style": "path"}, max_pool_connections=8, connect_timeout=5,
                          read_timeout=15, retries={"total_max_attempts": 2}),
        )

    def read(self, key, limit):
        result = self.client.get_object(Bucket=self.bucket, Key=key)
        with result["Body"] as body:
            if result["ContentLength"] > limit:
                raise ValueError("Archive object exceeds the virtual report size limit")
            value = body.read(limit + 1)
        if len(value) != result["ContentLength"]:
            raise ValueError("Archive read was incomplete")
        return value

    def keys(self, prefix):
        listings = self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix)
        return sorted(entry["Key"] for page in listings for entry in page.get("Contents", ()))


def verified_rows(archive, pool, profile, start, end):
    global_id = ASSETS[profile]
    hour = start.replace(minute=0, second=0, microsecond=0)
    if end >= hour + timedelta(hours=1) or start < hour + timedelta(seconds=STEP):
        raise ValueError("Virtual trial must leave boundary samples and end inside one UTC hour")
    prefix = f"jammy-a/raw/profile={profile}/dt={hour:%Y-%m-%d}/hour={hour:%H}/"
    seals = archive.keys(prefix + "_SEALED")
    evidence, parsed = {}, []
    owners = set()
    for key in seals:
        match = SEAL_PATTERN.fullmatch(key.removeprefix(prefix))
        if not match:
            continue
        raw = archive.read(key, 4 * 1024 * 1024)
        seal = json.loads(raw)
        keys = seal["files"]
        if (not keys or len(set(keys)) != len(keys)
                or min(parse_time(seal["watermark"]), parse_time(seal["sealed_at"])) < hour + timedelta(hours=1)
                or any(not item.startswith(prefix) or "/" in item[len(prefix):] or not item.endswith(".parquet")
                       for item in keys)):
            raise ValueError("Invalid virtual archive seal")
        evidence[key] = digest(raw)
        owners.add(match[1])
        parsed.append((seal, keys))
    if owners != {"jammy-platform-ingest-a1", "jammy-platform-ingest-a2"}:
        raise ValueError("Both Site A archive lanes are required")

    def manifest(key):
        file = archive.read(key.removesuffix(".parquet") + ".manifest.json", 16384)
        doc = json.loads(file)
        if doc["schema_version"] != 1 or not isinstance(doc["rows"], int) or doc["rows"] < 1:
            raise ValueError("Invalid virtual archive manifest")
        return key, doc, digest(file)

    entries = dict((key, (doc, sha)) for key, doc, sha in pool.map(
        manifest, sorted({key for _, keys in parsed for key in keys})))
    if any(sum(entries[key][0]["rows"] for key in keys) != seal["rows"] for seal, keys in parsed):
        raise ValueError("Virtual archive seal row count differs")
    search_begin, search_end = start - timedelta(seconds=STEP), end + timedelta(seconds=STEP)

    def read_relevant(item):
        key, (doc, manifest_hash) = item
        if parse_time(doc["max_event_time"]) < search_begin or parse_time(doc["min_event_time"]) >= search_end:
            return key, None, ()
        raw = archive.read(key, 32 * 1024 * 1024)
        if digest(raw) != doc["sha256"]:
            raise ValueError("Virtual Parquet SHA-256 does not match its manifest")
        parquet = pq.ParquetFile(pa.BufferReader(raw))
        columns = ["event_id", "routing_key", "profile", "schema_version", "event_time", "primary_value", "payload"]
        if parquet.metadata.num_rows != doc["rows"]:
            raise ValueError("Virtual Parquet row count does not match its manifest")
        relevant = []
        for batch in parquet.iter_batches(columns=columns, batch_size=4096):
            for row in batch.to_pylist():
                stamp = parse_time(row["event_time"])
                if row["profile"] != profile or row["schema_version"] != 1 or not hour <= stamp < hour + timedelta(hours=1):
                    raise ValueError("Virtual reading differs from the sealed profile or interval")
                if row["routing_key"] == global_id and search_begin <= stamp < search_end:
                    relevant.append((row["event_id"], stamp, row["primary_value"], row["payload"]))
        return key, {"sha256": doc["sha256"], "manifest_sha256": manifest_hash}, relevant

    deduplicated, files = {}, {}
    for key, hashes, rows in pool.map(read_relevant, sorted(entries.items())):
        if hashes:
            files[key] = hashes
        for event_id, stamp, value, payload in rows:
            reading = stamp, value, payload
            if not event_id or deduplicated.setdefault(event_id, reading) != reading:
                raise ValueError("Conflicting copies of the same virtual metering event")
    ordered = sorted((stamp, event_id, value, payload) for event_id, (stamp, value, payload) in deduplicated.items())
    return ordered, evidence, files


def compute(profile, command, baselines, rows):
    start, end = parse_time(command["start"]), parse_time(command["end"])
    duration = (end - start).total_seconds()
    power = float(command["power_kw"])
    if (command["asset_id"] != ASSETS[profile] or command["tenant_id"] != TENANT or command["virtual"] is not True
            or not command.get("approval_id") or not command.get("ack_at")
            or not 0 < abs(power) <= 60 or duration <= 0 or duration > 600 or duration % STEP):
        raise ValueError("Invalid approved virtual dispatch receipt")
    ack = parse_time(command["ack_at"])
    if not ack <= start:
        raise ValueError("Virtual approval was recorded after its start")
    by_slot, duplicate_slots = {}, set()
    for stamp, event_id, value, payload in rows:
        if not start <= stamp < end:
            continue
        position = int((stamp - start).total_seconds() // STEP)
        if position in by_slot:
            duplicate_slots.add(position)
        by_slot[position] = event_id, value, payload
    expected = int(duration // STEP)
    missing = set(range(expected)) - by_slot.keys()
    values, bases = [], []
    for position, (event_id, value, _) in sorted(by_slot.items()):
        if not isinstance(value, (float, int)) or not math.isfinite(value):
            missing.add(position)
            continue
        if profile == "datacenter":
            base = baselines.get(event_id)
            if (not base or base["instruction_id"] != command["instruction_id"]
                    or not math.isfinite(base["base_kw"]) or base["base_kw"] < 0):
                missing.add(position)
                continue
            bases.append(base["base_kw"])
        values.append(value)
    reasons = []
    if missing:
        reasons.append("missing_samples_or_baselines")
    if duplicate_slots:
        reasons.append("ambiguous_sample_slots")
    if command.get("status") != "completed":
        reasons.append("missing_completion_receipt")
    first_soc = last_soc = None
    if profile == "ess":
        before = [row for row in rows if row[0] < start]
        after = [row for row in rows if row[0] >= end]
        if not before or not after:
            reasons.append("missing_soc_boundary")
        else:
            decode = ess_message()
            first_soc = decode.FromString(before[-1][3]).soc_pct
            last_soc = decode.FromString(after[0][3]).soc_pct
            if not 0 <= first_soc <= 100 or not 0 <= last_soc <= 100:
                raise ValueError("Invalid virtual ESS boundary SoC")
    observed_average = fmean(values) if values else None
    base_average = fmean(bases) if bases else None
    observed = energy = None
    decision = "held"
    if not reasons:
        observed = observed_average - base_average if profile == "datacenter" else observed_average
        achieved = observed if power > 0 else -observed
        energy = achieved * duration / 3600
        decision = "compliant" if achieved + 1e-9 >= abs(power) else "non_compliant"
    return {
        "virtual": True, "instruction_id": command["instruction_id"], "approval_id": command["approval_id"],
        "kind": "dc_workload" if profile == "datacenter" else "ess_discharge" if power > 0 else "ess_charge",
        "asset_id": command["asset_id"], "ack_at": command["ack_at"],
        "effective_start": start.isoformat(), "effective_end": end.isoformat(), "requested_kw": power,
        "observed_average_kw": observed_average, "baseline_kw": base_average, "observed_kw": observed,
        "energy_kwh": energy, "samples": len(values), "expected_samples": expected,
        "missing_slots": sorted(missing), "duplicate_slots": sorted(duplicate_slots),
        "initial_soc_pct": first_soc, "final_soc_pct": last_soc, "decision": decision, "hold_reasons": reasons,
    }


def main():
    bundle = json.load(sys.stdin)
    archive = Archive()
    results = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        for profile in ASSETS:
            command = bundle["receipts"][profile]
            start, end = parse_time(command["start"]), parse_time(command["end"])
            rows, seals, files = verified_rows(archive, pool, profile, start, end)
            result = compute(profile, command, bundle["datacenter_baselines"], rows)
            result["input"] = {"seals": seals, "files": files,
                               "receipts_sha256": digest(json.dumps(command, sort_keys=True).encode()),
                               "datacenter_baseline_sha256": digest(json.dumps(
                                   bundle["datacenter_baselines"], sort_keys=True).encode())
                               if profile == "datacenter" else None}
            results.append(result)
    print(json.dumps({"tenant_id": TENANT, "report": {"schema_version": 1, "sample_only": True,
                      "virtual_only": True, "operating_results": results}},
                     ensure_ascii=False, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()
