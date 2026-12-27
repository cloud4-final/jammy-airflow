"""Discover completed virtual instructions and settle them after the meter archives close."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
import re
from subprocess import DEVNULL, CalledProcessError, TimeoutExpired, run

from jammy_b1_settlement.settlement import Blocked, Retryable
from jammy_b1_settlement.virtual_metering import (
    ASSETS, METER_IDS, TENANT, archive_hours, compute, digest, parse_time, validated_window, verified_rows,
)


MAX_DOCUMENT = 262144
MAX_EXPORT_BYTES = 4 * 1024 * 1024
LOOKBACK = timedelta(days=2)
KEY_PREFIX = f"virtual-settlement/v1/{TENANT}/"
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}")
HOUR = timedelta(hours=1)


def canonical_bytes(document):
    return (json.dumps(document, sort_keys=True, allow_nan=False) + "\n").encode()


def document_key(profile, receipt):
    identifier = receipt["instruction_id"]
    if profile not in ASSETS or not isinstance(identifier, str) or not IDENTIFIER.fullmatch(identifier):
        raise ValueError("Invalid virtual settlement instruction key")
    return f'{KEY_PREFIX}{parse_time(receipt["end"]):%Y-%m-%d}/{profile}/{identifier}.json'


def import_completed_receipts(archive, ssh_config):
    try:
        response = run(["ssh", "-F", ssh_config, "-T", "jammy-virtual-receipts"],
                       stdin=DEVNULL, capture_output=True, timeout=45, check=True)
    except (OSError, CalledProcessError, TimeoutExpired):
        raise Retryable("virtual_receipt_source_unavailable", "The read-only receipt source did not respond") from None
    if len(response.stdout) > MAX_EXPORT_BYTES:
        raise Blocked("virtual_receipt_export_size", "Receipt export exceeds the size limit")
    try:
        documents = json.loads(response.stdout)
        if not isinstance(documents, dict):
            raise ValueError("Expected receipt map")
        existing = set(archive.keys(KEY_PREFIX))
        saved = 0
        for key, document in documents.items():
            profile, receipt = document["profile"], document["receipt"]
            if document_key(profile, receipt) != key or type(document["schema_version"]) is not int:
                raise ValueError("Receipt key does not match its evidence")
            if document["schema_version"] != 1 or receipt["status"] != "completed" or not receipt.get("finished_at"):
                raise ValueError("Receipt is not a completed virtual dispatch")
            validated_window(profile, receipt)
            if key in existing:
                continue
            data = canonical_bytes(document)
            if len(data) > MAX_DOCUMENT:
                raise ValueError("Receipt exceeds the size limit")
            saved += archive.put_once(key, data)
        return saved
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError) as error:
        raise Blocked("invalid_virtual_receipt_export", f"Invalid receipt export: {type(error).__name__}") from None


def reconcile_completed(receipts, metering, reports, observe, now=None):
    now = now or datetime.now(timezone.utc)
    with ThreadPoolExecutor(max_workers=6) as pool:
        existing = set(reports.keys(KEY_PREFIX))
        for key in receipts.keys(KEY_PREFIX):
            if key in existing or not key.endswith(".json"):
                continue
            try:
                raw = receipts.read(key, MAX_DOCUMENT)
                document = json.loads(raw)
                profile, receipt = document["profile"], document["receipt"]
                if type(document.get("schema_version")) is not int or document["schema_version"] != 1:
                    raise ValueError("Invalid virtual settlement input version")
                if document_key(profile, receipt) != key:
                    raise ValueError("The receipt does not match the archive key")
                start, end, _, _ = validated_window(profile, receipt)
                if end > now or receipt["status"] != "completed" or not receipt.get("finished_at"):
                    observe(key, "waiting_for_instruction_completion")
                    continue
                if parse_time(receipt["finished_at"]) < end:
                    raise ValueError("Virtual command completion predates the end of its window")
                if now < archive_hours(profile, start, end)[-1] + HOUR:
                    observe(key, "waiting_for_archive_hour")
                    continue
                rows, seals, files = verified_rows(metering, pool, profile, start, end)
                result = compute(profile, receipt, document["datacenter_baselines"], rows)
                if result["decision"] == "held":
                    observe(key, ",".join(result["hold_reasons"]))
                    continue
                result["meter_id"] = METER_IDS[profile]
                result["input"] = {"receipt_sha256": digest(raw), "seals": seals, "files": files}
                saved = reports.put_once(key, canonical_bytes({
                    "tenant_id": TENANT, "schema_version": 1, "virtual_only": True, "operating_result": result,
                }))
                observe(key, "saved" if saved else "existing_result")
            except Retryable as error:
                observe(key, error.code)
            except (Blocked, KeyError, TypeError, ValueError, AttributeError, OverflowError) as error:
                observe(key, f"blocked_{type(error).__name__}")
