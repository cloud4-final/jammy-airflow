"""Reconcile one solar asset and one instruction using consecutive sealed UTC hours."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import re


MAX_METERING_GAP_TOLERANCE_MS = 500
METERING_GAP_POLICY_VERSION = 1


class SettlementError(Exception):
    def __init__(self, code, reason):
        self.code = code
        super().__init__(reason)


class Blocked(SettlementError):
    """Invalid input or configuration that needs a correction."""


class Retryable(SettlementError):
    """A dependency can become ready without changing the input."""


def timestamp(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("timestamp must include a time zone")
    return value.astimezone(timezone.utc)


def utc(value):
    return timestamp(value).isoformat().replace("+00:00", "Z")


def nonempty(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("a nonempty string is required")
    return value


def kw(value):
    number = Decimal(str(value))
    if not number.is_finite() or number < 0:
        raise ValueError("power and reduction must be finite and nonnegative")
    return number


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def input_version(value):
    if value is not None and (
        not isinstance(value, str) or not re.fullmatch(r"sha256:[a-f0-9]{64}", value)
    ):
        raise ValueError("input version must have the form sha256:<64 hex characters>")
    return value


def archive_hour(key, *, late=False):
    parts = nonempty(key).split("/")
    prefix = "raw-late" if late else "raw"
    if (
        any(part in ("", ".", "..") for part in parts)
        or parts[-5:-3] != [prefix, "profile=solar"]
        or not re.fullmatch(r"dt=\d{4}-\d{2}-\d{2}", parts[-3])
        or not re.fullmatch(r"hour=(?:[01]\d|2[0-3])", parts[-2])
    ):
        raise ValueError(f"object key must identify a UTC hour in {prefix}/profile=solar")
    return timestamp(f"{parts[-3][3:]}T{parts[-2][5:]}:00:00Z")


@dataclass(frozen=True)
class WindowRequest:
    hour: datetime
    instruction_id: str
    asset_id: str
    seal_keys: tuple
    history_refs: tuple
    baseline_kw: Decimal | None
    baseline_reference: str | None
    sample_period_seconds: int | None
    expected_input_id: str | None
    supersedes_input_id: str | None
    history_source: str = "jetstream"
    supplement: tuple[str, str] | None = None
    last_hour: datetime | None = None
    metering_gap_tolerance_ms: int = 0

    @property
    def hour_end(self):
        return self.hour + timedelta(hours=1)

    @property
    def sealed_until(self):
        return (self.last_hour or self.hour) + timedelta(hours=1)

    @classmethod
    def from_conf(cls, conf):
        try:
            hour = timestamp(conf["hour"])
            if hour.minute or hour.second or hour.microsecond:
                raise ValueError("hour must be aligned to a UTC hour boundary")
            keys = conf["seal_keys"]
            if not isinstance(keys, list) or not keys:
                raise ValueError("provide at least one sealed manifest key")
            hours = set()
            seal_folders = set()
            for key in keys:
                key_hour = archive_hour(key)
                folder, _, name = key.rpartition("/")
                if not re.fullmatch(r"_SEALED-[^/]+\.json", name):
                    raise ValueError("seal_keys must point to solar seal files")
                hours.add(key_hour)
                seal_folders.add(folder)
            if len(set(keys)) != len(keys):
                raise ValueError("seal_keys contains a duplicate")
            last_hour = max(hours)
            if min(hours) != hour or last_hour - hour != timedelta(hours=len(hours) - 1):
                raise ValueError("seal_keys must cover consecutive UTC hours starting at hour")

            supersedes = input_version(conf.get("supersedes_input_id"))
            supplement = conf.get("supplement")
            if supplement is not None:
                prefix, _, name = nonempty(supplement["key"]).rpartition("/")
                late_folders = set()
                for folder in seal_folders:
                    raw_prefix, profile, day, partition = folder.rsplit("/", 3)
                    late_folders.add("/".join((raw_prefix.removesuffix("raw") + "raw-late", profile, day, partition)))
                digest = nonempty(supplement["sha256"])
                if (
                    supersedes is None or prefix not in late_folders
                    or not re.fullmatch(r"_SUPPLEMENT-[A-Za-z0-9_-]+\.json", name)
                    or not re.fullmatch(r"[a-f0-9]{64}", digest)
                ):
                    raise ValueError("supplement requires a correction parent, a selected-hour key and its SHA-256")
                supplement = (supplement["key"], digest)

            refs = conf["history_refs"]
            if not isinstance(refs, list) or not refs:
                raise ValueError("provide B1 stream and sequence references")
            history_source = conf.get("history_source", "jetstream")
            if history_source not in ("jetstream", "db-b1"):
                raise ValueError("history_source must be jetstream or db-b1")
            sources = set()
            for ref in refs:
                stream = nonempty(ref["stream"])
                sequences = ref["sequences"]
                if not re.fullmatch(r"[A-Za-z0-9_-]+", stream) or not isinstance(sequences, list) or not sequences:
                    raise ValueError("each stream needs at least one sequence")
                for sequence in sequences:
                    if type(sequence) is not int or sequence <= 0:
                        raise ValueError("JetStream sequences must be positive integers")
                    sources.add((stream, sequence))

            baseline = conf.get("baseline_kw")
            reference = conf.get("baseline_reference")
            if (baseline is None) != (reference is None):
                raise ValueError("baseline_kw and baseline_reference must be supplied together")
            period = conf.get("sample_period_seconds")
            if period is not None and (type(period) is not int or not 1 <= period <= 3600):
                raise ValueError("sample_period_seconds must be an integer from 1 to 3600")
            gap_tolerance = conf.get("metering_gap_tolerance_ms", 0)
            if type(gap_tolerance) is not int or not 0 <= gap_tolerance <= MAX_METERING_GAP_TOLERANCE_MS:
                raise ValueError("metering_gap_tolerance_ms must be an integer from 0 to 500")
            if gap_tolerance and period != 5:
                raise ValueError("metering_gap_tolerance_ms requires sample_period_seconds=5")
            return cls(
                hour, nonempty(conf["instruction_id"]), nonempty(conf["asset_id"]),
                tuple(sorted(keys)), tuple(sorted(sources)),
                kw(baseline) if baseline is not None else None,
                nonempty(reference) if reference is not None else None, period,
                input_version(conf.get("expected_input_id")),
                supersedes, history_source, supplement, last_hour, metering_gap_tolerance_ms=gap_tolerance,
            )
        except (KeyError, ValueError, TypeError, InvalidOperation, OverflowError) as error:
            raise Blocked("invalid_run_configuration", f"Invalid settlement run configuration: {error}") from None


def select_control(request, events):
    try:
        unique = {}
        for event in events:
            if type(event["schema_version"]) is not int or event["schema_version"] != 1:
                raise ValueError("unsupported control event version")
            event_id = nonempty(event["event_id"])
            if event_id in unique and unique[event_id] != event:
                raise ValueError("conflicting copies of the same control event")
            unique[event_id] = event

        received = set()
        commands = set()
        allocated = set()
        for event in unique.values():
            if event["instruction_id"] != request.instruction_id:
                continue
            data = event["data"]
            if event["event_type"] == "instruction.received":
                received.add((timestamp(data["valid_from"]), timestamp(data["valid_until"]), data["status"]))
            elif event["event_type"] == "instruction.allocated":
                for command in data["commands"]:
                    if command["asset_id"] == request.asset_id:
                        allocated.add((nonempty(command["command_id"]), kw(command["reduction_kw"])))
            elif event["event_type"] == "command.result" and data["asset_id"] == request.asset_id:
                sent_at = data["sent_at"]
                acked_at = data["acked_at"]
                commands.add((
                    nonempty(data["command_id"]), kw(data["reduction_kw"]), data["status"],
                    timestamp(sent_at) if sent_at is not None else None,
                    timestamp(acked_at) if acked_at is not None else None,
                ))

        if not received or not commands:
            raise Retryable("control_history_unavailable", "The selected references lack the instruction or command result")
        if len(received) != 1 or len({command[0] for command in commands}) != 1:
            raise ValueError("conflicting instructions or multiple commands for the selected asset")
        start, end, status = next(iter(received))
        last_hour = request.last_hour or request.hour
        if (
            status != "accepted"
            or not request.hour <= start < request.hour_end
            or not last_hour < end <= request.sealed_until
            or start >= end
        ):
            raise ValueError("select an accepted instruction covered by exactly the selected sealed hours")

        acknowledged = {command for command in commands if command[2] == "acked"}
        final = acknowledged or commands
        if len(final) != 1:
            raise ValueError("conflicting final command results")
        command_id, reduction, ack_status, sent_at, acked_at = next(iter(final))
        if ack_status not in {"acked", "timeout", "stale_epoch", "error"}:
            raise ValueError("unknown command result status")
        if ack_status == "acked" and (sent_at is None or acked_at is None or acked_at < sent_at):
            raise ValueError("ACK timestamps are inconsistent")
        if allocated and allocated != {(command_id, reduction)}:
            raise ValueError("allocation differs from the final command")

        event_hashes = {key: sha256(canonical_json(event).encode()) for key, event in unique.items()}
        return (start, end, command_id, reduction, ack_status, sent_at, acked_at), event_hashes
    except (KeyError, ValueError, TypeError, AttributeError, InvalidOperation, OverflowError) as error:
        raise Blocked("invalid_control_history", f"Invalid control history: {error}") from None


def covers_window(times, start, end, period, *, metering_gap_tolerance_ms=0):
    if not times or period is None:
        return False
    step = timedelta(seconds=period)
    interior_limit = step + timedelta(milliseconds=metering_gap_tolerance_ms)
    return (
        times[0] - start < step
        and end - times[-1] <= step
        and all(later - earlier <= interior_limit for earlier, later in zip(times, times[1:]))
    )


def reconcile(request, events, readings, seal_hashes, files):
    control, event_hashes = select_control(request, events)
    start, end, command_id, reduction, ack_status, sent_at, acked_at = control
    effective_from = max(start, sent_at) if sent_at is not None else None
    samples = sorted(
        (instant, value) for instant, value in readings
        if effective_from is not None and effective_from <= instant < end
    )
    count = len(samples)
    sample_times = [instant for instant, _ in samples]
    average = sum(value for _, value in samples) / count if count else None
    baseline = request.baseline_kw
    measured_reduction = baseline - average if average is not None and baseline is not None else None

    reason = None
    if ack_status != "acked":
        reason = "command_not_acknowledged"
    elif effective_from >= end:
        reason = "empty_effective_window"
    elif acked_at >= end:
        reason = "ack_after_window"
    elif not count:
        reason = "missing_metering"
    elif baseline is None:
        reason = "baseline_reference_missing"
    elif reduction > baseline:
        reason = "reduction_exceeds_baseline"
    elif request.sample_period_seconds is None:
        reason = "measurement_cadence_missing"
    elif not covers_window(
        sample_times, effective_from, end, request.sample_period_seconds,
        metering_gap_tolerance_ms=request.metering_gap_tolerance_ms,
    ):
        reason = "incomplete_metering"

    inputs = {
        "calculation_version": "solar-mean-v1",
        "hour": utc(request.hour),
        "instruction_id": request.instruction_id,
        "asset_id": request.asset_id,
        "seal_sha256": seal_hashes,
        "parquet_sha256": files,
        "history_refs": [list(ref) for ref in request.history_refs],
        "control_event_sha256": event_hashes,
        "baseline_kw": format(baseline.normalize(), "f") if baseline is not None else None,
        "baseline_reference": request.baseline_reference,
        "sample_period_seconds": request.sample_period_seconds,
    }
    metering_diagnostics = {}
    if request.metering_gap_tolerance_ms:
        inputs["metering_gap_policy"] = {
            "version": METERING_GAP_POLICY_VERSION,
            "tolerance_ms": request.metering_gap_tolerance_ms,
        }
        gaps = [later - earlier for earlier, later in zip(sample_times, sample_times[1:])]
        longest = max(gaps, default=None)
        nominal = timedelta(seconds=request.sample_period_seconds)
        limit = nominal + timedelta(milliseconds=request.metering_gap_tolerance_ms)
        metering_diagnostics["metering_gap_diagnostics"] = {
            "max_interval_ms": longest / timedelta(milliseconds=1) if longest is not None else None,
            "intervals_over_nominal": sum(gap > nominal for gap in gaps),
            "intervals_over_limit": sum(gap > limit for gap in gaps),
        }
    if request.supplement is not None:
        key, digest = request.supplement
        inputs["supplement"] = {"key": key, "sha256": digest}
    archive_fields = {}
    if request.sealed_until != request.hour_end:
        archive_fields = {"sealed_until": utc(request.sealed_until)}
        inputs.update(archive_fields)
    identifier = "sha256:" + sha256(canonical_json(inputs).encode())
    if request.expected_input_id is not None and identifier != request.expected_input_id:
        raise Blocked("input_version_changed", "The sealed files or selected history differ from the expected input version")

    return {
        "instruction_id": request.instruction_id,
        "asset_id": request.asset_id,
        "valid_from": utc(start),
        "valid_until": utc(end),
        "input_id": identifier,
        "command_id": command_id,
        "effective_from": utc(effective_from) if effective_from is not None else None,
        "sealed_hour": utc(request.hour),
        **archive_fields,
        "decision": "pending" if reason else ("compliant" if measured_reduction >= reduction else "non_compliant"),
        "details": {
            "reason": reason,
            "inputs": inputs,
            "ack_status": ack_status,
            "acked_at": utc(acked_at) if acked_at else None,
            "requested_reduction_kw": str(reduction),
            "observed_average_kw": str(average) if average is not None else None,
            "observed_reduction_kw": str(measured_reduction) if measured_reduction is not None else None,
            "meter_count": count,
            **metering_diagnostics,
        },
    }
