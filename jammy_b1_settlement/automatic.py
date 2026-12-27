"""Run initial solar settlements after approved metering and control evidence is ready."""

import os
from datetime import datetime, timezone
from pathlib import Path

from jammy_b1_settlement.archive_reader import settlement_archive_reader
from jammy_b1_settlement.inputs import json_object, required_env, sealed_metering
from jammy_b1_settlement.settlement import (
    Blocked, Retryable, WindowRequest, kw, nonempty, reconcile, select_control, timestamp,
)
from jammy_b1_settlement.store import save_result, settlement_connection


PLAN_ENV = "B1_AUTOMATIC_SETTLEMENT_PLAN"
MAX_PLAN_BYTES = 262144
MAX_WINDOWS = 20
MAX_CONTROL_EVENTS = 256
TEST_ASSET_PREFIXES = ("plant-test-", "pv-smoke-", "ess-test-", "dc-test-", "ess-demo-", "dc-demo-")


def load_windows(path):
    """Read the operator-managed plan, independent of any DAG Run parameters."""
    try:
        with Path(path).open("rb") as source:
            raw = source.read(MAX_PLAN_BYTES + 1)
        if len(raw) > MAX_PLAN_BYTES:
            raise ValueError("Automatic settlement plan exceeds the size limit")
        plan = json_object(raw, "invalid_automatic_settlement_plan")
        assets = plan["assets"]
        windows = plan["windows"]
        if type(plan.get("schema_version")) is not int or plan["schema_version"] != 1:
            raise ValueError("Unsupported automatic settlement plan version")
        if not isinstance(assets, dict) or not isinstance(windows, list):
            raise ValueError("Expected version 1 with registered assets and settlement windows")
        if len(windows) > MAX_WINDOWS:
            raise ValueError("The plan exceeds the limit of 20 settlement windows")
        seen = set()
        for window in windows:
            asset_id = nonempty(window["asset_id"])
            asset = assets.get(asset_id)
            if (asset_id.lower().startswith(TEST_ASSET_PREFIXES) or not isinstance(asset, dict)
                    or asset.get("profile") != "solar" or asset.get("source") != "field_meter"):
                raise ValueError("Automatic settlement requires a registered field solar meter")
            nonempty(asset.get("metering_reference"))
            key = (nonempty(window["instruction_id"]), asset_id)
            if key in seen:
                raise ValueError("The plan contains duplicate instruction and asset pairs")
            seen.add(key)
            if (window.get("supplement") is not None or window.get("supersedes_input_id") is not None
                    or "history_refs" in window or "history_source" in window):
                raise ValueError("The automatic path uses archived control history and initial settlement only")
            kw(window["baseline_kw"])
            nonempty(window["baseline_reference"])
            if type(window["sample_period_seconds"]) is not int or window["sample_period_seconds"] <= 0:
                raise ValueError("A positive metering cadence is required")
        return windows
    except (OSError, KeyError, TypeError, AttributeError, ValueError, ArithmeticError) as error:
        raise Blocked("invalid_automatic_settlement_plan", str(error)) from None


def archived_instruction(instruction_id, asset_id):
    """Use one stable B1 reference per relevant event, even if multiple copies were archived."""
    from psycopg import sql

    schema = os.environ.get("B1_CONTROL_HISTORY_SCHEMA") or required_env("B1_SETTLEMENT_SCHEMA")
    with settlement_connection() as connection:
        connection.execute("SET TRANSACTION READ ONLY")
        connection.execute("SET LOCAL statement_timeout = '30s'")
        rows = connection.execute(sql.SQL("""
            SELECT DISTINCT ON (events.event_id) refs.stream, refs.stream_sequence, events.payload
            FROM {} AS events JOIN {} AS refs USING (event_id)
            WHERE events.instruction_id = %s
              AND (events.event_type IN ('instruction.received', 'instruction.allocated')
                OR (events.event_type = 'command.result' AND events.payload->'data'->>'asset_id' = %s))
            ORDER BY events.event_id, refs.stream, refs.stream_sequence
            LIMIT %s
        """).format(
            sql.Identifier(schema, "b1_control_events"), sql.Identifier(schema, "b1_control_event_refs"),
        ), (instruction_id, asset_id, MAX_CONTROL_EVENTS + 1)).fetchall()
    if not rows:
        raise Retryable("control_history_unavailable", "The approved instruction has not been archived")
    if len(rows) > MAX_CONTROL_EVENTS:
        raise Blocked("automatic_control_history_size", "The instruction has too many control events for automatic reconciliation")
    references = {}
    for stream, sequence, _ in rows:
        references.setdefault(stream, []).append(sequence)
    return [{"stream": stream, "sequences": sequences} for stream, sequences in references.items()], [
        payload for _, _, payload in rows
    ]


def has_saved_version(request, start, end):
    from psycopg import sql

    schema = required_env("B1_SETTLEMENT_SCHEMA")
    with settlement_connection() as connection:
        connection.execute("SET TRANSACTION READ ONLY")
        connection.execute("SET LOCAL statement_timeout = '30s'")
        return connection.execute(sql.SQL("""
            SELECT 1 FROM {} WHERE instruction_id = %s AND asset_id = %s
            AND valid_from = %s AND valid_until = %s LIMIT 1
        """).format(sql.Identifier(schema, "b1_settlement_results")),
            (request.instruction_id, request.asset_id, start, end),
        ).fetchone() is not None


def settle_window(window, run_id, *, now=None):
    """Return the disposition and a saved result, leaving corrections to the existing workflow."""
    now = timestamp(now) if now is not None else datetime.now(timezone.utc)
    refs, events = archived_instruction(window["instruction_id"], window["asset_id"])
    request = WindowRequest.from_conf({**window, "history_refs": refs, "history_source": "db-b1"})
    control, _ = select_control(request, events)
    start, end, _, _, ack_status, _, acked_at = control
    if now < request.sealed_until:
        return "waiting_for_archive_window_to_close", None
    if has_saved_version(request, start, end):
        return "existing_result", None
    if ack_status != "acked" or acked_at >= end:
        return "awaiting_valid_ack", None

    readings, seals, files = sealed_metering(request, settlement_archive_reader())
    result = reconcile(request, events, readings, seals, files)
    if result["decision"] == "pending":
        return result["details"]["reason"], None

    try:
        count = save_result(result, None, run_id)
    except Blocked as error:
        if error.code == "correction_required" and has_saved_version(request, start, end):
            return "existing_result", None
        raise
    return ("saved", result) if count else ("existing_result", None)
