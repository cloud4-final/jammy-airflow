"""Archive B1 control events and reload the exact references used for settlement."""

import os
import re
from uuid import UUID

from jammy_b1_settlement.inputs import required_env
from jammy_b1_settlement.settlement import Blocked, Retryable, canonical_json, nonempty, sha256, timestamp
from jammy_b1_settlement.store import settlement_connection


def archive_control_event(connection, schema, stream, sequence, event):
    """Commit the event and its B1 reference before the caller acknowledges it."""
    from psycopg import sql
    from psycopg.pq import TransactionStatus
    from psycopg.types.json import Jsonb

    if connection.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("Use an idle connection so the archive commits before acknowledgement")
    try:
        if not re.fullmatch(r"[A-Za-z0-9_-]+", nonempty(stream)):
            raise ValueError("invalid B1 stream name")
        if type(sequence) is not int or not 1 <= sequence < 2**63:
            raise ValueError("invalid B1 stream sequence")
        event_id = UUID(nonempty(event["event_id"]))
        if event["event_id"] != str(event_id):
            raise ValueError("expected a canonical control event ID")
        if type(event["schema_version"]) is not int or event["schema_version"] != 1:
            raise ValueError("expected a version-1 control event")
        instruction_id = event["instruction_id"]
        if instruction_id is not None:
            nonempty(instruction_id)
        event_type = nonempty(event["event_type"])
        site_id = nonempty(event["site_id"])
        occurred_at = timestamp(event["occurred_at"])
        if not isinstance(event["data"], dict):
            raise ValueError("control event data must be an object")
        canonical = canonical_json(event)
    except (KeyError, TypeError, ValueError) as error:
        raise Blocked("invalid_control_event", str(error)) from None

    events = sql.Identifier(schema, "b1_control_events")
    refs = sql.Identifier(schema, "b1_control_event_refs")
    with connection.transaction(), connection.cursor() as cursor:
        cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        cursor.execute("SET LOCAL statement_timeout = '30s'")
        cursor.execute(sql.SQL("""
            INSERT INTO {} (event_id, instruction_id, event_type, site_id, occurred_at, payload)
            VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (event_id) DO NOTHING RETURNING event_id
            """).format(events), (event_id, instruction_id, event_type, site_id, occurred_at, Jsonb(event)))
        inserted = cursor.fetchone() is not None
        if not inserted:
            cursor.execute(sql.SQL("SELECT payload FROM {} WHERE event_id = %s").format(events), (event_id,))
            row = cursor.fetchone()
            if row is None or canonical_json(row[0]) != canonical:
                raise Blocked("control_event_conflict", "The stored payload differs for the same control event ID")

        cursor.execute(sql.SQL("""
            INSERT INTO {} (stream, stream_sequence, event_id) VALUES (%s, %s, %s)
            ON CONFLICT (stream, stream_sequence) DO NOTHING RETURNING event_id
            """).format(refs), (stream, sequence, event_id))
        if cursor.fetchone() is None:
            cursor.execute(sql.SQL("""
                SELECT event_id FROM {} WHERE stream = %s AND stream_sequence = %s
                """).format(refs), (stream, sequence))
            if cursor.fetchone() != (event_id,):
                raise Blocked("control_reference_conflict", "The B1 stream sequence is already assigned to another event")
    return inserted


def quarantine_control_event(connection, schema, stream, sequence, payload, error_code):
    """Commit an invalid delivery once by source reference and exact payload hash."""
    from psycopg import sql
    from psycopg.pq import TransactionStatus

    if connection.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("Use an idle connection so quarantine commits before acknowledgement")

    table = sql.Identifier(schema, "b1_control_event_quarantine")
    digest = sha256(payload)
    with connection.transaction(), connection.cursor() as cursor:
        cursor.execute("SET LOCAL statement_timeout = '30s'")
        cursor.execute(sql.SQL("""
            INSERT INTO {} (stream, stream_sequence, payload_sha256, error_code, payload)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (stream, stream_sequence, payload_sha256) DO NOTHING
            RETURNING payload_sha256
            """).format(table), (stream, sequence, digest, error_code, payload))
        inserted = cursor.fetchone() is not None
    return inserted, digest


def read_archived_history(history_refs):
    from psycopg import sql

    schema = os.environ.get("B1_CONTROL_HISTORY_SCHEMA") or required_env("B1_SETTLEMENT_SCHEMA")
    streams, sequences = zip(*history_refs)
    with settlement_connection() as connection:
        connection.execute("SET TRANSACTION READ ONLY")
        connection.execute("SET LOCAL statement_timeout = '30s'")
        rows = connection.execute(sql.SQL("""
            SELECT events.payload
            FROM unnest(%s::text[], %s::bigint[]) AS requested(stream, stream_sequence)
            JOIN {} AS refs USING (stream, stream_sequence)
            JOIN {} AS events USING (event_id)
            ORDER BY requested.stream, requested.stream_sequence
            """).format(
                sql.Identifier(schema, "b1_control_event_refs"), sql.Identifier(schema, "b1_control_events"),
            ), (list(streams), list(sequences))).fetchall()
    if len(rows) != len(history_refs):
        raise Retryable("control_history_unavailable", "Some requested B1 messages have not been archived in db-b1")
    return [payload for (payload,) in rows]
