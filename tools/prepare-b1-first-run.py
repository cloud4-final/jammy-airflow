"""Validate one archived B1 test input and print the Airflow run configuration."""

import argparse
from collections import defaultdict
import json
from pathlib import Path
import sys

from psycopg import sql

from jammy_b1_settlement.inputs import sealed_metering
from jammy_b1_settlement.settlement import Blocked, Retryable, WindowRequest, reconcile, utc
from jammy_b1_settlement.store import settlement_connection


def read_trial_history(schema, instruction_id, asset_id):
    events = sql.Identifier(schema, "b1_control_events")
    refs = sql.Identifier(schema, "b1_control_event_refs")
    with settlement_connection() as connection:
        connection.execute("SET TRANSACTION READ ONLY")
        connection.execute("SET LOCAL statement_timeout = '10s'")
        return connection.execute(sql.SQL("""
            SELECT DISTINCT ON (e.event_id) r.stream, r.stream_sequence, e.payload
            FROM {} AS e JOIN {} AS r USING (event_id)
            WHERE e.instruction_id = %s AND (
                e.event_type IN ('instruction.received', 'instruction.allocated')
                OR (e.event_type = 'command.result' AND e.payload->'data'->>'asset_id' = %s)
            )
            ORDER BY e.event_id, r.stream, r.stream_sequence
        """).format(events, refs), (instruction_id, asset_id)).fetchall()


def mirror_reader(directory):
    root = directory.resolve(strict=True)

    def read(key, limit):
        path = (root / key).resolve()
        if not path.is_relative_to(root) or not path.is_file():
            raise Blocked("garage_copy_missing", f"Local Garage copy is missing: {key}")
        with path.open("rb") as handle:
            return handle.read(limit + 1)

    return read


def prepare(args):
    rows = read_trial_history(args.history_schema, args.instruction_id, args.asset_id)
    if not rows:
        raise Retryable("control_history_unavailable", "No archived B1 history for this instruction")
    by_stream = defaultdict(list)
    for stream, sequence, _ in rows:
        by_stream[stream].append(sequence)

    conf = {
        "hour": args.hour,
        "instruction_id": args.instruction_id,
        "asset_id": args.asset_id,
        "history_source": "db-b1",
        "seal_keys": args.seal_key,
        "history_refs": [
            {"stream": stream, "sequences": sorted(sequences)}
            for stream, sequences in sorted(by_stream.items())
        ],
    }
    for key in ("baseline_kw", "baseline_reference", "sample_period_seconds"):
        value = getattr(args, key)
        if value is not None:
            conf[key] = value
    request = WindowRequest.from_conf(conf)
    events = [payload for _, _, payload in rows]
    readings, seals, files = sealed_metering(request, mirror_reader(args.garage_copy))
    result = reconcile(request, events, readings, seals, files)
    details = result["details"]
    if details["reason"] in {"command_not_acknowledged", "empty_effective_window", "ack_after_window", "missing_metering"}:
        raise Blocked(details["reason"], "The first integration run requires an in-window ACK and matching meter samples")

    conf["hour"] = utc(request.hour)
    conf["expected_input_id"] = result["input_id"]
    review = {
        "command_id": result["command_id"],
        "meter_count": details["meter_count"],
        "decision": result["decision"],
        "reason": details["reason"],
    }
    return conf, review


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--history-schema", required=True)
    parser.add_argument("--garage-copy", type=Path, required=True, help="local copy rooted at Garage object keys")
    parser.add_argument("--hour", required=True, help="first sealed hour start with a timezone")
    parser.add_argument("--instruction-id", required=True)
    parser.add_argument("--asset-id", required=True)
    parser.add_argument("--seal-key", action="append", required=True)
    parser.add_argument("--baseline-kw")
    parser.add_argument("--baseline-reference")
    parser.add_argument("--sample-period-seconds", type=int)
    args = parser.parse_args()
    try:
        conf, review = prepare(args)
    except (Blocked, Retryable) as error:
        print(json.dumps({"status": "blocked", "code": error.code, "reason": str(error)}), file=sys.stderr)
        return 2
    except (OSError, ValueError) as error:
        print(json.dumps({"status": "blocked", "code": "local_input_unavailable", "reason": str(error)}), file=sys.stderr)
        return 2
    print(json.dumps(review, indent=2), file=sys.stderr)
    print(json.dumps(conf, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
