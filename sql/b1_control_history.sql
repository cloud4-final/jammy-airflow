-- Local rehearsal. Supply an existing schema with psql -v history_schema=settle_test.
BEGIN;

CREATE TABLE :"history_schema".b1_control_events (
    event_id uuid PRIMARY KEY,
    instruction_id text CHECK (instruction_id IS NULL OR instruction_id <> ''),
    event_type text NOT NULL CHECK (event_type <> ''),
    site_id text NOT NULL CHECK (site_id <> ''),
    occurred_at timestamptz NOT NULL,
    payload jsonb NOT NULL,
    archived_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((
        jsonb_typeof(payload) = 'object'
        AND (payload->'schema_version') = '1'::jsonb
        AND (payload->>'event_id') = event_id::text
        AND payload ? 'instruction_id'
        AND (payload->>'instruction_id') IS NOT DISTINCT FROM instruction_id
        AND (payload->>'event_type') = event_type
        AND (payload->>'site_id') = site_id
        AND (payload->>'occurred_at')::timestamptz = occurred_at
        AND jsonb_typeof(payload->'data') = 'object'
    ) IS TRUE)
);

CREATE TABLE :"history_schema".b1_control_event_refs (
    stream text NOT NULL CHECK (stream ~ '^[A-Za-z0-9_-]+$'),
    stream_sequence bigint NOT NULL CHECK (stream_sequence > 0),
    event_id uuid NOT NULL REFERENCES :"history_schema".b1_control_events (event_id),
    PRIMARY KEY (stream, stream_sequence)
);

REVOKE ALL ON TABLE :"history_schema".b1_control_events, :"history_schema".b1_control_event_refs FROM PUBLIC;

COMMIT;
