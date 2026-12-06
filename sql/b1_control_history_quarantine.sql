-- Apply after b1_control_history.sql in the same existing history schema.
BEGIN;

CREATE TABLE :"history_schema".b1_control_event_quarantine (
    stream text NOT NULL CHECK (stream ~ '^[A-Za-z0-9_-]+$'),
    stream_sequence bigint NOT NULL CHECK (stream_sequence > 0),
    payload_sha256 text NOT NULL CHECK (payload_sha256 ~ '^[a-f0-9]{64}$'),
    error_code text NOT NULL CHECK (error_code IN (
        'invalid_control_event', 'control_event_conflict', 'control_reference_conflict'
    )),
    payload bytea NOT NULL,
    quarantined_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (stream, stream_sequence, payload_sha256)
);

REVOKE ALL ON TABLE :"history_schema".b1_control_event_quarantine FROM PUBLIC;

COMMIT;
