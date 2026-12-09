-- Supply the trial schema with psql -v settlement_schema=settle_test.
-- Apply once as the schema owner. The Airflow task needs USAGE, SELECT and INSERT.
BEGIN;

CREATE SCHEMA IF NOT EXISTS :"settlement_schema";

CREATE TABLE :"settlement_schema".b1_settlement_results (
    instruction_id text NOT NULL CHECK (instruction_id <> ''),
    asset_id text NOT NULL CHECK (asset_id <> ''),
    valid_from timestamptz NOT NULL,
    valid_until timestamptz NOT NULL,
    input_id text NOT NULL CHECK (input_id ~ '^sha256:[a-f0-9]{64}$'),
    supersedes_input_id text CHECK (supersedes_input_id <> input_id),
    command_id text NOT NULL CHECK (command_id <> ''),
    effective_from timestamptz,
    sealed_hour timestamptz NOT NULL,
    sealed_until timestamptz,
    decision text NOT NULL CHECK (decision IN ('compliant', 'non_compliant', 'pending')),
    details jsonb NOT NULL,
    first_run_id text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (instruction_id, asset_id, valid_from, valid_until, input_id),
    UNIQUE (instruction_id, asset_id, valid_from, valid_until, supersedes_input_id),
    FOREIGN KEY (instruction_id, asset_id, valid_from, valid_until, supersedes_input_id)
        REFERENCES :"settlement_schema".b1_settlement_results
            (instruction_id, asset_id, valid_from, valid_until, input_id),
    CHECK (valid_from < valid_until),
    CHECK (date_trunc('hour', sealed_hour AT TIME ZONE 'UTC') = sealed_hour AT TIME ZONE 'UTC'),
    CONSTRAINT b1_settlement_results_archive_window_check CHECK (
        valid_from >= sealed_hour
        AND valid_from < sealed_hour + interval '1 hour'
        AND valid_until <= COALESCE(sealed_until, sealed_hour + interval '1 hour')
        AND (
            sealed_until IS NULL OR (
                sealed_until > sealed_hour + interval '1 hour'
                AND valid_until > sealed_until - interval '1 hour'
                AND date_trunc('hour', sealed_until AT TIME ZONE 'UTC') = sealed_until AT TIME ZONE 'UTC'
            )
        )
    ),
    CHECK (effective_from IS NULL OR effective_from >= valid_from),
    CHECK (decision = 'pending' OR (effective_from IS NOT NULL AND effective_from < valid_until)),
    CHECK (
        jsonb_typeof(details) = 'object'
        AND details ? 'reason'
        AND ((decision = 'pending') = (details->>'reason' IS NOT NULL))
    )
);

-- A correction forms a chain. Each business key has at most one initial version.
CREATE UNIQUE INDEX b1_settlement_results_initial_version
    ON :"settlement_schema".b1_settlement_results (instruction_id, asset_id, valid_from, valid_until)
    WHERE supersedes_input_id IS NULL;

COMMIT;
