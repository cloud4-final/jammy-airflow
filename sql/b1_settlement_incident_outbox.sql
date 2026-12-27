-- Use the settlement_writer and settlement_owner from the existing B1 deployment.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout = '750ms';
SET LOCAL statement_timeout = '6s';

DO $guard$
BEGIN
    IF current_database() <> 'jammy_analysis' OR pg_is_in_recovery() THEN
        RAISE EXCEPTION 'expected the writable B1 analysis database';
    END IF;
    IF to_regclass('settle_test.b1_settlement_results') IS NULL THEN
        RAISE EXCEPTION 'expected the existing B1 settlement schema';
    END IF;
END;
$guard$;

CREATE TABLE IF NOT EXISTS settle_test.b1_settlement_incident_outbox (
    run_id text NOT NULL CHECK (run_id ~ '^[A-Za-z0-9_.:+@~-]{1,250}$'),
    task_id text NOT NULL CHECK (task_id IN ('reconcile_window', 'write_result')),
    try_number integer NOT NULL CHECK (try_number > 0),
    error_code text NOT NULL CHECK (error_code ~ '^[a-z][a-z0-9_]{0,79}$'),
    settlement_id text CHECK (settlement_id ~ '^sha256:[a-f0-9]{64}$'),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, task_id, try_number),
    CHECK (task_id = 'write_result' OR settlement_id IS NULL)
);
CREATE INDEX IF NOT EXISTS b1_settlement_incident_outbox_time
    ON settle_test.b1_settlement_incident_outbox (occurred_at, run_id, task_id, try_number);

ALTER TABLE settle_test.b1_settlement_incident_outbox OWNER TO :"settlement_owner";
REVOKE ALL ON settle_test.b1_settlement_incident_outbox FROM PUBLIC;
GRANT INSERT (run_id, task_id, try_number, error_code, settlement_id)
    ON settle_test.b1_settlement_incident_outbox TO :"settlement_writer";
GRANT SELECT ON settle_test.b1_settlement_incident_outbox TO lineage_reader;
COMMIT;
