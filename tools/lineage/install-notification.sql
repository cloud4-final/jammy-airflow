\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout = '750ms';
SET LOCAL statement_timeout = '6s';
LOCK TABLE settle_test.b1_settlement_results IN SHARE ROW EXCLUSIVE MODE NOWAIT;

DO $guard$
BEGIN
    IF current_database() <> 'jammy_analysis' OR pg_is_in_recovery() THEN
        RAISE EXCEPTION 'expected the writable B1 analysis database';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'lineage_reader') THEN
        CREATE ROLE lineage_reader NOLOGIN NOSUPERUSER NOCREATEDB
            NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS;
    ELSIF EXISTS (SELECT FROM pg_roles WHERE rolname = 'lineage_reader'
                  AND (rolcanlogin OR rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls)) THEN
        RAISE EXCEPTION 'existing lineage_reader has unexpected privileges';
    END IF;
END;
$guard$;

GRANT CONNECT ON DATABASE jammy_analysis TO lineage_reader;
GRANT USAGE ON SCHEMA settle_test TO lineage_reader;
GRANT SELECT (input_id, instruction_id, asset_id, valid_from, valid_until,
              supersedes_input_id, first_run_id, decision, created_at, details)
    ON settle_test.b1_settlement_results TO lineage_reader;
ALTER ROLE lineage_reader IN DATABASE jammy_analysis SET default_transaction_read_only = 'on';
ALTER ROLE lineage_reader IN DATABASE jammy_analysis SET statement_timeout = '10s';

CREATE OR REPLACE FUNCTION settle_test.notify_b1_lineage()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $notify$
BEGIN
    PERFORM pg_notify('b1_settlement_lineage', NEW.input_id);
    RETURN NEW;
END;
$notify$;

CREATE OR REPLACE TRIGGER b1_lineage_after_insert
    AFTER INSERT ON settle_test.b1_settlement_results
    FOR EACH ROW EXECUTE FUNCTION settle_test.notify_b1_lineage();
COMMIT;
