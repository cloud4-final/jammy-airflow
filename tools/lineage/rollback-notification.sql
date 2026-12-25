\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout = '750ms';
SET LOCAL statement_timeout = '6s';
DROP TRIGGER IF EXISTS b1_lineage_after_insert ON settle_test.b1_settlement_results;
DROP FUNCTION IF EXISTS settle_test.notify_b1_lineage();
ALTER ROLE lineage_reader NOLOGIN;
REVOKE SELECT (input_id, instruction_id, asset_id, valid_from, valid_until,
              supersedes_input_id, first_run_id, decision, created_at, details)
    ON settle_test.b1_settlement_results FROM lineage_reader;
REVOKE USAGE ON SCHEMA settle_test FROM lineage_reader;
REVOKE CONNECT ON DATABASE jammy_analysis FROM lineage_reader;
COMMIT;
