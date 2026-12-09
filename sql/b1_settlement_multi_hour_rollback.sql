-- Revert the schema only after the previous image is active and all runs are idle.
-- psql -v ON_ERROR_STOP=1 -v settlement_schema=settle_test -f this_file
-- Leave the expanded schema in place if any multi-hour results have been stored.
BEGIN;
SET LOCAL lock_timeout = '5s';
SELECT set_config('jammy.settlement_schema', :'settlement_schema', true);

DO $rollback$
DECLARE
    settlement_table regclass := format(
        '%I.b1_settlement_results', current_setting('jammy.settlement_schema')
    )::regclass;
    has_multi_hour_results boolean;
BEGIN
    -- Keep the result check and schema change atomic with respect to writers.
    EXECUTE format('LOCK TABLE %s IN ACCESS EXCLUSIVE MODE', settlement_table);

    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = settlement_table AND attname = 'sealed_until' AND NOT attisdropped
    ) THEN
        RETURN;
    END IF;

    EXECUTE format('SELECT EXISTS (SELECT FROM %s WHERE sealed_until IS NOT NULL)', settlement_table)
        INTO has_multi_hour_results;
    IF has_multi_hour_results THEN
        RAISE EXCEPTION 'Multi-hour settlement rows exist; keep the expanded schema and use the previous image';
    END IF;

    EXECUTE format($sql$
        ALTER TABLE %s
          DROP CONSTRAINT b1_settlement_results_archive_window_check,
          DROP COLUMN sealed_until,
          ADD CONSTRAINT b1_settlement_results_one_hour_check
            CHECK (valid_from >= sealed_hour AND valid_until <= sealed_hour + interval '1 hour')
    $sql$, settlement_table);
END
$rollback$;

COMMIT;
