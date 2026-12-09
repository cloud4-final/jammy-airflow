-- Existing installation: run as the table owner in the verified settlement
-- database with psql -v ON_ERROR_STOP=1 -v settlement_schema=settle_test -f this_file.
-- Apply before deploying the multi-hour DAG image. Older images can still
-- insert one-hour rows because sealed_until is nullable.
BEGIN;
SET LOCAL lock_timeout = '5s';
SELECT set_config('jammy.settlement_schema', :'settlement_schema', true);

DO $migration$
DECLARE
    settlement_table regclass := format(
        '%I.b1_settlement_results', current_setting('jammy.settlement_schema')
    )::regclass;
    legacy_checks text[];
    legacy_check text;
BEGIN
    EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS sealed_until timestamptz', settlement_table);
    -- A generated CHECK name can refer to a different constraint on a fresh
    -- installation. Match the known deployed expression before replacing it.
    legacy_checks := ARRAY(
        SELECT conname FROM pg_constraint
        WHERE conrelid = settlement_table AND contype = 'c'
          AND regexp_replace(pg_get_constraintdef(oid), '[[:space:]()]', '', 'g') =
              $check$CHECKvalid_from>=sealed_hourANDvalid_until<=sealed_hour+'01:00:00'::interval$check$
    );

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = settlement_table AND conname = 'b1_settlement_results_archive_window_check'
    ) THEN
        IF cardinality(legacy_checks) = 0 THEN
            RAISE EXCEPTION 'Expected legacy one-hour settlement constraint was not found';
        END IF;
        EXECUTE format($sql$
            ALTER TABLE %s ADD CONSTRAINT b1_settlement_results_archive_window_check CHECK (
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
            )
        $sql$, settlement_table);
    END IF;

    FOREACH legacy_check IN ARRAY legacy_checks LOOP
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I', settlement_table, legacy_check);
    END LOOP;
END
$migration$;

COMMIT;
