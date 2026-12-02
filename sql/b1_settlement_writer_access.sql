-- Run as a database administrator with settlement_database, settlement_schema,
-- settlement_owner, and settlement_writer set as psql variables.
\set ON_ERROR_STOP on
\if :{?settlement_transfer_database_owner}
\else
    \set settlement_transfer_database_owner off
\endif

BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL lock_timeout = '5s';

SELECT set_config('b1_settlement.database', :'settlement_database', true),
       set_config('b1_settlement.schema', :'settlement_schema', true),
       set_config('b1_settlement.owner', :'settlement_owner', true),
       set_config('b1_settlement.writer', :'settlement_writer', true),
       set_config('b1_settlement.transfer_database_owner', :'settlement_transfer_database_owner', true);

DO $guard$
DECLARE
    target_db text := current_setting('b1_settlement.database');
    target_schema text := current_setting('b1_settlement.schema');
    owner_role text := current_setting('b1_settlement.owner');
    writer_role text := current_setting('b1_settlement.writer');
    database_owner text;
BEGIN
    IF current_database() <> target_db OR current_setting('is_superuser') <> 'on' THEN
        RAISE EXCEPTION 'Run as a superuser connected to the specified settlement database';
    END IF;
    IF target_schema = 'public' OR target_schema = 'information_schema' OR target_schema LIKE 'pg\_%'
       OR to_regclass(format('%I.b1_settlement_results', target_schema)) IS NULL THEN
        RAISE EXCEPTION 'Apply the results table in a dedicated settlement schema first';
    END IF;
    IF owner_role = '' OR owner_role = writer_role OR NOT EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname = writer_role AND rolcanlogin
    ) THEN
        RAISE EXCEPTION 'Specify a separate owner and an existing, unprivileged login role for the writer';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = owner_role) THEN
        EXECUTE format('CREATE ROLE %I NOLOGIN', owner_role);
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = owner_role
          AND (rolcanlogin OR rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls)
    )
       OR pg_has_role(writer_role, owner_role, 'MEMBER') THEN
        RAISE EXCEPTION 'The owner must be NOLOGIN and unavailable through writer role membership';
    END IF;
    SELECT datdba::regrole::text INTO database_owner FROM pg_database WHERE datname = target_db;
    IF current_setting('b1_settlement.transfer_database_owner')::boolean THEN
        IF database_owner = writer_role THEN
            EXECUTE format('ALTER DATABASE %I OWNER TO %I', target_db, owner_role);
        ELSIF database_owner <> owner_role THEN
            RAISE EXCEPTION 'Database owner is neither the writer nor the designated owner';
        END IF;
        EXECUTE format('REVOKE CREATE ON DATABASE %I FROM %I', target_db, writer_role);
        EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', target_db, writer_role);
    ELSIF database_owner = writer_role THEN
        RAISE EXCEPTION 'Writer owns the database; review the database owner transfer or use a separate writer';
    END IF;
END
$guard$;

ALTER SCHEMA :"settlement_schema" OWNER TO :"settlement_owner";
ALTER TABLE :"settlement_schema".b1_settlement_results OWNER TO :"settlement_owner";

REVOKE ALL ON SCHEMA :"settlement_schema" FROM :"settlement_writer";
GRANT USAGE ON SCHEMA :"settlement_schema" TO :"settlement_writer";
REVOKE ALL ON TABLE :"settlement_schema".b1_settlement_results FROM :"settlement_writer";
GRANT SELECT, INSERT ON TABLE :"settlement_schema".b1_settlement_results TO :"settlement_writer";

DO $permissions$
DECLARE
    target_schema text := current_setting('b1_settlement.schema');
    writer_role text := current_setting('b1_settlement.writer');
    result_table regclass := to_regclass(format('%I.b1_settlement_results', target_schema));
    access_role record;
    creatable_schema text;
BEGIN
    -- Include memberships even when their privileges require SET ROLE.
    FOR access_role IN
        SELECT * FROM pg_roles WHERE rolname = writer_role OR pg_has_role(writer_role, oid, 'MEMBER')
    LOOP
        IF access_role.rolsuper OR access_role.rolcreaterole OR access_role.rolcreatedb
           OR access_role.rolreplication OR access_role.rolbypassrls THEN
            RAISE EXCEPTION 'Writer or member role % has elevated role attributes', access_role.rolname;
        END IF;
        IF has_database_privilege(access_role.oid, current_database(), 'CREATE, CREATE WITH GRANT OPTION') THEN
            RAISE EXCEPTION 'Writer or member role % still has database CREATE', access_role.rolname;
        END IF;
        SELECT nspname INTO creatable_schema
        FROM pg_namespace
        WHERE nspname NOT LIKE 'pg\_%' AND nspname <> 'information_schema'
          AND has_schema_privilege(access_role.oid, oid, 'CREATE, CREATE WITH GRANT OPTION')
        ORDER BY nspname
        LIMIT 1;
        IF creatable_schema IS NOT NULL THEN
            RAISE EXCEPTION 'Writer or member role % still has CREATE on schema %', access_role.rolname, creatable_schema;
        END IF;
        IF has_schema_privilege(access_role.oid, target_schema, 'USAGE WITH GRANT OPTION')
           OR has_table_privilege(access_role.oid, result_table,
                'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, SELECT WITH GRANT OPTION, INSERT WITH GRANT OPTION')
           OR has_any_column_privilege(access_role.oid, result_table,
                'UPDATE, REFERENCES, SELECT WITH GRANT OPTION, INSERT WITH GRANT OPTION') THEN
            RAISE EXCEPTION 'Writer or member role % retains elevated result privileges', access_role.rolname;
        END IF;
    END LOOP;
    IF NOT has_database_privilege(writer_role, current_database(), 'CONNECT')
       OR NOT has_schema_privilege(writer_role, target_schema, 'USAGE')
       OR NOT has_table_privilege(writer_role, result_table, 'SELECT')
       OR NOT has_table_privilege(writer_role, result_table, 'INSERT') THEN
        RAISE EXCEPTION 'Writer must be able to connect, read, and insert settlement results';
    END IF;
END
$permissions$;

COMMIT;
