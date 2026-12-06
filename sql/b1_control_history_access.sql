-- Run after the base history and quarantine migrations in the designated database.
-- Supply history_database, history_schema, history_writer, and history_reader as psql variables.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL lock_timeout = '5s';

SELECT set_config('b1_history.database', :'history_database', true),
       set_config('b1_history.schema', :'history_schema', true),
       set_config('b1_history.writer', :'history_writer', true),
       set_config('b1_history.reader', :'history_reader', true);

DO $guard$
DECLARE
    target_schema text := current_setting('b1_history.schema');
    writer_role text := current_setting('b1_history.writer');
    reader_role text := current_setting('b1_history.reader');
BEGIN
    IF current_database() <> current_setting('b1_history.database') THEN
        RAISE EXCEPTION 'Connect to the designated B1 history database';
    END IF;
    IF target_schema = '' OR target_schema IN ('public', 'information_schema') OR left(target_schema, 3) = 'pg_' THEN
        RAISE EXCEPTION 'Use a dedicated B1 history schema';
    END IF;
    IF to_regclass(format('%I.b1_control_events', target_schema)) IS NULL
       OR to_regclass(format('%I.b1_control_event_refs', target_schema)) IS NULL
       OR to_regclass(format('%I.b1_control_event_quarantine', target_schema)) IS NULL THEN
        RAISE EXCEPTION 'Apply both B1 history migrations before granting access';
    END IF;
    IF writer_role = reader_role OR (SELECT count(*) FROM pg_roles
        WHERE rolcanlogin AND rolname IN (writer_role, reader_role)) <> 2 THEN
        RAISE EXCEPTION 'Supply two distinct existing login roles';
    END IF;
    IF pg_has_role(writer_role, reader_role, 'MEMBER') OR pg_has_role(reader_role, writer_role, 'MEMBER') THEN
        RAISE EXCEPTION 'History writer and reader must have independent memberships';
    END IF;
END
$guard$;

REVOKE ALL ON TABLE
    :"history_schema".b1_control_events, :"history_schema".b1_control_event_refs,
    :"history_schema".b1_control_event_quarantine
FROM PUBLIC, :"history_writer", :"history_reader";

GRANT USAGE ON SCHEMA :"history_schema" TO :"history_writer", :"history_reader";
GRANT SELECT, INSERT ON TABLE
    :"history_schema".b1_control_events, :"history_schema".b1_control_event_refs,
    :"history_schema".b1_control_event_quarantine
TO :"history_writer";
GRANT SELECT ON TABLE :"history_schema".b1_control_events, :"history_schema".b1_control_event_refs
TO :"history_reader";

DO $verify$
DECLARE
    target_schema text := current_setting('b1_history.schema');
    writer_role text := current_setting('b1_history.writer');
    reader_role text := current_setting('b1_history.reader');
    app_role text;
    access_role record;
    table_name text;
    history_table regclass;
    no_write_or_grant constant text :=
        'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, SELECT WITH GRANT OPTION, INSERT WITH GRANT OPTION';
BEGIN
    FOREACH app_role IN ARRAY ARRAY[writer_role, reader_role] LOOP
        IF NOT has_database_privilege(app_role, current_database(), 'CONNECT')
           OR NOT has_schema_privilege(app_role, target_schema, 'USAGE') THEN
            RAISE EXCEPTION '% needs existing database CONNECT and history schema USAGE', app_role;
        END IF;
        FOR access_role IN SELECT * FROM pg_roles WHERE pg_has_role(app_role, oid, 'MEMBER') LOOP
            IF access_role.rolsuper OR access_role.rolcreatedb OR access_role.rolcreaterole
              OR access_role.rolreplication OR access_role.rolbypassrls
              OR has_database_privilege(access_role.oid, current_database(), 'CREATE')
              OR has_schema_privilege(access_role.oid, target_schema, 'CREATE, USAGE WITH GRANT OPTION') THEN
                RAISE EXCEPTION 'Privileged role or schema access for % via %', app_role, access_role.rolname;
            END IF;
            FOREACH table_name IN ARRAY ARRAY[
                'b1_control_events', 'b1_control_event_refs', 'b1_control_event_quarantine'
            ] LOOP
                history_table := to_regclass(format('%I.%I', target_schema, table_name));
                IF access_role.rolname = app_role AND (
                    (app_role = writer_role AND (
                        NOT has_table_privilege(app_role, history_table, 'SELECT')
                        OR NOT has_table_privilege(app_role, history_table, 'INSERT')
                    )) OR (app_role = reader_role AND table_name <> 'b1_control_event_quarantine'
                        AND NOT has_table_privilege(app_role, history_table, 'SELECT'))
                ) THEN
                    RAISE EXCEPTION 'Required history access was not granted to % on %', app_role, history_table;
                END IF;
                IF has_table_privilege(access_role.oid, history_table, no_write_or_grant)
                   OR has_any_column_privilege(access_role.oid, history_table,
                        'UPDATE, REFERENCES, SELECT WITH GRANT OPTION, INSERT WITH GRANT OPTION') THEN
                    RAISE EXCEPTION '% has elevated privileges on % via %', app_role, history_table, access_role.rolname;
                END IF;
                IF app_role = reader_role AND (
                    has_any_column_privilege(access_role.oid, history_table, 'INSERT')
                    OR (table_name = 'b1_control_event_quarantine'
                        AND has_any_column_privilege(access_role.oid, history_table, 'SELECT'))
                ) THEN
                    RAISE EXCEPTION 'Reader has unexpected access on % via %', history_table, access_role.rolname;
                END IF;
            END LOOP;
        END LOOP;
    END LOOP;
END
$verify$;

COMMIT;
