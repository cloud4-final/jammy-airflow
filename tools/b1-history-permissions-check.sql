-- Read-only before and after the B1 history migrations. Run with psql -X.
-- Supply history_database, history_schema and history_reader. The writer may still be pending.
\set ON_ERROR_STOP on
\if :{?history_writer}
\else
\set history_writer ''
\endif
BEGIN READ ONLY;
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL statement_timeout = '10s';

SELECT set_config('b1_history.database', :'history_database', true),
       set_config('b1_history.schema', :'history_schema', true);

DO $guard$
DECLARE
    target_schema text := current_setting('b1_history.schema');
BEGIN
    IF current_database() <> current_setting('b1_history.database') THEN
        RAISE EXCEPTION 'Connect to the designated B1 history database';
    END IF;
    IF target_schema IN ('', 'public', 'information_schema', 'settle_test')
       OR left(target_schema, 3) = 'pg_' THEN
        RAISE EXCEPTION 'Select a separate B1 history schema';
    END IF;
END
$guard$;

SELECT d.datname AS database, pg_get_userbyid(d.datdba) AS database_owner, current_user AS executor,
       current_setting('transaction_read_only')::boolean AS read_only,
       has_database_privilege(current_user, d.oid, 'CREATE') AS executor_can_create_schema,
       n.oid IS NOT NULL AS history_schema_exists, pg_get_userbyid(n.nspowner) AS history_schema_owner,
       has_schema_privilege(current_user, n.oid, 'CREATE') AS executor_can_create_history_tables
FROM pg_database AS d
LEFT JOIN pg_namespace AS n ON n.nspname = :'history_schema'
WHERE d.datname = current_database();

SELECT CASE
           WHEN :'history_writer' = '' THEN 'archive_writer_pending'
           WHEN :'history_writer' = :'history_reader' THEN 'same_login'
           WHEN writer.oid IS NULL OR reader.oid IS NULL THEN 'role_missing'
           WHEN NOT writer.rolcanlogin OR NOT reader.rolcanlogin THEN 'login_required'
           WHEN pg_has_role(writer.oid, reader.oid, 'MEMBER') OR pg_has_role(reader.oid, writer.oid, 'MEMBER')
               THEN 'roles_are_members'
           ELSE 'distinct_login_roles'
       END AS role_pair_status
FROM (VALUES (:'history_writer', :'history_reader')) AS roles(writer_name, reader_name)
LEFT JOIN pg_roles AS writer ON writer.rolname = roles.writer_name
LEFT JOIN pg_roles AS reader ON reader.rolname = roles.reader_name;

WITH roles (purpose, name) AS (
    VALUES ('archive writer', :'history_writer'), ('settlement reader', :'history_reader')
)
SELECT roles.purpose, roles.name, pg_roles.rolcanlogin AS login,
       has_database_privilege(pg_roles.oid, current_database(), 'CONNECT') AS db_connect,
       has_database_privilege(pg_roles.oid, current_database(), 'CREATE') AS db_create,
       has_schema_privilege(pg_roles.oid, ns.oid, 'CREATE') AS history_schema_create,
       has_schema_privilege(pg_roles.oid, ns.oid, 'USAGE') AS history_schema_usage,
       pg_roles.rolsuper AS superuser,
       ARRAY(
           SELECT elevated.rolname
           FROM pg_roles AS elevated
           WHERE pg_has_role(pg_roles.oid, elevated.oid, 'MEMBER')
             AND (elevated.rolsuper OR elevated.rolcreatedb OR elevated.rolcreaterole
                  OR elevated.rolreplication OR elevated.rolbypassrls
                  OR has_database_privilege(elevated.oid, current_database(), 'CREATE')
                  OR has_schema_privilege(elevated.oid, ns.oid, 'CREATE, USAGE WITH GRANT OPTION'))
           ORDER BY elevated.rolname
       ) AS elevated_role_paths
FROM roles
LEFT JOIN pg_roles ON pg_roles.rolname = roles.name
LEFT JOIN pg_namespace AS ns ON ns.nspname = :'history_schema'
ORDER BY roles.purpose;

WITH tables (schema_name, table_name) AS (
    VALUES (:'history_schema', 'b1_control_events'),
           (:'history_schema', 'b1_control_event_refs'),
           (:'history_schema', 'b1_control_event_quarantine'),
           ('settle_test', 'b1_settlement_results')
), roles (purpose, name) AS (
    VALUES ('archive writer', :'history_writer'), ('settlement reader', :'history_reader')
)
SELECT roles.purpose, tables.schema_name, tables.table_name,
       relation.oid IS NOT NULL AS table_exists,
       pg_get_userbyid(relation.relowner) AS owner,
       has_table_privilege(pg_roles.oid, relation.oid, 'SELECT') AS can_select,
       has_table_privilege(pg_roles.oid, relation.oid, 'INSERT') AS can_insert,
       has_any_column_privilege(pg_roles.oid, relation.oid, 'SELECT') AS can_select_any_column,
       has_any_column_privilege(pg_roles.oid, relation.oid, 'INSERT') AS can_insert_any_column,
       has_table_privilege(pg_roles.oid, relation.oid, 'UPDATE,DELETE,TRUNCATE')
           OR has_any_column_privilege(pg_roles.oid, relation.oid, 'UPDATE') AS can_edit_rows
FROM tables CROSS JOIN roles
LEFT JOIN pg_roles ON pg_roles.rolname = roles.name
LEFT JOIN pg_namespace AS ns ON ns.nspname = tables.schema_name
LEFT JOIN pg_class AS relation ON relation.relnamespace = ns.oid
    AND relation.relname = tables.table_name AND relation.relkind IN ('r', 'p')
ORDER BY tables.schema_name, tables.table_name, roles.purpose;

COMMIT;
