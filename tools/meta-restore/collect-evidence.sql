-- Only execution metadata is included. No run conf, credentials, or Variables.
WITH target_dags(dag_id) AS (
    VALUES ('b1_control_history'), ('b1_settlement')
),
selected_runs AS (
    SELECT target.dag_id, latest.run_id, latest.state,
           COALESCE(tasks.instances, '[]'::jsonb) AS tasks
    FROM target_dags AS target
    LEFT JOIN LATERAL (
        SELECT run_id, state
        FROM public.dag_run
        WHERE dag_id = target.dag_id AND state IN ('success', 'failed')
        ORDER BY end_date DESC NULLS LAST, id DESC
        LIMIT 1
    ) AS latest ON true
    LEFT JOIN LATERAL (
        SELECT jsonb_agg(
            jsonb_build_object('task_id', task_id, 'map_index', map_index,
                               'state', state, 'try_number', try_number)
            ORDER BY task_id COLLATE "C", map_index
        ) AS instances
        FROM public.task_instance
        WHERE dag_id = target.dag_id AND run_id = latest.run_id
    ) AS tasks ON true
),
run_history AS (
    SELECT count(*) AS rows, encode(sha256(convert_to(COALESCE(jsonb_agg(
        jsonb_build_array(id, dag_id, run_id, state, run_type,
                          extract(epoch FROM logical_date), extract(epoch FROM start_date),
                          extract(epoch FROM end_date))
        ORDER BY id
    ), '[]'::jsonb)::text, 'UTF8')), 'hex') AS fingerprint
    FROM public.dag_run
),
task_history AS (
    SELECT count(*) AS rows, encode(sha256(convert_to(COALESCE(jsonb_agg(
        jsonb_build_array(dag_id, run_id, task_id, map_index, state, try_number,
                          extract(epoch FROM start_date), extract(epoch FROM end_date))
        ORDER BY dag_id COLLATE "C", run_id COLLATE "C", task_id COLLATE "C", map_index
    ), '[]'::jsonb)::text, 'UTF8')), 'hex') AS fingerprint
    FROM public.task_instance
)
SELECT jsonb_build_object(
    'format_version', 2,
    'alembic_versions', COALESCE(
        (SELECT jsonb_agg(version_num ORDER BY version_num COLLATE "C") FROM public.alembic_version),
        '[]'::jsonb
    ),
    'dag_run_count', run_history.rows,
    'task_instance_count', task_history.rows,
    'dag_run_sha256', run_history.fingerprint,
    'task_instance_sha256', task_history.fingerprint,
    'ready', (SELECT bool_and(run_id IS NOT NULL AND jsonb_array_length(tasks) > 0) FROM selected_runs),
    'runs', (SELECT jsonb_agg(to_jsonb(selected_runs) ORDER BY dag_id COLLATE "C") FROM selected_runs)
)
\if :{?source_snapshot_id}
    || jsonb_build_object(
        'snapshot_id', :'source_snapshot_id',
        'snapshot_started_at', to_char(transaction_timestamp() AT TIME ZONE 'UTC',
                                       'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
    )
\endif
FROM run_history CROSS JOIN task_history;
