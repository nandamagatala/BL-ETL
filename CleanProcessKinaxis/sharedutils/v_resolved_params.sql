CREATE OR REPLACE VIEW beliv_prd.synexis.v_resolved_params AS
(
  -- base dev only
  SELECT
    w.job_id,
    w.workflow_name,
    dp.env,
    dp.task_name,
    from_json(dp.params_json, 'MAP<STRING, STRING>') AS final_params_map
  FROM beliv_dev.synexis.workflow_config w
  JOIN beliv_prd.synexis.workflow_params dp
    ON w.job_id = dp.workflow_id AND dp.env = 'dev' AND dp.is_current

  UNION ALL

  -- dev + overrides (prod/qa etc.)
  SELECT
    w.job_id,
    w.workflow_name,
    ov.env,
    COALESCE(ov.task_name, dp.task_name) AS task_name,
    map_concat(
      map_from_entries(
        filter(
          map_entries(from_json(dp.params_json, 'MAP<STRING, STRING>')),
          (entry -> NOT array_contains(
              map_keys(from_json(ov.params_json, 'MAP<STRING, STRING>')),
              entry.key
          ))
        )
      ),
      from_json(ov.params_json, 'MAP<STRING, STRING>')
    ) AS final_params_map
  FROM beliv_dev.synexis.workflow_config w
  JOIN beliv_prd.synexis.workflow_params dp
    ON w.job_id = dp.workflow_id AND dp.env = 'dev' AND dp.is_current
  JOIN beliv_prd.synexis.workflow_params ov
    ON w.job_id = ov.workflow_id
   AND dp.task_name = ov.task_name
   AND ov.env <> 'dev'
   AND ov.is_current
);
