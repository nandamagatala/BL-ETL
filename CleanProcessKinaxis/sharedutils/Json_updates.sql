


UPDATE beliv_prd.synexis.batch_config
SET
    job_order = from_json(
        '[
          {
            "layer": "BRONZE",
            "jobs": [
              {
                "job_id": 295248585805575,
                "workflow_name": "wf_bronze_schedule_receipt_requisition"
              },
              {
                "job_id": 295086190266254,
                "workflow_name": "wf_bronze_sku_producing_plant"
              },
              {
                "job_id": 681103412317743,
                "workflow_name": "wf_bronze_synaxis_cost_per_unit"
              }
            ]
          }
        ]',
        'ARRAY<STRUCT<
            layer STRING,
            jobs ARRAY<STRUCT<
                job_id BIGINT,
                workflow_name STRING
            >>
        >>'
    ),
    updated_at = current_timestamp()
WHERE batch_id = 'Synexis_Daily_Batch_3_7_7';


UPDATE beliv_prd.synexis.workflow_params
SET params_json = to_json(
    transform_values(
        from_json(params_json, 'map<string,string>'),
        (k, v) -> CASE
                    WHEN v LIKE '%beliv_prd%' 
                    THEN regexp_replace(v, 'beliv_prd', 'beliv_qa')
                    ELSE v
                  END
    )
)
WHERE env = 'qa'
  AND is_current = 'true';


UPDATE beliv_prd.synexis.workflow_params
SET params_json = to_json(
    transform_values(
        from_json(params_json, 'map<string,string>'),
        (k, v) -> CASE 
                    WHEN k = 'workflow_name' AND v = 'synaxis_cost_per_unit_silver' THEN 'wf_silver_synaxis_cost_per_unit'
                    ELSE v
                  END
    )
)
-- select * from beliv_prd.synexis.workflow_params
WHERE task_name LIKE '%silver_synaxis_cost_per_unit%'
  AND is_current = 'true';


  UPDATE beliv_prd.synexis.workflow_params
SET params_json = to_json(
    transform_values(
        from_json(params_json, 'map<string,string>'),
        (k, v) -> CASE
                    WHEN k = 'workflow_config'
                    THEN 'beliv_dev.synexis.workflow_config'
                    WHEN k = 'workflow_execution_log'
                    THEN 'beliv_dev.synexis.workflow_execution_log'
                    ELSE v
                  END
    )
)
WHERE task_name LIKE 'upload%'
and env = "dev"
  AND is_current = 'true';



 UPDATE beliv_prd.synexis.workflow_params
SET params_json = to_json(
    map_concat(
        from_json(params_json, 'map<string,string>'),
        map(
            'workflow_config', 'beliv_prd.synexis.workflow_execution_log',
            'workflow_execution_log', 'beliv_prd.synexis.workflow_config'
        )
    )
)
-- select * from beliv_prd.synexis.workflow_params
WHERE task_name LIKE 'upload%'
and env = "prd"
  AND is_current = 'true';



UPDATE beliv_prd.synexis.workflow_params_prd
SET params_json = to_json(
    transform_values(
        from_json(params_json, 'map<string,string>'),
        (k, v) -> CASE
                    -- Replace environment references in values
                    WHEN v LIKE '%BLVT04_QA001/Extract/Beliv%' THEN regexp_replace(v, 'BLVT04_QA001/Extract/Beliv', 'BLVP02_PRD01/Extract/Beliv')
                    ELSE v
                  END
    )
)
-- select * from beliv_prd.synexis.workflow_params_prd
WHERE env = "prd"
  AND is_current = 'true';


UPDATE beliv_prd.synexis.workflow_params
SET params_json = to_json(
    transform_values(
        from_json(params_json, 'map<string,string>'),
        (k, v) -> CASE 
                    WHEN k = 'target_table' THEN 'beliv_dev.synexis.gold_customer_price'
                    ELSE v
                  END
    )
)

