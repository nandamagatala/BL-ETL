import os
import json
import logging
import datetime
import azure.functions as func
import databricks.sql as sql
import requests
from dotenv import load_dotenv
import time
import re


load_dotenv()

# --------------------------- Databricks DB Connection ---------------------------
def get_db_connection():
    # server_hostname = os.environ.get("SYNEXYS_DATABRICKS_SERVER_HOSTNAME")
    # http_path =os.environ.get("SYNEXYS_DATABRICKS_HTTP_PATH")
    # token = os.environ.get("SYNEXYS_DATABRICKS_ACCESS_TOKEN")

    server_hostname = 'adb-2702793180102599.19.azuredatabricks.net'
    http_path = '/sql/1.0/warehouses/87c4789c76dbf319'
    token = 'dapi101b6c0e7574af7ab141618e41225e4c-3'

    return sql.connect(server_hostname=server_hostname, http_path=http_path, access_token=token)




# --------------------------- Fetch Job ID and Truncate Table ---------------------------
def get_job_id_for_workflow(workflow_name: str):
    """
    Fetch the job_id for a given workflow from workflow_config.
    If workflow_name starts with 'wf_', remove it and truncate the corresponding table.
    Example:
        workflow_name = 'wf_customer_master' -> table_name = 'customer_master'
    """

    query = """
        SELECT job_id
        FROM beliv_prd.synexis.workflow_config
        WHERE workflow_name = ?
          AND active_flag = true
        LIMIT 1
    """

    with get_db_connection() as conn, conn.cursor() as cursor:
        # Fetch job_id
        cursor.execute(query, (workflow_name,))
        row = cursor.fetchone()
        if not row:
            raise ValueError(f"No active job_id found for workflow_name={workflow_name}")
        job_id = row[0]

        # Derive table name by removing 'wf_' prefix if present
        table_name = workflow_name[3:] if workflow_name.startswith("wf_") else workflow_name

        # Construct full table name (schema.table)
        full_table_name = f"beliv_prd.synexis.{table_name}"

        # Truncate the target table
        truncate_query = f"TRUNCATE TABLE {full_table_name}"
        cursor.execute(truncate_query)
        conn.commit()

        print(f"✅ Table {full_table_name} truncated successfully.")
        return job_id


from datetime import datetime


# -------------------- Function Using Passed Cursor --------------------
def get_source_path_for_table(table_name: str) -> dict:
    """
    Fetches target_path for the given table name from Databricks SQL,
    appends the current date in /YYYY/MM/DD/ format, and returns a JSON key-value pair.

    Example return:
        {"source_path": "/path/from/db/2025/10/13/"}
    """
    print(f"[DEBUG] Entered get_source_path_for_table with table_name={table_name}")

    query = """
        SELECT target_folder_path_adls
        FROM beliv_prd.synexis.file_ingestion_config
        WHERE destination_table = ?
    """
    print(f"[DEBUG] Prepared query: {query.strip()}")

    with get_db_connection() as conn, conn.cursor() as cursor:
        print("[DEBUG] Connection and cursor established")
        cursor.execute(query, (table_name,))
        print(f"[DEBUG] Executed query with parameter: {table_name}")
        result = cursor.fetchone()
        print(f"[DEBUG] Query result: {result}")

    if not result:
        print(f"[DEBUG] No target path found for table_name={table_name}, returning empty dict")
        return {}

    target_path = result[0].rstrip("/")  # remove trailing slash if any
    print(f"[DEBUG] Fetched target_path: {target_path}")

    # Append date in /YYYY/MM/DD format
    today = datetime.today()
    dated_path = f"{target_path}/{today.year}/{today.month:02d}/{today.day:02d}/"
    print(f"[DEBUG] Appended date, final source_path: {dated_path}")

    return {"source_path": dated_path}



# --------------------------- Fetch Params from View -----------------------------
def get_params_from_view(workflow_id: str, env: str, task_name: str = None):
    query = f"""
        SELECT task_name, final_params_map
        FROM beliv_prd.synexis.v_resolved_params
        WHERE workflow_name = ? AND env = ?
        {"AND task_name = ?" if task_name else ""}
    """

    # Print query + params before execution
    params = (workflow_id, env, task_name) if task_name else (workflow_id, env)
    print("Executing query:")
    print(query.strip())
    print("With parameters:", params)

    with get_db_connection() as conn, conn.cursor() as cursor:
        cursor.execute(query, params)
        rows = cursor.fetchall()

        print("Query result:", rows)

        if not rows:
            return None

        # task_name → params map
        return {row[0]: row[1] for row in rows}


# --------------------------- Trigger Databricks Job -----------------------------
def trigger_databricks_job(workflow_name: str, env: str, task_params: dict, batch_id: str):
    databricks_instance = 'https://adb-2702793180102599.19.azuredatabricks.net'
    databricks_token = 'dapi101b6c0e7574af7ab141618e41225e4c-3'

    if not databricks_instance or not databricks_token:
        raise ValueError("Databricks instance or token is missing")

    job_id = get_job_id_for_workflow(workflow_name)
    print(f"[DEBUG] Resolved job_id = {job_id} for workflow = {workflow_name}")

    # Start building notebook_params with job-wide parameters
    notebook_params = {
        "workflow_name": workflow_name,
        "env": env,
        "batch_execution_id": batch_id,
        "workflow_job_id": str(job_id)
    }

    # ------------------ Extract table name from workflow name ------------------
    # Example: workflow_name = "wf_bronze_schedule_receipt_requisition"
    if workflow_name.lower().startswith("wf_"):
        table_name = workflow_name[3:]  # remove the 'wf_' prefix
    else:
        table_name = workflow_name  # fallback, in case format differs

    print(f"[INFO] Extracted table name: {table_name}")

    # ------------------ Conditionally fetch source_path ------------------
    if re.search(r"bronze|silver", table_name, re.IGNORECASE):
        source_path_dict = get_source_path_for_table(table_name)

        # Merge only if result exists
        if source_path_dict:
            notebook_params.update(source_path_dict)
    else:
        print(f"[INFO] Skipping source_path fetch — table '{table_name}' is not bronze/silver")

    print(notebook_params)

    print(f"[DEBUG] Initial notebook_params = {json.dumps(notebook_params, indent=2)}")
    print(f"[DEBUG] Raw task_params = {task_params}")

    for task_key, params in task_params.items():
        if not params:
            print(f"[DEBUG] Skipping task `{task_key}` – no parameters provided")
            continue

        for param_name, param_value in params:
            if param_name in notebook_params:
                print(f"[DEBUG] Overwriting parameter `{param_name}` from task `{task_key}`")
            notebook_params[param_name] = param_value

    payload = {
        "job_id": int(job_id),
        "notebook_params": notebook_params
    }

    print(f"[DEBUG] Final payload to Databricks API:\n{json.dumps(payload, indent=2)}")

    headers = {
        "Authorization": f"Bearer {databricks_token}",
        "Content-Type": "application/json"
    }

    print(f"[DEBUG] Request URL: {databricks_instance}/api/2.1/jobs/run-now")
    print(f"[DEBUG] Request headers: {headers}")

    response = requests.post(
        f"{databricks_instance}/api/2.1/jobs/run-now",
        json=payload,
        headers=headers,
        verify=False
    )

    print(f"[DEBUG] Response Status Code: {response.status_code}")
    print(f"[DEBUG] Response Text: {response.text}")

    response.raise_for_status()
    return response.json()


#=======================================================

# --------------------------- Batch Starter -----------------------------

import uuid
import json
from datetime import datetime

def start_batch(batch_json):
    # Generate unique batch_id
    batch_id = f"BATCH_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
    batch_name = "DAILY-LOAD-12345"   # hardcoded as per requirement
    workflows = batch_json["workflows"]

    with get_db_connection() as conn, conn.cursor() as cursor:
        # Insert batch record only
        cursor.execute("""
            INSERT INTO beliv_prd.synexis.batch_execution_log
            (batch_execution_id, batch_name, start_time, status,
             total_workflows, successful_workflows, failed_workflows,
             skipped_workflows, last_updated_at)
            VALUES (?, ?, current_timestamp(), 'Running', ?, 0, 0, 0, current_timestamp())
        """, (batch_id, batch_name, len(workflows)))
        conn.commit()

    # Enrich workflow params with batch info
    enriched_workflows = []
    for wf in workflows:
        enriched_params = {
            "workflow_id": wf["workflow_id"],
            "env": wf["env"],
            "batch_id": batch_id,
            "batch_name": batch_name
        }
        enriched_workflows.append(enriched_params)

    return enriched_workflows

import time
import logging



# --------------------------- Iterate Over Workflows -----------------------------
def trigger_all_workflows(workflows: list, wait_seconds: int = 0):
    """
    Trigger all workflows sequentially with an optional wait time between each execution.

    Args:
        workflows (list): List of workflow dicts with keys (workflow_id, env, batch_id, etc.).
        wait_seconds (int, optional): Wait time in seconds between workflow executions. Default = 0 (no wait).
    """
    results = []
    for idx, wf in enumerate(workflows, start=1):
        workflow_id = wf["workflow_id"]
        env = wf["env"]
        batch_id = wf["batch_id"]

        # Use the whole wf dict as task_params (it already has workflow_id, env, batch_id, batch_name)
        task_params = dict(wf)

        # Fetch parameters (single task or all tasks)
        params_map = get_params_from_view(workflow_id, env)

        print(params_map)

        if not params_map:
            return func.HttpResponse(
                f"No parameters found for workflow_id={workflow_id}, env={env}",
                status_code=404
            )

        logging.info(f"🚀 Triggering workflow {workflow_id} for batch {batch_id}")
        result = trigger_databricks_job(workflow_id, env, params_map, batch_id)
        results.append({
            "workflow_id": workflow_id,
            "batch_id": batch_id,
            "response": result
        })

        # Apply wait if not the last workflow
        if wait_seconds > 0 and idx < len(workflows):
            logging.info(f"⏳ Waiting {wait_seconds} seconds before triggering next workflow...")
            time.sleep(wait_seconds)

    return results



#==========================================

# --------------------------- Azure Function Entry -------------------------------
def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("Starting workflow trigger process")

    try:
        body = req.get_json()
        print(body)
    except ValueError:
        return func.HttpResponse("Invalid JSON input.", status_code=400)


    workflow_id = body.get("workflow_id")
    env = body.get("env", "dev")
    task_name = body.get("task_name")

    if not workflow_id:
        return func.HttpResponse("workflow_id is required.", status_code=400)

    try:
        # Fetch parameters (single task or all tasks)
        params_map = get_params_from_view(workflow_id, env, task_name)

        print(params_map)

        if not params_map:
            return func.HttpResponse(
                f"No parameters found for workflow_id={workflow_id}, env={env}, task_name={task_name}",
                status_code=404
            )

        # ✅ Send everything in one call to orchestrator job
        resp = trigger_databricks_job(workflow_id, env, params_map)

        return func.HttpResponse(
            json.dumps({"status": "success", "response": resp}, default=str),
            status_code=200,
            mimetype="application/json"
        )

    except Exception as e:
        logging.error("Error triggering Databricks job", exc_info=True)
        return func.HttpResponse(f"Failed: {str(e)}", status_code=500)

# --------------------------- Local Testing -------------------------------------



import json
import logging
import sys

# --------------------------- Main Entry Point ---------------------------
if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[logging.StreamHandler(sys.stdout)]
    )

    logging.info("🚀 Workflow Orchestration Started")

    try:
        # ---------------- Configurable Parameters ----------------
        workflow_list = [
            # "wf_bronze_schedule_receipt_requisition"
            # "wf_bronze_sku_producing_plant",
            # "wf_bronze_synaxis_cost_per_unit",
            # "wf_silver_bill_of_material",
            # "wf_silver_work_holidays",
            # "wf_silver_calendar",
            # "wf_silver_id_pricing",
            # "wf_silver_initial_inventory"
            # "wf_silver_inventory_policy",
            # "wf_silver_masterplan_procurement"
            # "wf_silver_schedule_receipt_requisition",
            # "wf_silver_sku_producing_plant",
            # "wf_silver_synaxis_cost_per_unit",
            "wf_gold_part_master",
            # "wf_gold_site_master",
            # "wf_gold_customer_master"
            # "wf_gold_part_uom_conversion",
            # "wf_gold_currency_conversion_actual",
            # "wf_gold_currency_conversion_forecast",
            # "wf_gold_unit_of_measure",
            # "wf_gold_CustomerPrice",
            # "wf_gold_partcustomer"
            # "wf_gold_historical_demand_actual",
            # "wf_gold_sellin_nocbc"
            # "wf_gold_onhand",
            # "wf_gold_stockout",
            # "wf_gold_calendar_date_dim",
            # "wf_gold_supplier",
            # "wf_gold_part_source_make",
            # "wf_gold_part_source_buy",
            # "wf_gold_part_source_transfer",
            # "wf_gold_part_source",
            # "wf_gold_part_supplier_mapping",
            # "wf_gold_ScheduledReceiptRequisition",
            # "wf_gold_bill_of_material"

        ]
        env = "qa"             # Configurable environment
        wait_time = 0         # Seconds gap between workflow executions

        # ---------------- Build batch_json dynamically ----------------
        batch_json = {
            "workflows": [{"workflow_id": wf, "env": env} for wf in workflow_list]
        }

        # ---------------- Start Batch ----------------
        enriched_ip = start_batch(batch_json)
        logging.info(f"Enriched Input: {json.dumps(enriched_ip, indent=2)}")

        # ---------------- Trigger Workflows ----------------
        results = trigger_all_workflows(enriched_ip, wait_seconds=wait_time)

        # ---------------- Final Status ----------------
        logging.info("✅ All workflows executed successfully.")
        logging.info(json.dumps(results, indent=2))

    except Exception as e:
        logging.error(f"❌ Workflow orchestration failed: {str(e)}", exc_info=True)
        sys.exit(1)


#
#
# if __name__ == "__main__":
#     print("hi")
#
#     # ---------------- Configurable Parameters ----------------
#     workflow_list = [
#         "wf_gold_customer_master",
#         "wf_gold_CustomerPrice",
#         "wf_gold_partcustomer"
#         # "wf_gold_site_master",
#         # "wf_gold_unit_of_measure",
#         # "wf_gold_part_master"
#     ]
#     env = "dev"  # Configurable environment
#     wait_time = 120  # seconds gap between each workflow execution
#
#     # ---------------- Build batch_json dynamically ----------------
#     batch_json = {
#         "workflows": [{"workflow_id": wf, "env": env} for wf in workflow_list]
#     }
#
#     # ---------------- Start Batch ----------------
#     enriched_ip = start_batch(batch_json)
#     print(f"Enriched Input: {json.dumps(enriched_ip, indent=2)}")
#
#     resp = trigger_all_workflows(enriched_ip)
#
#     # ---------------- Trigger Workflows Sequentially ----------------
#     # Normalize enriched_ip
#     # if isinstance(enriched_ip, list):
#     #     enriched_ip = {"workflows": enriched_ip}
#
#     # responses = []
#     # for wf in batch_json["workflows"]:
#     #     single_batch_json = {"workflows": [wf]}
#     #     enriched_ip = start_batch(single_batch_json)
#     #
#     #     print(f"--- Executing {wf['workflow_id']} ---")
#     resp = trigger_all_workflows(enriched_ip)
#         # responses.extend(resp)
#         # print(f"Waiting {wait_time} seconds before next workflow...")
#         # time.sleep(wait_time)
#
#     # ---------------- Final Output ----------------
#     print("Final responses:")
#     print(json.dumps(responses, indent=2))
#
# if __name__ == "__main__":
#     print("hi")
#
#     workflow_list = [
#         "wf_gold_customer_master",
#         "wf_gold_CustomerPrice",
#         "wf_gold_partcustomer",
#         "wf_gold_site_master",
#         "wf_gold_unit_of_measure"
#     ]
#
#     batch_json= {"workflows": [
#         {
#             "workflow_id": "wf_gold_CustomerPrice",
#             "env": "dev",
#         }
#         # ,
#         # {
#         #     "workflow_id": "wf_gold_currency_conversion_actual",
#         #     "env": "prod",
#         # }
#     ]}
#
#     enriched_ip = start_batch(batch_json)
#     print(enriched_ip)
#
#     responses = trigger_all_workflows(enriched_ip)
#     print(json.dumps(responses, indent=2))

    # class DummyRequest:
    #     def __init__(self, body=None):
    #         self._body = json.dumps(body or {}).encode()
    #     def get_json(self):
    #         return json.loads(self._body.decode())
    # print("before test")
    #
    # test_input = {
    #     "workflow_id": "wf_gold_unit_of_measure",
    #     "env": "prod"
    #     # "task_name": "task1_load_gold"   # comment for full workflow
    # }
    # dummy_req = DummyRequest(body=test_input)
    # resp = main(dummy_req)
    # print("Status Code:", resp.status_code)
    # print("Body:", resp.get_body().decode())

