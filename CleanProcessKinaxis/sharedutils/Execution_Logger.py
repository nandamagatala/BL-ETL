from typing import Dict, List, Optional
from pyspark.sql import SparkSession
from datetime import datetime
from pyspark.sql.functions import current_timestamp
import uuid
import json
import time
import logging
from tenacity import retry, stop_after_attempt, wait_fixed

class ExecutionLogger():
    def __init__(self, spark, env_mode, globallog):
        self.spark = spark
        self.globallog = globallog
        self.VALID_STATUSES = {'Started', 'Running', 'Success', 'Failed', 'Skipped'}

        self.TABLE_CONFIGS = {
            "kvBelivDataDev": {
                "batch_execution_log":       "beliv_dev.synexis.batch_execution_log",
                "workflow_execution_log":    "beliv_dev.synexis.workflow_execution_log",
                "workflow_task_execution_log": "beliv_dev.synexis.workflow_task_execution_log",
                "data_event_log":            "beliv_dev.synexis.data_event_log",
                "event_catalog":            "beliv_dev.synexis.event_catalog"
            },
            "kvBelivDataProd": {
                "batch_execution_log":       "beliv_prd.synexis.batch_execution_log",
                "workflow_execution_log":    "beliv_prd.synexis.workflow_execution_log",
                "workflow_task_execution_log": "beliv_prd.synexis.workflow_task_execution_log",
                "data_event_log":            "beliv_prd.synexis.data_event_log",
                "event_catalog":            "beliv_prd.synexis.event_catalog"
            }
        }

        if env_mode not in self.TABLE_CONFIGS:
            raise ValueError(f"Invalid environment: {env_mode}")
        self.TABLES = self.TABLE_CONFIGS[env_mode]

        self.batch_execution_log = self.TABLES["batch_execution_log"]
        self.workflow_execution_log = self.TABLES["workflow_execution_log"]
        self.workflow_task_execution_log = self.TABLES["workflow_task_execution_log"]
        self.data_event_log = self.TABLES["data_event_log"]
        self.event_catalog = self.TABLES["event_catalog"]

        self.EVENT_CATALOG_PATH = "/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/sharedutils/event_catalog.json"
        self.ETL_EVENT_CATALOG = self._load_event_catalog(self.EVENT_CATALOG_PATH)

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(30))
    def _load_event_catalog(self, path: str) -> Dict:
        try:
            with open(path.replace("file:", ""), "r") as f:
                catalog = json.load(f)
                self.globallog.info(f"Loaded event catalog from {path}", ignore=False)
                return catalog
        except Exception as e:
            self.globallog.error(f"Failed to load event catalog from {path}: {str(e)}", ignore=False)
            raise RuntimeError(f"Failed to load event catalog from {path}: {e}")


    @retry(stop=stop_after_attempt(5), wait=wait_fixed(30))
    def log_data_event(self, event_code, task_execution_id, table_name, column_name, record_payload, event_time, error_message):
        try:
            event_meta = self.ETL_EVENT_CATALOG.get(event_code)
            if not event_meta:
                raise ValueError(f"Invalid or unknown event_code: {event_code}")

            payload = {
                "event_id": str(uuid.uuid4()),
                "event_code": event_code,
                "event_message": event_meta["event_message"],
                "info_type": event_meta["info_type"],
                "error_type": event_meta["error_type"],
                "severity": event_meta["severity"],
                "task_execution_id": task_execution_id,
                "table_name": table_name,
                "column_name": column_name,
                "record_payload": json.dumps(record_payload),
                "error_message": error_message,
                "event_time": event_time,
                "last_updated_at": datetime.utcnow()
            }

            self.globallog.info(f"Logging data event {event_code} for task {task_execution_id}", ignore=False)
            self._log_event(self.data_event_log, payload, "insert", ["event_id"], [])

        except Exception as e:
            self.globallog.error(f"Error logging data event {event_code}: {str(e)}", ignore=False)
            raise

    import time
    from delta.tables import DeltaTable
    from pyspark.sql.utils import AnalysisException

    def _safe_merge_with_retry(delta_table: DeltaTable, source_df, condition, update_expr, max_attempts=5, base_sleep=2):
        attempt = 1
        while True:
            try:
                delta_table.alias("target") \
                    .merge(source_df.alias("source"), condition) \
                    .whenMatchedUpdate(set=update_expr) \
                    .execute()
                return
            except Exception as e:
                # Delta concurrency conflict typically surfaces as AnalysisException or a specific message
                msg = str(e).lower()
                is_concurrent = "concurrentappend" in msg or "concurrent" in msg or "files were added to the root of the table" in msg
                if not is_concurrent or attempt >= max_attempts:
                    # re-raise the original exception for non-concurrency or if max attempts exceeded
                    raise
                sleep_for = base_sleep * (2 ** (attempt - 1))
                # optional jitter
                sleep_for = sleep_for + (0.1 * attempt)
                time.sleep(sleep_for)
                attempt += 1

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(30))
    def _log_event(self, table_name, payload, mode="insert", match_keys=None, exclude_columns=None):
        try:
            if not payload:
                raise ValueError("Payload cannot be empty.")

            if 'status' in payload and payload['status'] not in self.VALID_STATUSES:
                raise ValueError(f"Invalid status '{payload['status']}'. Must be one of {self.VALID_STATUSES}")

            self.globallog.info(f"Logging to table {table_name} with mode={mode}", ignore=False)

            payload_df = self.spark.createDataFrame([payload])
            target_schema = self.spark.table(table_name).schema
            payload_df = payload_df.selectExpr(*[
                f"cast({field.name} as {field.dataType.simpleString()}) as {field.name}"
                for field in target_schema
                if field.name not in exclude_columns
            ])

            if mode == "insert":
                payload_df = payload_df.withColumn("last_updated_at", current_timestamp())
                payload_df.write.format("delta").mode("append").saveAsTable(table_name)

            elif mode == "update":
                if not match_keys:
                    raise ValueError("match_keys must be provided for update mode.")

                from delta.tables import DeltaTable
                source_df = payload_df.withColumn("last_updated_at", current_timestamp())
                delta_table = DeltaTable.forName(self.spark, table_name)
                condition = " AND ".join([f"target.{key} = source.{key}" for key in match_keys])
                exclude = set(exclude_columns) if exclude_columns else set()
                update_expr = {
                    col: f"source.{col}" for col in payload.keys()
                    if col not in exclude
                }
                update_expr["last_updated_at"] = "source.last_updated_at"
                

                self._safe_merge_with_retry(delta_table, source_df, condition, update_expr, max_attempts=5, base_sleep=30)

            else:
                raise ValueError("Unsupported mode. Use 'insert' or 'update'.")

        except Exception as e:
            self.globallog.error(f"Failed to log event to table {table_name}: {str(e)}", ignore=False)
            raise

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(30))
    def log_task_execution_start(self, batch_execution_id, workflow_execution_id, task_name, start_time):
        task_execution_id = str(uuid.uuid4())

        payload = {
            "task_execution_id": task_execution_id,
            "batch_execution_id": batch_execution_id,
            "workflow_execution_id": workflow_execution_id,
            "task_name": task_name,
            "status": "Running",
            "start_time": start_time,
            "last_updated_at": datetime.utcnow()
        }

        try:
            self.globallog.info(f"Logging task execution start for task: {task_name}", ignore=False)
            self._log_event(
                self.workflow_task_execution_log,
                payload,
                "insert",
                ["task_execution_id", "batch_execution_id", "workflow_execution_id", "task_name"],
                ["end_time", "error_message", "records_inserted", "records_updated"]
            )
        except Exception as e:
            self.globallog.error(f"Failed to log task execution start for {task_name}: {str(e)}", ignore=False)
            raise

        return task_execution_id

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(30))
    def log_task_execution_failure(self, task_execution_id, error_message, end_time):
        payload = {
            "task_execution_id": task_execution_id,
            "status": "Failed",
            "end_time": end_time,
            "error_message": error_message,
            "last_updated_at": datetime.utcnow()
        }

        try:
            self.globallog.info(f"Logging task failure for task_execution_id: {task_execution_id}", ignore=False)
            self._log_event(
                self.workflow_task_execution_log,
                payload,
                "insert",
                ["task_execution_id"],
                ["start_time", "records_inserted", "records_updated", "workflow_execution_id", "batch_execution_id", "task_name"]
            )
        except Exception as e:
            self.globallog.error(f"Failed to log task execution failure: {str(e)}", ignore=False)
            raise

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(30))
    def log_task_execution_success(self,
        task_execution_id: str,
        records_inserted: str,
        records_updated: str,
        end_time: datetime
    ) -> None:
        payload = {
            "task_execution_id": task_execution_id,
            "records_inserted": records_inserted,
            "records_updated": records_updated,
            "end_time": end_time,
            "status": "Success",
            "last_updated_at": datetime.utcnow()
        }

        try:
            self.globallog.info(f"Logging task success for task_execution_id: {task_execution_id}", ignore=False)
            self._log_event(
                table_name=self.workflow_task_execution_log,
                payload=payload,
                mode="insert",
                match_keys=["task_execution_id"],
                exclude_columns=["start_time", "error_message", "workflow_execution_id", "batch_execution_id", "task_name"]
            )
        except Exception as e:
            self.globallog.error(f"Failed to log task execution success: {str(e)}", ignore=False)
            raise

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(30))
    def log_workflow_execution_start(self,
        batch_execution_id: str,
        workflow_name: str,
        start_time: datetime
    ) -> str:
        workflow_execution_id = str(uuid.uuid4())

        payload = {
            "workflow_execution_id": workflow_execution_id,
            "batch_execution_id": batch_execution_id,
            "workflow_name": workflow_name,
            "status": "Running",
            "start_time": start_time,
            "last_updated_at": datetime.utcnow()
        }

        try:
            self.globallog.info(f"Logging workflow execution start: {workflow_name}", ignore=False)
            self._log_event(
                table_name=self.workflow_execution_log,
                payload=payload,
                mode="insert",
                match_keys=["batch_execution_id", "workflow_execution_id", "workflow_name"],
                exclude_columns=["end_time", "error_message", "dependency_check_summary", "is_skipped_due_to_staleness"]
            )
        except Exception as e:
            self.globallog.error(f"Failed to log workflow execution start: {str(e)}", ignore=False)
            raise

        return workflow_execution_id

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(30))
    def log_workflow_execution_failure(self,
        workflow_execution_id: str,
        batch_execution_id: str,
        error_message: str,
        end_time: datetime
    ) -> None:
        payload = {
            "workflow_execution_id": workflow_execution_id,
            "batch_execution_id": batch_execution_id,
            "status": "Failed",
            "end_time": end_time,
            "error_message": error_message,
            "last_updated_at": datetime.utcnow()
        }

        try:
            self.globallog.info(f"Logging workflow execution failure: {workflow_execution_id}", ignore=False)
            self._log_event(
                table_name=self.workflow_execution_log,
                payload=payload,
                mode="insert",
                match_keys=["batch_execution_id", "workflow_execution_id"],
                exclude_columns=["start_time", "workflow_name", "dependency_check_summary", "is_skipped_due_to_staleness"]
            )
        except Exception as e:
            self.globallog.error(f"Failed to log workflow execution failure: {str(e)}", ignore=False)
            raise

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(30))
    def log_workflow_execution_success(self,
        workflow_execution_id: str,
        end_time: datetime
    ) -> None:
        payload = {
            "workflow_execution_id": workflow_execution_id,
            "end_time": end_time,
            "status": "Success",
            "last_updated_at": datetime.utcnow()
        }

        try:
            self.globallog.info(f"Logging workflow execution success: {workflow_execution_id}", ignore=False)
            self._log_event(
                table_name=self.workflow_execution_log,
                payload=payload,
                mode="insert",
                match_keys=["workflow_execution_id"],
                exclude_columns=["start_time", "batch_execution_id", "error_message", "workflow_name", "dependency_check_summary", "is_skipped_due_to_staleness"]
            )
        except Exception as e:
            self.globallog.error(f"Failed to log workflow execution success: {str(e)}", ignore=False)
            raise

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(30))
    def log_workflow_execution_skipped(self,
        batch_execution_id: str,
        workflow_name: str,
        dependency_check_summary: str,
        is_skipped_due_to_staleness: bool
    ) -> None:
        payload = {
            "workflow_execution_id": str(uuid.uuid4()),
            "batch_execution_id": batch_execution_id,
            "workflow_name": workflow_name,
            "dependency_check_summary": dependency_check_summary,
            "is_skipped_due_to_staleness": is_skipped_due_to_staleness,
            "status": "Skipped",
            "start_time": datetime.utcnow(),
            "end_time": datetime.utcnow(),
            "last_updated_at": datetime.utcnow()
        }

        try:
            self.globallog.info(f"Logging workflow skipped: {workflow_name}", ignore=False)
            self._log_event(
                table_name=self.workflow_execution_log,
                payload=payload,
                mode="insert",
                match_keys=["batch_execution_id", "workflow_execution_id"],
                exclude_columns=["error_message"]
            )
        except Exception as e:
            self.globallog.error(f"Failed to log workflow execution skipped: {str(e)}", ignore=False)
            raise

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(30))
    def log_batch_execution_start(self,
        batch_name: str,
        start_time: datetime
    ) -> None:
        payload = {
            "batch_execution_id": str(uuid.uuid4()),
            "batch_name": batch_name,
            "status": "Running",
            "start_time": start_time,
            "last_updated_at": datetime.utcnow()
        }

        try:
            self.globallog.info(f"Logging batch execution start: {batch_name}", ignore=False)
            self._log_event(
                table_name=self.batch_execution_log,
                payload=payload,
                mode="insert",
                match_keys=["batch_execution_id", "batch_name"],
                exclude_columns=["end_time", "error_message", "total_workflows", "successful_workflows", "failed_workflows", "skipped_workflows"]
            )
        except Exception as e:
            self.globallog.error(f"Failed to log batch execution start: {str(e)}", ignore=False)
            raise

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(30))
    def log_batch_execution_failure(self,
        batch_execution_id: str,
        error_message: str,
        end_time: datetime
    ) -> None:
        payload = {
            "batch_execution_id": batch_execution_id,
            "status": "Failed",
            "end_time": end_time,
            "error_message": error_message,
            "last_updated_at": datetime.utcnow()
        }

        try:
            self.globallog.info(f"Logging batch execution failure: {batch_execution_id}", ignore=False)
            self._log_event(
                table_name=self.batch_execution_log,
                payload=payload,
                mode="update",
                match_keys=["batch_execution_id"],
                exclude_columns=["start_time", "batch_name", "total_workflows", "successful_workflows", "failed_workflows", "skipped_workflows"]
            )
        except Exception as e:
            self.globallog.error(f"Failed to log batch execution failure: {str(e)}", ignore=False)
            raise

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(30))
    def log_batch_execution_success(self,
        batch_execution_id: str,
        end_time: datetime
    ) -> None:
        payload = {
            "batch_execution_id": batch_execution_id,
            "status": "Success",
            "end_time": end_time,
            "last_updated_at": datetime.utcnow()
        }

        try:
            self.globallog.info(f"Logging batch execution success: {batch_execution_id}", ignore=False)
            self._log_event(
                table_name=self.batch_execution_log,
                payload=payload,
                mode="update",
                match_keys=["batch_execution_id"],
                exclude_columns=["start_time", "error_message", "batch_name", "total_workflows", "successful_workflows", "failed_workflows", "skipped_workflows"]
            )
        except Exception as e:
            self.globallog.error(f"Failed to log batch execution success: {str(e)}", ignore=False)
            raise


# logger = ExecutionLogger(spark, "kvBelivDataProd", "test" )

# logger.log_data_event(
#                 event_code="ERR_1001",
#                 task_execution_id= "20",
#                 table_name="test",
#                 column_name="*",
#                 record_payload={},
#                 event_time=datetime.utcnow(),
#                 error_message=str("e")
#             )