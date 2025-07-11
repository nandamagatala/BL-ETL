from typing import Dict, List, Optional
from pyspark.sql import SparkSession
from datetime import datetime
from pyspark.sql.functions import current_timestamp
import uuid
import json
import logging


class ExecutionLogger():
    def __init__(self, spark, env_mode, globallog):
        # self.spark = SparkSession.builder.getOrCreate()
        self.spark = spark
        self.globallog = globallog
        self.VALID_STATUSES = {'Started', 'Running', 'Success', 'Failed', 'Skipped'}

        self.TABLE_CONFIGS = {
            "kvBelivDataDev": {
                "batch_execution_log":       "beliv_dev.synexis.batch_execution_log",
                "workflow_execution_log":    "beliv_dev.synexis.workflow_execution_log",
                "workflow_task_execution_log": "beliv_dev.synexis.workflow_task_execution_log",
                "data_event_log":            "beliv_dev.synexis.data_event_log"
            },
            "kvBelivDataProd": {
                "batch_execution_log":       "beliv_prd.synexis.batch_execution_log",
                "workflow_execution_log":    "beliv_prd.synexis.workflow_execution_log",
                "workflow_task_execution_log": "beliv_prd.synexis.workflow_task_execution_log",
                "data_event_log":            "beliv_prd.synexis.data_event_log"
            }
        }
        
        if env_mode not in self.TABLE_CONFIGS:
            raise ValueError(f"Invalid environment: {ENV}")
        self.TABLES = self.TABLE_CONFIGS[env_mode]

        self.batch_execution_log = self.TABLES["batch_execution_log"]
        self.workflow_execution_log = self.TABLES["workflow_execution_log"]
        self.workflow_task_execution_log = self.TABLES["workflow_task_execution_log"]
        self.data_event_log = self.TABLES["data_event_log"]

        # Load event catalog
        self.EVENT_CATALOG_PATH = "/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/dev/Nanda/CleanProcessKinaxisCode/event_catalog.json"
        self.ETL_EVENT_CATALOG = self._load_event_catalog(self.EVENT_CATALOG_PATH)


    def _load_event_catalog(self, path: str) -> Dict:
        try:
            with open(path.replace("file:", ""), "r") as f:
                return json.load(f)
        except Exception as e:
            raise RuntimeError(f"Failed to load event catalog from {path}: {e}")

    def log_data_event(
        self,
        event_code: str,
        task_execution_id: str,
        table_name: str,
        column_name: str,
        record_payload: Dict,
        event_time: datetime,
        error_message: str
    ) -> None:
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

        self._log_event(
            table_name=self.data_event_log,
            payload=payload,
            mode="insert",
            match_keys=["event_id"],
            exclude_columns=[]
        )


    def _log_event(
        self,
        table_name: str,
        payload: Dict,
        mode: str = "insert",
        match_keys: List[str] = None,
        exclude_columns: List[str] = None
    ) -> None:
        """
        Core logger function to insert or update rows in a log table.

        Parameters:
        - table_name: str - Fully qualified Delta table name (e.g., "schema.table_name")
        - payload: dict - Dictionary of column names and their corresponding values to log
        - mode: str - "insert" or "update"
        - match_keys: list - (Required for 'update') List of keys to match existing records
        - exclude_columns: list - (Optional) List of column names to exclude from updates
        """
        
        if not payload:
            raise ValueError("Payload cannot be empty.")

        # Validate status field
        if 'status' in payload and payload['status'] not in self.VALID_STATUSES:
            raise ValueError(f"Invalid status '{payload['status']}'. Must be one of {self.VALID_STATUSES}")
        
        # Call to Delta Lake writer or whatever your logic is to insert/update data
        print(f"Logging to {table_name}: {payload} with mode={mode}")
        
        payload_df = self.spark.createDataFrame([payload])

        # print(payload_df.schema)
        
        # Cast DataFrame to match target table schema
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
            
            # Create source DataFrame with timestamp
            source_df = payload_df.withColumn("last_updated_at", current_timestamp())

            delta_table = DeltaTable.forName(self.spark, table_name)

            # Build match condition
            condition = " AND ".join([f"target.{key} = source.{key}" for key in match_keys])
            
            # Prepare update expression, excluding specified columns
            exclude = set(exclude_columns) if exclude_columns else set()
            update_expr = {
                col: f"source.{col}" for col in payload.keys()
                if col not in exclude
            }

            # print(f"condition expr - {condition}")
            # print(f"exclude expr - {exclude}")
            # print(f"update expr - {update_expr}")

            update_expr["last_updated_at"] = "source.last_updated_at"
            
            delta_table.alias("target") \
                .merge(source_df.alias("source"), condition) \
                .whenMatchedUpdate(set=update_expr) \
                .execute()
        
        else:
            raise ValueError("Unsupported mode. Use 'insert' or 'update'.")



    def log_task_execution_start( self,
        batch_execution_id: str,
        workflow_execution_id: str,
        task_name: str,
        start_time: datetime
    ) -> str:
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
            self._log_event(
                table_name=self.workflow_task_execution_log,
                payload=payload,
                mode="insert",
                match_keys=["task_execution_id", "batch_execution_id", "workflow_execution_id", "task_name"],
                exclude_columns=["end_time", "error_message", "records_inserted", "records_updated"]
            )
        except Exception as e:
            logging.error(f"Failed to log task execution start: {e}")
            raise  # Re-raise the exception to alert the calling process

        return task_execution_id


    # COMMAND ----------



    def log_task_execution_failure(self,
        task_execution_id: str,
        error_message: str,
        end_time: datetime
    ) -> None:
        payload = {
            "task_execution_id": task_execution_id,
            "status": "Failed",
            "end_time": end_time,
            "error_message": error_message,
            "last_updated_at": datetime.utcnow()
        }

        self._log_event(
            table_name=self.workflow_task_execution_log,
            payload=payload,
            mode="update",
            match_keys=["task_execution_id"],
            exclude_columns=["start_time", "records_inserted", "records_updated", "workflow_execution_id", "batch_execution_id", "task_name"]
        )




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

        self._log_event(
            table_name=self.workflow_task_execution_log,
            payload=payload,
            mode="update",
            match_keys=["task_execution_id"],
            exclude_columns=["start_time", "error_message", "workflow_execution_id", "batch_execution_id", "task_name"]
        )



    def log_workflow_execution_start( self,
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
            self._log_event(
                table_name=self.workflow_execution_log,
                payload=payload,
                mode="insert",
                match_keys=["batch_execution_id", "workflow_execution_id", "workflow_name"],
                exclude_columns=["end_time", "error_message", "dependency_check_summary", "is_skipped_due_to_staleness"]
            )
        except Exception as e:
            logging.error(f"Failed to log workflow execution start: {e}")
            raise  # Optionally re-raise or handle differently depending on context

        return workflow_execution_id



    def log_workflow_execution_failure(self,
        workflow_execution_id:str,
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

        self._log_event(
            table_name=self.workflow_execution_log,
            payload=payload,
            mode="update",
            match_keys=["batch_execution_id", "workflow_execution_id"],
            exclude_columns=["start_time", "workflow_name", "dependency_check_summary", "is_skipped_due_to_staleness"]
        )



    def log_workflow_execution_success(self,
        workflow_execution_id:str,
        end_time: datetime
    ) -> None:
        payload = {
            "workflow_execution_id": workflow_execution_id,
            "end_time": end_time,
            "status": "Success",
            "last_updated_at": datetime.utcnow()
        }

        self._log_event(
            table_name=self.workflow_execution_log,
            payload=payload,
            mode="update",
            match_keys=[ "workflow_execution_id"],
            exclude_columns=["start_time", "batch_execution_id","error_message","workflow_name","dependency_check_summary", "is_skipped_due_to_staleness"]
        )


    # COMMAND ----------

    # DBTITLE 1,wrapper - Log Skipped Workflow Execution Details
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
            "dependency_check_summary" : dependency_check_summary,
            "is_skipped_due_to_staleness" :is_skipped_due_to_staleness,
            "status": "Skipped",
            "start_time": datetime.utcnow(),
            "end_time": datetime.utcnow(),
            "last_updated_at": datetime.utcnow()
        }

        self._log_event(
            table_name=self.workflow_execution_log,
            payload=payload,
            mode="insert",
            match_keys=["batch_execution_id", "workflow_execution_id"],
            exclude_columns=["error_message"]
        )

    # COMMAND ----------

    # DBTITLE 1,wrapper - Log Start of Batch Execution in Workflow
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

        self._log_event(
            table_name=self.batch_execution_log,
            payload=payload,
            mode="insert",
            match_keys=["batch_execution_id", "batch_name"],
            exclude_columns=["end_time","error_message", "total_workflows","successful_workflows","failed_workflows","skipped_workflows"]
        )

    # COMMAND ----------

    # DBTITLE 1,wrapper - Log Batch Execution Failure in Synexis System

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

        self._log_event(
            table_name=self.batch_execution_log,
            payload=payload,
            mode="update",
            match_keys=["batch_execution_id"],
            exclude_columns=["start_time", "batch_name", "total_workflows","successful_workflows","failed_workflows","skipped_workflows"]
        )

    # COMMAND ----------

    # DBTITLE 1,wrapper - Log Successful Batch Execution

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

        self._log_event(
            table_name=self.batch_execution_log,
            payload=payload,
            mode="update",
            match_keys=["batch_execution_id"],
            exclude_columns=["start_time","error_message", "batch_name", "total_workflows","successful_workflows","failed_workflows","skipped_workflows"]
        )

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