# Databricks notebook source
# MAGIC  %pip install paramiko

# COMMAND ----------

dbutils.widgets.text("column_list", "")
dbutils.widgets.text("file_name", "")
dbutils.widgets.text("file_path", "")
dbutils.widgets.text("transformations", "")
dbutils.widgets.text("base_dir_prefix", "")
dbutils.widgets.text("workflow_job_id", "")
dbutils.widgets.text("filter_condition", "")
dbutils.widgets.text("workflow_name", "")
dbutils.widgets.text("batch_execution_id", "")
dbutils.widgets.text("target_table", "")
dbutils.widgets.text("workflow_config", "")
dbutils.widgets.text("workflow_execution_log", "")
dbutils.widgets.text("env", "")

#Activate/Deactivate File Header
dbutils.widgets.text("file_header", "False")

file_name = dbutils.widgets.get("file_name")
file_path = dbutils.widgets.get("file_path")
file_header = dbutils.widgets.get("file_header").capitalize() == "TRUE"

column_list = dbutils.widgets.get("column_list")
workflow_job_id = dbutils.widgets.get("workflow_job_id")
transformation_dict = dbutils.widgets.get("transformations")
base_dir_prefix = dbutils.widgets.get("base_dir_prefix")#"BLVD02_DEV01/Extract/Beliv"
filter_param_condition = dbutils.widgets.get("filter_condition")
workflow_name = dbutils.widgets.get("workflow_name")
batch_execution_id = dbutils.widgets.get("batch_execution_id")
target_table = dbutils.widgets.get("target_table")
workflow_config = dbutils.widgets.get("workflow_config")
workflow_execution_log = dbutils.widgets.get("workflow_execution_log")
env = dbutils.widgets.get("env")

# COMMAND ----------

# MAGIC %md
# MAGIC 1️⃣ 🔹 Passing Column Names (Comma-Separated)
# MAGIC You can pass select columns as a comma-separated string parameter: value,bucketingname,description
# MAGIC
# MAGIC 2️⃣ Guidelines for select_columns
# MAGIC  
# MAGIC Include all columns you want in the final output.
# MAGIC
# MAGIC If a column is added via transformation, you must include it here.
# MAGIC
# MAGIC Order of columns will reflect in the output.
# MAGIC
# MAGIC 3️⃣ Guidelines for transformations
# MAGIC
# MAGIC Transformations should be provided as a Python dictionary, where the key is the target column name to be created, and the value is the transformation expression (in PySpark syntax) to be applied using withColumn() 
# MAGIC
# MAGIC  Ex: 
# MAGIC
# MAGIC ```python
# MAGIC transformations = {
# MAGIC   "discounted_amount": "col('amount') * 0.9",
# MAGIC   "upper_name": "upper(col('name'))",
# MAGIC   "is_active_flag": "when(col('status') == 'active', 1).otherwise(0)",
# MAGIC   "created_year": "year(col('created_date'))",
# MAGIC   "month_name": "date_format(col('created_date'), 'MMMM')",
# MAGIC   "amount_int": "col('amount').cast('int')",
# MAGIC   "name_length": "length(col('name'))",
# MAGIC   "full_name": "concat_ws(' ', col('first_name'), col('last_name'))",
# MAGIC   "bucketed_score": "when(col('score') >= 90, 'A').when(col('score') >= 75, 'B').otherwise('C')",
# MAGIC   "next_7_days": "date_add(col('transaction_date'), 7)",
# MAGIC   "null_safe_value": "coalesce(col('value'), lit(0))",
# MAGIC   "reversed_id": "reverse(col('id'))"
# MAGIC }
# MAGIC ```
# MAGIC This is porcessed by reusable code(generate_and_upload_tab_file)  like :
# MAGIC ```python
# MAGIC for new_col, expression in transformations.items():
# MAGIC     df = df.withColumn(new_col, eval(expression))'''
# MAGIC ```
# MAGIC Each transformation:
# MAGIC
# MAGIC Must be possible using withColumn()
# MAGIC
# MAGIC Should create a new column ( or  modify in-place)
# MAGIC
# MAGIC
# MAGIC
# MAGIC Filter Condition Formats in Databricks**
# MAGIC
# MAGIC #### ✅ Accepted Filter Condition Formats
# MAGIC
# MAGIC **1. SQL-Compatible String**  
# MAGIC Use when passing filters from **workflows** or applying `.filter("...")` or `.where("...")` with a **string**:
# MAGIC
# MAGIC ```sql
# MAGIC date_format(to_date(effective_date, 'MMddyyyy'), 'MM') = date_format(current_date(), 'MM')
# MAGIC AND date_format(to_date(effective_date, 'MMddyyyy'), 'yyyy') = date_format(current_date(), 'yyyy')
# MAGIC
# MAGIC ✔️ Uses only SQL functions
# MAGIC ❌ Do NOT use col(), ==, & (those are PySpark-specific)
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,Set Up SFTP Uploader and Import Dependencies
import os

# COMMAND ----------

# DBTITLE 1,Install Required Python Libraries and Azure Tools
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

# test_branch = os.environ.get("TEST_BRANCH")
# branch = test_branch or branch

branch = "test_synexis"

%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

# %restart_python

# COMMAND ----------

# DBTITLE 1,Set Up Pandas Display Options and Import Modules
import pandas as pd
import os
from pandas_methods import uniformidad_tipos_pd
from azureconnection import AzureConnection
from librarytools import GlobalLog
import sys
import re
from ETLReusable import ETLPipeline
from validation_utils import ValidationUtils
from TabFileGeneratorSFTPReusable import SFTPUploader
from Execution_Logger import ExecutionLogger
from datetime import datetime
pd.set_option('display.max_columns', None)

# COMMAND ----------

class Settings():
    def __init__(self):
    # ENVIRONMENT
        try:
            self.env_mode = dbutils.widgets.get('ENV_MODE')
        except:
            self.env_mode = (
                "kvBelivDataProd" if env.lower() == "prd"
                else "kvBelivDataQa" if env.lower() == "qa"
                else "kvBelivDataDev"
                )
            
        # self.env_mode_lower =  "kvBelivDataDev"

        # STORAGE CLOUD
        self.DLBELIVDATA_NAME           = dbutils.secrets.get(scope=self.env_mode, key='DLBELIVDATA-NAME')
        self.DLBELIVDATA_KEY_CONNECTION = dbutils.secrets.get(scope=self.env_mode, key='DLBELIVDATA-KEY-CONNECTION')
        self.DLBELIVDATA_CONNECTION     = dbutils.secrets.get(scope=self.env_mode, key='DLBELIVDATA-CONNECTION')
        self.SFTP_USERNAME = dbutils.secrets.get(scope=self.env_mode, key='SFTP-KINAXYS-USERNAME')
        self.SFTP_PASSWORD = dbutils.secrets.get(scope=self.env_mode, key='SFTP-KYNAXYS-PASSWORD')

        if self.env_mode == "kvBelivDataProd":
            self.SFTP_SERVER = os.environ.get('PROD_KINAXIS_SFTP_SERVER')
            self.SFTP_PORT = os.environ.get('PROD_KINAXIS_SFTP_PORT')
            self.STORAGE_ACCOUNT = os.environ.get('PROD_STORAGE_ACCOUNT')
        elif self.env_mode == "kvBelivDataQa":
            self.SFTP_SERVER = os.environ.get('DEV_KINAXIS_SFTP_SERVER')
            self.SFTP_PORT = os.environ.get('DEV_KINAXIS_SFTP_PORT')
            self.STORAGE_ACCOUNT = os.environ.get('QA_STORAGE_ACCOUNT')
        else:
            self.SFTP_SERVER = os.environ.get('DEV_KINAXIS_SFTP_SERVER')
            self.SFTP_PORT = os.environ.get('DEV_KINAXIS_SFTP_PORT')
            self.STORAGE_ACCOUNT = os.environ.get('DEV_STORAGE_ACCOUNT')
        
        # CONTAINER
        self.CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
        self.PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
        # LOG
        self.LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
        self.LOG_FILE      = os.environ.get('LOG_FILE')
        self.SYNEXYS_CONTAINER_NAME = "synexys"

# COMMAND ----------

# class Settings():
#     def __init__(self):
#     # ENVIRONMENT
#         try:
#             self.env_mode = dbutils.widgets.get('ENV_MODE')
#         except:
#             self.env_mode = "kvBelivDataProd" if env.lower() == "prd" else "kvBelivDataDev"
#             self.storage_env_mode = "kvBelivDataProd" if env.lower() == "prd" or "qa" else "kvBelivDataDev"


#         # STORAGE CLOUD
#         self.DLBELIVDATA_NAME           = dbutils.secrets.get(scope=self.storage_env_mode, key='DLBELIVDATA-NAME')
#         self.DLBELIVDATA_KEY_CONNECTION = dbutils.secrets.get(scope=self.storage_env_mode, key='DLBELIVDATA-KEY-CONNECTION')
#         self.DLBELIVDATA_CONNECTION     = dbutils.secrets.get(scope=self.storage_env_mode, key='DLBELIVDATA-CONNECTION')
#         self.SFTP_USERNAME = dbutils.secrets.get(scope=self.env_mode, key='SFTP-KINAXYS-USERNAME')
#         self.SFTP_PASSWORD = dbutils.secrets.get(scope=self.env_mode, key='SFTP-KYNAXYS-PASSWORD')

#         # CONTAINER
#         self.CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
#         self.PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
#         # LOG
#         self.LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
#         self.LOG_FILE      = os.environ.get('LOG_FILE')
#         self.SYNEXYS_CONTAINER_NAME = "synexys"
#         # self.STORAGE_ACCOUNT = os.environ.get('DEV_STORAGE_ACCOUNT')

#         if self.env_mode == "kvBelivDataProd":
#             self.SFTP_SERVER = os.environ.get('PROD_KINAXIS_SFTP_SERVER')
#             self.SFTP_PORT = os.environ.get('PROD_KINAXIS_SFTP_PORT')
#             self.STORAGE_ACCOUNT = os.environ.get('PROD_STORAGE_ACCOUNT')
#         else:
#             self.SFTP_SERVER = os.environ.get('DEV_KINAXIS_SFTP_SERVER')
#             self.SFTP_PORT = os.environ.get('DEV_KINAXIS_SFTP_PORT')
#             self.STORAGE_ACCOUNT = os.environ.get('DEV_STORAGE_ACCOUNT')
        

# COMMAND ----------

# DBTITLE 1,Initialize Azure Connection and Blob Service Client
settings = Settings()
storage_account = settings.STORAGE_ACCOUNT
synexys_container_name = settings.SYNEXYS_CONTAINER_NAME
azure_conn=AzureConnection(settings.DLBELIVDATA_CONNECTION)
azure_conn.connect()
blob_service_client = azure_conn.blob_service_client
spark.conf.set(f"fs.azure.account.key.{settings.DLBELIVDATA_NAME}.dfs.core.windows.net",settings.DLBELIVDATA_KEY_CONNECTION)

# COMMAND ----------

print(settings.env_mode)
# print(settings.storage_env_mode)

# COMMAND ----------

from librarytools import GlobalLog

GLOBALLOG = GlobalLog(filename=target_table,
                      fuente=target_table,
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

# COMMAND ----------

# inside ETLPipeline transform/load stage
validator = ValidationUtils(
    spark=spark,
    globallog=GLOBALLOG,
    env_mode=settings.env_mode,
    batch_execution_id=batch_execution_id,
    workflow_name=workflow_name
)


# COMMAND ----------

from datetime import datetime 
import time
from zoneinfo import ZoneInfo

class WorkflowLogger:
    def __init__(self, spark, logger, workflow_name, batch_execution_id, target_table, workflow_execution_log,workflow_execution_id=None, globallog=None):
        """
        Initialize WorkflowLogger.
        """
        self.spark = spark
        self.logger = logger
        self.workflow_name = workflow_name
        self.batch_execution_id = batch_execution_id
        self.target_table = target_table   # task_name = target_table
        self.globallog = globallog
        self.workflow_execution_log = workflow_execution_log

        if self.globallog:
            self.globallog.info(
                f"[INIT] WorkflowLogger with workflow_name={workflow_name}, "
                f"batch_execution_id={batch_execution_id}, target_table={target_table}, "
                f"workflow_execution_id={workflow_execution_id}", ignore=False
            )

        self.workflow_execution_id = workflow_execution_id or self._get_latest_workflow_execution_id()
        self.task_execution_id = None
        self.taskname = "upload_" + self.target_table.split('.')[-1]

        if self.globallog:
            self.globallog.info(
                f"[INIT COMPLETE] workflow_execution_id={self.workflow_execution_id}, "
                f"taskname={self.taskname}", ignore=False
            )

    def get_gt_tz_now(self) -> datetime:
        """
        Returns current datetime in Guatemala timezone (tz removed for DB safety)
        """
        GT_TZ = ZoneInfo("America/Guatemala")
        return datetime.now(GT_TZ).replace(tzinfo=None)
    
    def _safe_update_with_retry(self, update_query, max_attempts=5, base_sleep=2):
        attempt = 1
        while True:
            try:
                self.spark.sql(update_query)
                return
            except Exception as e:
                msg = str(e).lower()
                is_concurrent = (
                    "concurrentappend" in msg
                    or "delta_concurrent_append" in msg
                    or "files were added to the root of the table" in msg
                    or "concurrent" in msg
                )

                if not is_concurrent or attempt >= max_attempts:
                    raise

                sleep_for = base_sleep * (2 ** (attempt - 1))
                sleep_for = sleep_for + (0.1 * attempt)  # optional jitter
                time.sleep(sleep_for)
                attempt += 1


    def _get_latest_workflow_execution_id(self):
        """Fetch latest workflow execution id if not provided."""
        query = f"""
            SELECT workflow_execution_id
            FROM {self.workflow_execution_log}
            WHERE workflow_name = '{self.workflow_name}'
            AND batch_execution_id = '{self.batch_execution_id}'
            ORDER BY start_time DESC
            LIMIT 1
        """
        if self.globallog:
            self.globallog.info(f"[QUERY] Fetching workflow_execution_id with query: {query}", ignore=False)
        df = self.spark.sql(query)
        row = df.first()
        if self.globallog:
            self.globallog.info(f"[QUERY RESULT] row={row}", ignore=False)
        return row["workflow_execution_id"] if row else None

    def start_task(self, start_time=None):
        """Log task start using target_table as task_name."""
        start_time = start_time or self.get_gt_tz_now() #datetime.utcnow()
        if self.globallog:
            self.globallog.info(
                f"[TASK START] taskname={self.taskname}, start_time={start_time}, "
                f"workflow_execution_id={self.workflow_execution_id}, batch_execution_id={self.batch_execution_id}", 
                ignore=False
            )
        self.task_execution_id = self.logger.log_task_execution_start(
            batch_execution_id=self.batch_execution_id,
            workflow_execution_id=self.workflow_execution_id,
            task_name=self.taskname,
            start_time=start_time
        )
        if self.globallog:
            self.globallog.info(f"[TASK STARTED] task_execution_id={self.task_execution_id}", ignore=False)
        return self.task_execution_id

    def mark_task_success(self, records_inserted=0, records_updated=0, end_time=None):
        """Log task success."""
        end_time = end_time or self.get_gt_tz_now() #datetime.utcnow()
        if not self.task_execution_id:
            raise ValueError("Task execution not started. Call start_task first.")
        if self.globallog:
            self.globallog.info(
                f"[TASK SUCCESS] task_execution_id={self.task_execution_id}, "
                f"records_inserted={records_inserted}, records_updated={records_updated}, end_time={end_time}",
                ignore=False
            )
        self.logger.log_task_execution_success(
            task_execution_id=self.task_execution_id,
            records_inserted=records_inserted,
            records_updated=records_updated,
            end_time=end_time
        )

    def mark_task_failure(self, error_message, end_time=None):
        """Log task failure."""
        end_time = end_time or self.get_gt_tz_now() #datetime.utcnow()
        if not self.task_execution_id:
            raise ValueError("Task execution not started. Call start_task first.")
        if self.globallog:
            self.globallog.info(
                f"[TASK FAILURE] task_execution_id={self.task_execution_id}, "
                f"error_message={error_message}, end_time={end_time}",
                ignore=False
            )
        self.logger.log_task_execution_failure(
            task_execution_id=self.task_execution_id,
            error_message=error_message,
            end_time=end_time
        )

    def mark_workflow_failure(self, error_message, end_time=None):
        """Log workflow failure."""
        end_time = end_time or self.get_gt_tz_now() #datetime.utcnow()
        if self.globallog:
            self.globallog.info(
                f"[WORKFLOW FAILURE] workflow_execution_id={self.workflow_execution_id}, "
                f"batch_execution_id={self.batch_execution_id}, error_message={error_message}, end_time={end_time}",
                ignore=False
            )
        self.logger.log_workflow_execution_failure(
            workflow_execution_id=self.workflow_execution_id,
            batch_execution_id=self.batch_execution_id,
            error_message=error_message,
            end_time=end_time
        )

    def mark_workflow_success(self, end_time=None):
        """Log workflow success."""
        end_time = end_time or self.get_gt_tz_now() #datetime.utcnow()
        if self.globallog:
            self.globallog.info(
                f"[WORKFLOW SUCCESS] workflow_execution_id={self.workflow_execution_id}, end_time={end_time}",
                ignore=False
            )
        self.logger.log_workflow_execution_success(
            workflow_execution_id=self.workflow_execution_id,
            end_time=end_time
        )


# COMMAND ----------

import json
from pyspark.sql.functions import current_timestamp
from datetime import datetime

wf_logger = WorkflowLogger(
    spark=spark,
    logger=ExecutionLogger(spark, settings.env_mode, GLOBALLOG),
    workflow_name=workflow_name,
    batch_execution_id=batch_execution_id,
    target_table=target_table,
    workflow_execution_log=workflow_execution_log,
    globallog=GLOBALLOG
)

# ------------------------ ETL + Logging Wrapper ------------------------
try:
    wf_logger.start_task()
    GLOBALLOG.info(f"[TASK START] workflow_name={workflow_name}, batch_execution_id={batch_execution_id}, target_table={target_table}", ignore=False)

    # ------------------------ Original Logic (Unchanged) ------------------------
    transformations = {}
    if transformation_dict:
        try:
            transformations = json.loads(transformation_dict)
        except Exception as e:
            GLOBALLOG.info(f"[TRANSFORMATION WARN] Failed to parse transformation_dict: {e}", ignore=True)
        GLOBALLOG.info(f"[TRANSFORMATIONS] transformations={transformations}", ignore=False)

    selected_columns = [col.strip().replace('"', '') for col in column_list.split(",") if col.strip()] if column_list else []
    GLOBALLOG.info(f"[COLUMNS] Selected columns={selected_columns}", ignore=False)

    folder_path = '/' + file_path
    source_file_path = f"abfss://{synexys_container_name}@{storage_account}.dfs.core.windows.net/{file_path}"

    # ------------------------ Fetch workflow_config ------------------------
    query = f"""
        SELECT job_id, sftp_enabled, is_tab_full_run, last_successful_run
        FROM {workflow_config}
        WHERE active_flag = true
          AND job_id = '{workflow_job_id}'
    """
    df = spark.sql(query)
    if df.count() == 0:
        raise Exception("No records found in workflow_config for the specified job_id.")

    row = df.collect()[0]
    job_id = row['job_id']
    sftp_enabled = row['sftp_enabled']
    is_tab_full_run = row['is_tab_full_run']
    last_successful_run = row['last_successful_run']

    filter_condition = "(1==1)" if is_tab_full_run or last_successful_run is None else f"last_updated_timestamp > '{last_successful_run}'"
    if filter_param_condition:
        filter_condition = f"{filter_condition} AND {filter_param_condition}"

    GLOBALLOG.info(f"[FILTER] filter_condition={filter_condition}", ignore=False)

    # ------------------------ File Generation ------------------------
    uploader = SFTPUploader(
        spark=spark,
        globallog=GLOBALLOG,
        sftp_host=settings.SFTP_SERVER,
        sftp_port=int(settings.SFTP_PORT),
        sftp_username=settings.SFTP_USERNAME,
        sftp_password=settings.SFTP_PASSWORD,
        remote_base_dir_prefix=base_dir_prefix,
        env_mode=settings.env_mode
    )

    try:
        GLOBALLOG.info(f"[FILE GEN] generate_and_upload_tab_file started for table={target_table}", ignore=False)
        rowcount = uploader.generate_and_upload_tab_file(
            spark=spark,
            table_name=target_table,
            selected_columns=selected_columns,
            transformations=transformations,
            output_path=folder_path,
            output_filename=file_name,
            storage_account=storage_account,
            SYNEXYS_CONTAINER_NAME=synexys_container_name,
            blob_service_client=blob_service_client,
            filter_condition=filter_condition,
            file_header=file_header
        )
        GLOBALLOG.info(f"[FILE GEN COMPLETE] rowcount={rowcount}", ignore=False)
    except Exception as e:
        GLOBALLOG.info(f"[FILE GEN ERROR] {e}", ignore=True)
        raise Exception(f"File generation failed: {e}")

    # ------------------------ SFTP Upload ------------------------
    if sftp_enabled:
        try:
            uploader._safe_sftp_retry(
                lambda: uploader.upload_single_file(
                    source_file_path=source_file_path+file_name,
                    file_name=file_name
                )
            )
            # uploader.upload_single_file(source_file_path=source_file_path+file_name, file_name=file_name)
            GLOBALLOG.info(f"[SFTP] Upload completed for file={file_name}", ignore=False)
        except Exception as e:
            GLOBALLOG.info(f"[SFTP ERROR] {e}", ignore=True)
            raise Exception(f"SFTP upload failed: {e}")
    else:
        GLOBALLOG.info(f"[SFTP SKIPPED] Not enabled", ignore=False)

    # ------------------------ Update workflow_config ------------------------
    update_query = f"""
        UPDATE {workflow_config}
        SET last_successful_run = current_timestamp()
        WHERE job_id = '{workflow_job_id}'
    """
    wf_logger._safe_update_with_retry( update_query)
    GLOBALLOG.info(f"[UPDATE COMPLETE] job_id={workflow_job_id}", ignore=False)

    # ------------------------ Mark Success ------------------------
    wf_logger.mark_task_success(records_inserted=0, records_updated=0)
    wf_logger.mark_workflow_success()
    GLOBALLOG.info(f"[SUCCESS] Workflow completed successfully", ignore=False)

except Exception as e:
    # ------------------------ Log Failures ------------------------
    try:
        GLOBALLOG.info(f"[FAILURE] Exception occurred: {e}", ignore=True)
        wf_logger.mark_task_failure(str(e))
        wf_logger.mark_workflow_failure(str(e))
        GLOBALLOG.error(f"[SFTP ERROR] {str(e)}", ignore=False)
    except Exception as inner_e:
        GLOBALLOG.info(f"[FALLBACK LOGGING ERROR] {inner_e}", ignore=True)
        GLOBALLOG.error(f"[SFTP ERROR] {str(e)}", ignore=False)
    raise  # re-raise after safe logging
