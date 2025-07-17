# Databricks notebook source
# MAGIC %run "/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/shared/Execution Logger"

# COMMAND ----------

from pyspark.sql.types import StructType, StringType, IntegerType
from datetime import datetime
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.utils import AnalysisException
from tenacity import retry, stop_after_attempt, wait_fixed
from typing import Callable, Optional
from datetime import datetime
import os


import sys
sys.path.append("/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/shared-utils")

from Execution_Logger import ExecutionLogger


class ETLPipeline:
    def __init__(
        self,
        *,
        spark,
        globallog=None,  # <- Injected GlobalLog object
        env_mode=None,
        batch_execution_id: str,
        workflow_name: str,
        task_name: str,
        target_table: str,
        reader,
        transformer,
        writer,
        reader_kwargs: dict = None,
        transformer_kwargs: dict = None,
        writer_kwargs: dict = None,
        is_first_task: bool = False,
        is_last_task: bool = False,
        max_retries: int = 3
    ):
        self.spark = spark
        self.globallog = globallog  # <- Store logger
        self.env_mode = env_mode
        self.batch_execution_id = batch_execution_id
        self.workflow_name = workflow_name
        self.task_name = task_name
        self.target_table = target_table

        self.reader = reader
        self.transformer = transformer
        self.writer = writer

        self.reader_kwargs = reader_kwargs or {}
        self.transformer_kwargs = transformer_kwargs or {}
        self.writer_kwargs = writer_kwargs or {}

        self.is_first_task = is_first_task
        self.is_last_task = is_last_task
        self.max_retries = max_retries

        self.workflow_execution_id = None
        self.task_execution_id = None

        self.logger = ExecutionLogger(self.spark, env_mode,self.globallog )

    @retry(stop=stop_after_attempt(3), wait=wait_fixed(5))
    def extract(self):
        try:
            self.globallog.info(
                f'{self.globallog.filename} ETL Extract started for task {self.task_name}', ignore=False
            )
            df = self.reader(spark=self.spark, **self.reader_kwargs)
            return df
        except Exception as e:
            self.globallog.error(
                f'{self.globallog.filename} Error in ETL Extract for task {self.task_name}: {str(e)}',
                ignore=False
            )
            self.logger.log_data_event(
                event_code="ERR_1001",
                task_execution_id=self.task_execution_id or "N/A",
                table_name=self.target_table,
                column_name="*",
                record_payload={},
                event_time=datetime.utcnow(),
                error_message=str(e)
            )
            raise
 

    @retry(stop=stop_after_attempt(3), wait=wait_fixed(5))
    def transform(self, df):
        try:
            self.globallog.info(
                f'{self.globallog.filename} ETL Transform started for task {self.task_name}',
                ignore=False
            )
            df = self.transformer(df, **self.transformer_kwargs)
            return df
        except Exception as e:
            self.globallog.error(
                f'{self.globallog.filename} Error in ETL Transform for task {self.task_name}: {str(e)}',
                ignore=False
            )
            self.logger.log_data_event(
                event_code="ERR_1002",
                task_execution_id=self.task_execution_id or "N/A",
                table_name=self.target_table,
                column_name="",
                record_payload={},
                event_time=datetime.utcnow(),
                error_message=str(e)
            )
            raise

    @retry(stop=stop_after_attempt(3), wait=wait_fixed(5))
    def load(self, df):
        try:
            self.globallog.info(
                f'{self.globallog.filename} ETL Load started for task {self.task_name}',
                ignore=False
            )
            self.writer(df, **self.writer_kwargs)
        except Exception as e:
            self.globallog.error(
                f'{self.globallog.filename} Error in ETL Load for task {self.task_name}: {str(e)}',
                ignore=False
            )
            self.logger.log_data_event(
                event_code="ERR_1003",
                task_execution_id=self.task_execution_id or "N/A",
                table_name=self.target_table,
                column_name="",
                record_payload={},
                event_time=datetime.utcnow(),
                error_message=str(e)
            )
            raise

    def get_latest_workflow_execution_id(self):
        df = self.spark.sql(f"SELECT workflow_execution_id FROM beliv_prd.synexis.workflow_execution_log WHERE workflow_name = '{self.workflow_name}' AND batch_execution_id = '{self.batch_execution_id}' ORDER BY start_time DESC LIMIT 1")
        return df.first()["workflow_execution_id"]

    def run(self):
        start_time = datetime.utcnow()
        try:
            self.globallog.info(
                f'{self.globallog.filename} ETL Run started for workflow {self.workflow_name}, task {self.task_name}',
                ignore=False
            )

            if self.is_first_task:
                self.workflow_execution_id = self.logger.log_workflow_execution_start(
                    batch_execution_id=self.batch_execution_id,
                    workflow_name=self.workflow_name,
                    start_time=start_time
                )
            else:
                self.workflow_execution_id = self.get_latest_workflow_execution_id()

            self.task_execution_id = self.logger.log_task_execution_start(
                batch_execution_id=self.batch_execution_id,
                workflow_execution_id=self.workflow_execution_id,
                task_name=self.task_name,
                start_time=start_time
            )

            self.reader_kwargs.update({
                "task_execution_id": self.task_execution_id,
                "workflow_execution_id": self.workflow_execution_id,
            })

            self.transformer_kwargs.update({
                "task_execution_id": self.task_execution_id,
                "workflow_execution_id": self.workflow_execution_id,
            })

            self.writer_kwargs.update({
                "task_execution_id": self.task_execution_id,
                "workflow_execution_id": self.workflow_execution_id,
            })

            attempt = 0
            while attempt < self.max_retries:
                try:
                    df = self.reader(spark=self.spark, **self.reader_kwargs)
                    self.globallog.info("reader execution completed", ignore=False)
                    df = self.transformer(df, **self.transformer_kwargs)
                    self.globallog.info("transform execution completed", ignore=False)
                    self.writer(df, **self.writer_kwargs)
                    break  # Success
                except Exception as e:
                    attempt += 1
                    if attempt == self.max_retries:
                        raise
                    else:
                        self.globallog.info(f"Retrying due to error: {str(e)} (Attempt {attempt})", ignore=False)

            target_table = self.target_table
            current_date = datetime.utcnow().date()
            if "create_timestamp" in self.spark.table(target_table).columns:
                records_inserted = self.spark.sql(f"SELECT COUNT(*) as count FROM {target_table} WHERE DATE(create_timestamp) = '{current_date}'").first()["count"]
            else:
                records_inserted = 0

            if "last_updated_timestamp" in self.spark.table(target_table).columns:
                records_updated = self.spark.sql(f"SELECT COUNT(*) as count FROM {target_table} WHERE DATE(last_updated_timestamp) = '{current_date}'").first()["count"]
            else:
                records_updated = 0

            self.logger.log_task_execution_success(
                task_execution_id=self.task_execution_id,
                records_inserted=records_inserted,
                records_updated=records_updated,
                end_time=datetime.utcnow()
            )

            if self.is_last_task and self.workflow_execution_id:
                self.logger.log_workflow_execution_success(
                    workflow_execution_id=self.workflow_execution_id,
                    end_time=datetime.utcnow()
                )

            self.globallog.info(
                f'{self.globallog.filename} ETL Run completed successfully for task {self.task_name}',
                ignore=False
            )

        except Exception as e:
            self.globallog.error(
                f'{self.globallog.filename} ETL Run failed for task {self.task_name}: {str(e)}',
                ignore=False
            )

            if self.task_execution_id:
                self.logger.log_task_execution_failure(
                    task_execution_id=self.task_execution_id,
                    error_message=str(e),
                    end_time=datetime.utcnow()
                )
            if self.is_last_task and self.workflow_execution_id:
                self.logger.log_workflow_execution_failure(
                    workflow_execution_id=self.workflow_execution_id,
                    batch_execution_id=self.batch_execution_id,
                    error_message=str(e),
                    end_time=datetime.utcnow()
                )
            raise



# ETLPipeline = ETLPipeline(
#     spark=spark,
#     globallog = "globalog",
#     env_mode = "kvBelivDataProd",
#     batch_execution_id="batch_execution_id",
#     workflow_name="workflow_name",
#     task_name="task_name",
#     target_table="beliv_dev.synexis.gold_site_master_new",
#     reader="Gold_reader",
#     transformer="Gold_transformer",
#     writer="delta_writer",
#     reader_kwargs={"table_name":"table_name"},
#     transformer_kwargs={},
#     writer_kwargs={"target_table": "beliv_dev.synexis.gold_site_master_new", "mode": "overwrite"},
#     is_first_task="is_first_task",
#     is_last_task="is_last_task"
# )

# ETLPipeline.logger.log_data_event(
#                 event_code="ERR_1001",
#                 task_execution_id= "20",
#                 table_name="test",
#                 column_name="*",
#                 record_payload={},
#                 event_time=datetime.utcnow(),
#                 error_message=str("e")
#             )

# COMMAND ----------

# MAGIC %md
# MAGIC
