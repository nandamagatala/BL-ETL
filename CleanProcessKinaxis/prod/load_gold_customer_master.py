# Databricks notebook source
dbutils.widgets.text("batch_execution_id", "")
dbutils.widgets.text("table_name", "")
dbutils.widgets.text("workflow_name", "")
dbutils.widgets.text("task_name", "")
dbutils.widgets.text("file_name", "")
dbutils.widgets.text("target_table", "")
dbutils.widgets.text("site_table", "")
dbutils.widgets.dropdown("is_first_task", "false", ["true", "false"])
dbutils.widgets.dropdown("is_last_task", "false", ["true", "false"])
dbutils.widgets.text("env", "")

env = dbutils.widgets.get("env")
batch_execution_id = dbutils.widgets.get("batch_execution_id")
table_name = dbutils.widgets.get("table_name")
workflow_name = dbutils.widgets.get("workflow_name")
task_name = dbutils.widgets.get("task_name")
file_name = dbutils.widgets.get("file_name")
target_table = dbutils.widgets.get("target_table")
site_table = dbutils.widgets.get("site_table")
is_first_task = dbutils.widgets.get("is_first_task") == "true"
is_last_task = dbutils.widgets.get("is_last_task") == "true"

# COMMAND ----------

import os

# COMMAND ----------

token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')
 
# test_branch = os.environ.get("TEST_BRANCH")
# branch = test_branch or branch

branch = "test_synexis"
 
%pip install azure-identity azure-keyvault-secrets
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import sys
import re
from ETLReusable import ETLPipeline
from validation_utils import ValidationUtils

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

        if self.env_mode == "kvBelivDataProd":
            self.SFTP_USERNAME = dbutils.secrets.get(scope=self.env_mode, key='SFTP-KINAXYS-USERNAME')
            self.SFTP_PASSWORD = dbutils.secrets.get(scope=self.env_mode, key='SFTP-KYNAXYS-PASSWORD')
        else:
            self.SFTP_USERNAME = dbutils.secrets.get(scope=self.env_mode_lower, key='SFTP-KINAXYS-USERNAME')
            self.SFTP_PASSWORD = dbutils.secrets.get(scope=self.env_mode_lower, key='SFTP-KYNAXYS-PASSWORD')

        # CONTAINER
        self.CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
        self.PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
        # LOG
        self.LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
        self.LOG_FILE      = os.environ.get('LOG_FILE')
        self.SYNEXYS_CONTAINER_NAME = "synexys"
        # self.STORAGE_ACCOUNT = os.environ.get('DEV_STORAGE_ACCOUNT')

        if self.env_mode == "kvBelivDataProd":
            self.SFTP_SERVER = os.environ.get('PROD_KINAXIS_SFTP_SERVER')
            self.SFTP_PORT = os.environ.get('PROD_KINAXIS_SFTP_PORT')
            self.STORAGE_ACCOUNT = os.environ.get('PROD_STORAGE_ACCOUNT')
        else:
            self.SFTP_SERVER = os.environ.get('DEV_KINAXIS_SFTP_SERVER')
            self.SFTP_PORT = os.environ.get('DEV_KINAXIS_SFTP_PORT')
            self.STORAGE_ACCOUNT = os.environ.get('DEV_STORAGE_ACCOUNT')
        

# COMMAND ----------

from librarytools import GlobalLog
settings = Settings()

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

from pyspark.sql.types import StructType,StructField, StringType, IntegerType
from pyspark.sql.functions import (
    col, expr, lit, current_date, current_timestamp, year,trim, upper,
    sha2, concat_ws
)

# COMMAND ----------

from datetime import datetime
from pyspark.sql.types import StructType
from pyspark.sql.utils import AnalysisException

# COMMAND ----------

from pyspark.sql.functions import col
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

def Gold_reader(spark,table_name: str = None, task_execution_id:str =None,workflow_execution_id:str =None):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Reader Process started for {file_name}', ignore=False)
    try:
        df=spark.table(table_name)
        #display(df)
        print("local_task_execution_id:str ", task_execution_id)
        return df
    except Exception as e:
        #GLOBALLOG.error(f'{GLOBALLOG.filename} Error in Gold Reader Process of {file_name} : {str(e)}', ignore=False)
        raise e

# COMMAND ----------

def Gold_transformer(df,task_execution_id:str =None,workflow_execution_id:str =None):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Transformation Process of started', ignore=False)
    try:
        df = df.filter(upper(trim(col("type"))) == "CUSTOMER")
        
        df =df.select(
            expr("CAST(site_value AS STRING)").alias("id"),
            expr("concat(CAST(site_name AS STRING),'_', CAST(site_value AS STRING))").alias("sitevalue_name"),
            col("site_name").alias("name"),
            col("cluster"),
            col("region_comercial"),
            col("region"),
            col("country"),
            col("type_financial").alias("financial_type")
            ).withColumn(
                "integration_id", col("sitevalue_name")
            ).withColumn("execution_id", lit(task_execution_id)).withColumn("workflow_execution_id", lit(workflow_execution_id)).withColumn("create_timestamp", lit(validator.get_gt_tz_now())).withColumn("last_updated_timestamp",lit(validator.get_gt_tz_now())).withColumn(
                "record_key_hash", sha2(
                    concat_ws("~", "id", "sitevalue_name", "name", "cluster", "region_comercial", "region", "country", "financial_type"),
                    256
                )
            )

        #final_union_df = final_union_df.withColumn("site_value", lit(9999))
        # final_union_df= final_union_df.union(final_union_df.limit(10))
        # Example: duplicate check
        df = validator.check_duplicates(
            df=df,
            key_columns=["id", "sitevalue_name"],
            task_execution_id=task_execution_id,
            workflow_execution_id=workflow_execution_id,
            table_name="gold_customer_master"
        )

        # df = df.withColumn("sitevalue_name", lit(9999))

        df = validator.check_reference(
            df=df,
            df_cols=["sitevalue_name"],
            ref_table_name= site_table,
            table_cols=["value"],
            task_execution_id=task_execution_id,
            workflow_execution_id=workflow_execution_id,
            table_name=re.search(r'([^\.]+)$', target_table).group(1),  
            report_type="error",
            filter_rows=False
        )
 

        GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Transformation Process of {file_name} completed', ignore=False)
        return df
    except Exception as e:
        #GLOBALLOG.error(f'{GLOBALLOG.filename} Error during Gold transformation of {file_name}: {str(e)}', ignore=False)
        raise e

# COMMAND ----------

def delta_writer(df, target_table,task_execution_id:str =None,workflow_execution_id:str =None ,mode="overwrite"):
        GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Writer Process of started for {file_name}', ignore=False)
        try:
                df.write.format("delta").mode("overwrite").saveAsTable(target_table)
                GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Writer Process completed for {file_name}', ignore=False)
        except Exception as e:
                #GLOBALLOG.error(msg=f'Error writing to target table {target_table} :  ' + str(e), optExcInfo=True)
                raise e

# COMMAND ----------

pipeline = ETLPipeline(
    spark=spark,
    globallog= GLOBALLOG,
    env_mode=settings.env_mode,
    batch_execution_id=batch_execution_id,
    workflow_name=workflow_name,
    task_name=task_name,
    target_table=target_table,
    reader=Gold_reader,
    transformer=Gold_transformer,
    writer=delta_writer,
    reader_kwargs={"table_name":table_name},
    transformer_kwargs={},
    writer_kwargs={"target_table": target_table, "mode": "overwrite"},
    is_first_task=is_first_task,
    is_last_task=is_last_task
)


# COMMAND ----------

pipeline.run()
