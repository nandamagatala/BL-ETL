# Databricks notebook source
   
dbutils.widgets.text("batch_execution_id", "")
dbutils.widgets.text("table_name", "")
dbutils.widgets.text("tbl_partsourcemake", "")
dbutils.widgets.text("tbl_partsourcetransfer", "")
dbutils.widgets.text("supplier_table", "")
dbutils.widgets.text("workflow_name", "")
dbutils.widgets.text("task_name", "")
dbutils.widgets.text("file_name", "")
dbutils.widgets.text("target_table", "")
dbutils.widgets.dropdown("is_first_task", "false", ["true", "false"])
dbutils.widgets.dropdown("is_last_task", "false", ["true", "false"])


batch_execution_id = dbutils.widgets.get("batch_execution_id")
table_name = dbutils.widgets.get("table_name")
tbl_partsourcemake = dbutils.widgets.get("tbl_partsourcemake")
tbl_partsourcetransfer = dbutils.widgets.get("tbl_partsourcetransfer")
supplier_table = dbutils.widgets.get("supplier_table")
workflow_name = dbutils.widgets.get("workflow_name")
task_name = dbutils.widgets.get("task_name")
file_name = dbutils.widgets.get("file_name")
target_table = dbutils.widgets.get("target_table")
is_first_task = dbutils.widgets.get("is_first_task") == "true"
is_last_task = dbutils.widgets.get("is_last_task") == "true"




# COMMAND ----------

token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install pandas
%pip install fsspec
%pip install pyarrow
%pip install openpyxl
%pip install fastparquet
%pip install azure-identity azure-keyvault-secrets
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import sys
sys.path.append("/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/sharedutils")
from ETLReusable import ETLPipeline
from validation_utils import ValidationUtils
import os

# COMMAND ----------

class Settings():
    def __init__(self):
    # ENVIRONMENT
        try:
            self.env_mode = dbutils.widgets.get('ENV_MODE')
        except:
            self.env_mode = "kvBelivDataProd"
        self.kinaxis_env_mode = "kvBelivDataProd" if os.environ.get('KINAXIS_ENV') == "PRD" else "kvBelivDataDev"
        # STORAGE CLOUD
        self.DLBELIVDATA_NAME           = dbutils.secrets.get(scope=self.env_mode, key='DLBELIVDATA-NAME')
        self.DLBELIVDATA_KEY_CONNECTION = dbutils.secrets.get(scope=self.env_mode, key='DLBELIVDATA-KEY-CONNECTION')
        self.DLBELIVDATA_CONNECTION     = dbutils.secrets.get(scope=self.env_mode, key='DLBELIVDATA-CONNECTION')
        self.SFTP_USERNAME = dbutils.secrets.get(scope=self.kinaxis_env_mode, key='SFTP-KINAXYS-USERNAME')
        self.SFTP_PASSWORD = dbutils.secrets.get(scope=self.kinaxis_env_mode, key='SFTP-KYNAXYS-PASSWORD')

        # CONTAINER
        self.CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
        self.PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
        # LOG
        self.LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
        self.LOG_FILE      = os.environ.get('LOG_FILE')
        self.SYNEXYS_CONTAINER_NAME = "synexys"
        
        if self.kinaxis_env_mode == "kvBelivDataProd":
            self.STORAGE_ACCOUNT = os.environ.get('PROD_STORAGE_ACCOUNT')
            self.SFTP_SERVER = os.environ.get('PROD_KINAXIS_SFTP_SERVER')
            self.SFTP_PORT = os.environ.get('PROD_KINAXIS_SFTP_PORT')
        else:
            self.STORAGE_ACCOUNT = os.environ.get('DEV_STORAGE_ACCOUNT')
            self.SFTP_SERVER = os.environ.get('DEV_KINAXIS_SFTP_SERVER')
            self.SFTP_PORT = os.environ.get('DEV_KINAXIS_SFTP_PORT')


# COMMAND ----------

from pyspark.sql.types import StructType,StructField, StringType, IntegerType
from pyspark.sql.functions import (
    col, expr, lit, current_date, current_timestamp, year,
    sha2, concat_ws
)

# COMMAND ----------

from datetime import datetime
from pyspark.sql.types import StructType
from pyspark.sql.utils import AnalysisException
from pandas_methods import uniformidad_tipos_pd
from azureconnection import AzureConnection
from librarytools import GlobalLog
from pyspark.sql.functions import (
    col, lit, concat_ws, sha2, sum, when, expr
)
from pyspark.sql.window import Window
from pyspark.sql.types import *
from pyspark.sql.functions import *


# COMMAND ----------

settings = Settings()
azure_conn=AzureConnection(settings.DLBELIVDATA_CONNECTION)
azure_conn.connect()
GLOBALLOG = GlobalLog(filename="gold_part_source",
                      fuente='gold_part_source',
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

from pyspark.sql.functions import col, concat_ws

def Gold_reader(spark,table_name:str = None, task_execution_id: str = None, workflow_execution_id: str = None):
    # Read base tables
    GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Reader Process started', ignore=False)
    try:
        df=spark.table(table_name)
        
        GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Reader Process completed', ignore=False)
        return df
    except Exception as e:
        GLOBALLOG.error(f'Error in Gold  Reader Process: {str(e)}', ignore=False)
        raise e
    


# COMMAND ----------

from pyspark.sql.types import DecimalType
from pyspark.sql.functions import round
from pyspark.sql.functions import sum as _sum, first

def Gold_transformer(df,tbl_partsourcemake: str = None,tbl_partsourcetransfer: str = None,task_execution_id: str = None, workflow_execution_id: str = None):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Transformation Process started', ignore=False)
    try:
        
        
        # df here is gold_part_source_buy
        partsourcebuy_df = df.select(
            col("source_id").alias("source_id"),
            col("partsite").alias("destination_site_value"),
            col("supplier_id").alias("supplier_id"),
            col("suppliersite").alias("source_supplier_site_value")
        )

        # Load gold_part_source_make
        partsourcemake_df = spark.table(tbl_partsourcemake).select(
            col("source_id"),
            col("partsite").alias("destination_site_value"),
            col("supplier_id"),
            col("suppliersite").alias("source_supplier_site_value")
        )

        # Load gold_part_source_transfer
        partsourcetransfer_df = spark.table(tbl_partsourcetransfer).select(
            col("source_id"),
            col("partsite").alias("destination_site_value"), #transfersite
            col("supplier_id"),
            col("suppliersite").alias("source_supplier_site_value")#suppliersite SHOULD ALSO BE transfersite
        )

        # Union both datasets and get distinct
        combined_df = (partsourcebuy_df.unionByName(partsourcemake_df).unionByName(partsourcetransfer_df).distinct())
        # combined_df = partsourcebuy_df.distinct()
        
        df = combined_df#.withColumn("site", lit(9999))

        df = validator.check_reference(
                df=df,
                df_cols=["supplier_id"],
                ref_table_name=  supplier_table,
                table_cols=["id"],
                task_execution_id=task_execution_id,
                workflow_execution_id=workflow_execution_id,
                table_name="gold_part_source",
                report_type="error",
                filter_rows=False
        )
        GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Transformation Process completed', ignore=False)

        return df


    except Exception as e:
       GLOBALLOG.error(f"Error in Gold Transformation: {str(e)}", ignore=False)
       raise


# COMMAND ----------

def delta_writer(df, target_table,task_execution_id:str =None,workflow_execution_id:str =None ,mode="overwrite"):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Writer Process of started', ignore=False)
    try:
        df.write.format("delta").mode("overwrite").saveAsTable(target_table)
        GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Writer Process completed', ignore=False)
    except Exception as e:
        GLOBALLOG.error(msg=f'Error writing to target table {target_table} :  ' + str(e), optExcInfo=True)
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
    transformer_kwargs={"tbl_partsourcemake": tbl_partsourcemake,"tbl_partsourcetransfer": tbl_partsourcetransfer},
    writer_kwargs={"target_table": target_table, "mode": "overwrite"},
    is_first_task=is_first_task,
    is_last_task=is_last_task
)


# COMMAND ----------

pipeline.run()

# COMMAND ----------

print("Saurabh2")

# COMMAND ----------

ddl_query = "SHOW CREATE TABLE beliv_dev.synexis.gold_stockout"
ddl_df = spark.sql(ddl_query)
display(ddl_df)

# COMMAND ----------

from pyspark.sql.functions import col, sum, when

# Load the table
df = spark.table("beliv_dev.synexis.gold_part_source")

# Generate NULL count for each column
null_counts = df.select([sum(when(col(c).isNull(), 1).otherwise(0)).alias(c) for c in df.columns])

#null_counts.show(truncate=False)
display(null_counts)
print(df.count())
