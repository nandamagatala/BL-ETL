# Databricks notebook source
dbutils.widgets.text("batch_execution_id", "")
dbutils.widgets.text("workflow_name", "")
dbutils.widgets.text("task_name", "")
dbutils.widgets.dropdown("is_first_task", "false", ["true", "false"])
dbutils.widgets.dropdown("is_last_task", "false", ["true", "false"])
dbutils.widgets.text("source_path", "")
dbutils.widgets.text("file_name", "")
dbutils.widgets.text("target_table", "")
dbutils.widgets.text("client_equivalence_matrix", "")
dbutils.widgets.text("sku_equivalence_matrix", "")

batch_execution_id = dbutils.widgets.get("batch_execution_id")
workflow_name = dbutils.widgets.get("workflow_name")
task_name = dbutils.widgets.get("task_name")
is_first_task = dbutils.widgets.get("is_first_task") == "true"
is_last_task = dbutils.widgets.get("is_last_task") == "true"
source_path = dbutils.widgets.get("source_path")
file_name = dbutils.widgets.get("file_name")
target_table = dbutils.widgets.get("target_table")
client_equivalence_matrix = dbutils.widgets.get("client_equivalence_matrix")
sku_equivalence_matrix = dbutils.widgets.get("sku_equivalence_matrix")

# COMMAND ----------

token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
# branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')
branch = "test_synexis"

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
import os
import re
from ETLReusable import ETLPipeline
from validation_utils import ValidationUtils

# COMMAND ----------

import pandas as pd
import os
from pandas_methods import uniformidad_tipos_pd
from azureconnection import AzureConnection
from librarytools import GlobalLog
from pyspark.sql.functions import (
    col, expr, lit, current_date, current_timestamp, year,
    sha2, concat_ws,regexp_extract, trim
)
from datetime import datetime
from pyspark.sql.utils import AnalysisException
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)
pd.set_option('display.max_columns', None)

# COMMAND ----------

# import sys
# sys.path.append("/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/sharedutils")
# from ETLReusable import ETLPipeline
# import os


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

settings = Settings()
azure_conn=AzureConnection(settings.DLBELIVDATA_CONNECTION)
azure_conn.connect()
GLOBALLOG = GlobalLog(filename=target_table,
                      fuente=target_table,
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

# COMMAND ----------

print(settings.CRUDOS_CONTAINER_NAME)

# COMMAND ----------

def silver_reader(spark, source_path, file_name, schema, incremental_column=None, last_run_timestamp=None, 
                  task_execution_id:str =None, workflow_execution_id:str =None):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Silver Reader Process started', ignore=False)
    try:
        files = azure_conn.lista_blobs(settings.CRUDOS_CONTAINER_NAME, basePath=source_path, extension='.xlsx')
        if (source_path + file_name) in files:
            file_path = source_path + file_name
            df = azure_conn.download_file_to_dataframe(
                container=settings.CRUDOS_CONTAINER_NAME,
                path=file_path,
                sheet_name='Hoja1', 
                skiprows=1             
            )

            df.columns = [str(col) for col in df.columns]
            for col in df.columns:
                if df[col].dtype == 'object':
                    df[col] = df[col].astype(str).replace('nan', None)

            for field in schema.fields:
                if field.name in df.columns and isinstance(field.dataType, StringType):
                    df[field.name] = df[field.name].astype(str)

            # Convert pandas DataFrame to Spark DataFrame
            df = spark.createDataFrame(df, schema=schema)
            count = df.count()
            GLOBALLOG.info(f'{GLOBALLOG.filename} Silver Reader Process completed with count {count}', ignore=False)
            # display(df)
            return df
    except FileNotFoundError as fnf_err:
        GLOBALLOG.error(msg=f'File not found error: {fnf_err}', optExcInfo=True)
        raise fnf_err

    except Exception as e:
        GLOBALLOG.error(msg=f'Error reading file {source_path} / {file_name} :  ' + str(e), optExcInfo=True)
        raise e

# COMMAND ----------

from pyspark.sql.functions import col, coalesce

def apply_client_sku_equivalence(
    spark,
    df,
    client_matrix_table: str,
    sku_matrix_table: str = None,
    client_col: str = None,  
    sku_col: str = None,
    enable_sku_equivalence: bool = True          
):
    """
    • Step‑1: Replace client_col using client_equivalence_matrix  
    • Step‑2: (optional) Replace sku_col using sku_equivalence_matrix  
       if the DataFrame already contains a column named sku_col.
    """

    # ── 1  Client‑code normalisation ───────────────────────────────────
    client_eq = spark.table(client_matrix_table)
    df1 = (
        df.join(
            client_eq,
            df[client_col] == client_eq.client_code_alternative,
            how="left"
        )
        .withColumn(
            f"{client_col}_final",
            coalesce(col("client_code_principal"), col(client_col))
        )
        .drop("client_code_principal", "client_code_alternative", client_col)
        .withColumnRenamed(f"{client_col}_final", client_col)
    )

    # ──   SKU‑code normalisation (if sku_col exists) ─────────────────
    if enable_sku_equivalence:
        sku_eq = spark.table(sku_matrix_table)

        df2 = (
            df1.join(
                sku_eq,
                (df1[client_col] == sku_eq.client_code_custom) &
                (df1[sku_col] == sku_eq.sku_code_custom_alternative),
                how="left"
            )
            .withColumn(
                f"{sku_col}_final",
                coalesce(col("sku_code_custom_principal"), col(sku_col))
            )
            .drop(
                "sku_code_custom_principal",
                "sku_code_custom_alternative",
                "client_code_custom",
                sku_col
            )
            .withColumnRenamed(f"{sku_col}_final", sku_col)
        )
        return df2

    return df1


# COMMAND ----------

from pyspark.sql.functions import trim, col, coalesce
def silver_transformer(df,client_equivalence_matrix:str = None ,sku_equivalence_matrix:str = None,task_execution_id:str =None,workflow_execution_id:str =None):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Silver Transormation Process started', ignore=False)
    try:
        # Carefully alias each trimmed column to its correct name
        base_df = df.select(
            trim(col("sku_code")).alias("sku_code"),
            trim(col("sku_description")).alias("sku_description"),
            trim(col("client_code")).alias("client_code"),
            trim(col("client_name")).alias("client_name"),
            trim(col("id_producing_plant ")).alias("id_producing_plant"), 
            trim(col("producing_plant")).alias("producing_plant"),
            trim(col("Type")).alias("type"),
            trim(col("MOQ")).alias("moq"),
            trim(col("Lead time")).alias("lead_time"),
            trim(col("Safety Stock")).alias("safety_stock"),
            trim(col("Ratio")).alias("ratio")
        )

        melted_df = base_df.selectExpr("sku_code", "sku_description", "client_code", "client_name", "id_producing_plant","producing_plant","type","moq","lead_time","safety_stock","ratio")

        final_df= apply_client_sku_equivalence(spark,df=melted_df,client_matrix_table= client_equivalence_matrix,  sku_matrix_table= sku_equivalence_matrix, client_col= "client_code", sku_col="sku_code",enable_sku_equivalence = True)

        integration_id_expr = concat_ws("~", col("sku_code"), col("sku_description"), col("client_code"), col("client_name"), col("id_producing_plant"), col("producing_plant"), col("moq"), col("lead_time"), col("safety_stock"), col("ratio"))

        
        # df = df.dropDuplicates(["integration_id"])
        final_df = final_df.dropDuplicates()



        df = final_df.withColumn("integration_id", integration_id_expr) \
            .withColumn("record_key_hash", sha2(integration_id_expr.cast("binary"), 256)) \
            .withColumn("execution_id", lit(task_execution_id)) \
            .withColumn("workflow_execution_id", lit(workflow_execution_id)) \
            .withColumn("create_timestamp", current_timestamp()) \
            .withColumn("last_updated_timestamp", current_timestamp())

        GLOBALLOG.info(f'{GLOBALLOG.filename} Silver Transormation Process completed', ignore=False)
        return df
    except Exception as e:
        GLOBALLOG.error(msg=f'Error in Transormation of target table {target_table} :  ' + str(e),optExcInfo=True)
        raise e

# COMMAND ----------

# def delta_writer(df,
#                  target_table,
#                  task_execution_id: str | None = None,
#                  workflow_execution_id: str | None = None,
#                  mode: str = "overwrite"):
#     GLOBALLOG.info(f'{GLOBALLOG.filename} Silver Writer Process started', ignore=False)

#     try:
#         # ── Register view ────────────────────────────────────────────────
#         df.createOrReplaceTempView("updates")

#         # ── DEBUG: show duplicates that would break MERGE ───────────────
#         dup_df = spark.sql("""
#             SELECT record_key_hash, COUNT(*) AS cnt
#             FROM updates
#             GROUP BY record_key_hash
#             HAVING cnt > 1
#         """)
#         if dup_df.count() > 0:
#             print("⚠️  Duplicate record_key_hash rows in source (top 20):")
#             dup_df.show(20, truncate=False)

#         # ── MERGE operation ──────────────────────────────────────────────
#         spark.sql(f"""
#             MERGE INTO {target_table} AS target
#             USING updates AS source
#             ON target.record_key_hash = source.record_key_hash
#             WHEN MATCHED AND NOT (target.price <=> source.price) THEN
#               UPDATE SET
#                 target.price                 = source.price,
#                 target.last_updated_timestamp= current_timestamp(),
#                 target.execution_id          = source.execution_id
#             WHEN NOT MATCHED THEN
#               INSERT *
#         """)

#     except Exception as e:
#         GLOBALLOG.error(
#             msg=f'Error writing to target table {target_table}: {e}',
#             optExcInfo=True
#         )
#         raise
#     GLOBALLOG.info(f'{GLOBALLOG.filename} Silver Writer Process completed', ignore=False)


# COMMAND ----------

from pyspark.sql.functions import current_timestamp, col, lit

def delta_writer(df, target_table, task_execution_id: str = None, workflow_execution_id: str = None, mode="overwrite"):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Silver Writer Process started', ignore=False)
    try:
        if not spark.catalog.tableExists(target_table):
            df.write.format("delta").mode("overwrite").saveAsTable(target_table)
        else:
            df.createOrReplaceTempView("updates")
            spark.sql(f"""
                MERGE INTO {target_table} AS target
                USING updates AS source
                ON target.record_key_hash = source.record_key_hash
                WHEN MATCHED THEN
                    UPDATE SET
                        target.type = source.type,
                        target.moq = source.moq,
                        target.lead_time = source.lead_time,
                        target.safety_stock = source.safety_stock,
                        target.ratio = source.ratio,
                        target.last_updated_timestamp = current_timestamp(),
                        target.execution_id = source.execution_id
                WHEN NOT MATCHED THEN
                    INSERT *
            """)
    except Exception as e:
        GLOBALLOG.error(msg=f'Error writing to target table {target_table} :  ' + str(e), optExcInfo=True)
        raise e
    GLOBALLOG.info(f'{GLOBALLOG.filename} Silver Writer Process completed', ignore=False)

# COMMAND ----------

schedule_receipt_schema = (
    StructType()
    .add("sku_code",            StringType(),  True)
    .add("sku_description",       StringType(),  True)
    .add("client_code",               StringType(),  True)
    .add("client_name",        StringType(),  True)
    .add("id_producing_plant ",              StringType(),  True)
    .add("producing_plant",           StringType(),  True)
    .add("Type",           StringType(),  True)
    .add("MOQ",            StringType(),  True)
    .add("Lead time",            StringType(),  True)
    .add("Safety Stock",            StringType(),  True)
    .add("Ratio",            StringType(),  True)
)

# COMMAND ----------

pipeline = ETLPipeline(
    spark=spark,
    globallog= GLOBALLOG,
    env_mode=settings.env_mode,
    batch_execution_id=batch_execution_id,
    workflow_name=workflow_name,
    task_name=task_name,
    target_table=target_table,
    reader=silver_reader,
    transformer=silver_transformer,
    writer=delta_writer,
    reader_kwargs={
        "source_path": source_path,
        "file_name": file_name,
        "schema": schedule_receipt_schema,
        "incremental_column": None,
        "last_run_timestamp": None
    },
    transformer_kwargs={"client_equivalence_matrix": client_equivalence_matrix, 
                        "sku_equivalence_matrix": sku_equivalence_matrix},
    writer_kwargs={"target_table": target_table, "mode": "overwrite"},
    is_first_task=is_first_task,
    is_last_task=is_last_task
)

pipeline.run()


# COMMAND ----------

query = "SELECT * FROM beliv_prd.catalogs.sku_equivalence_matrix where sku_code_custom_alternative= 'BA018624'"
df = spark.sql(query)
display(df)
