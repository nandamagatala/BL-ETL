# Databricks notebook source
dbutils.widgets.text("batch_execution_id", "")
dbutils.widgets.text("table_name", "")
dbutils.widgets.text("sku_table", "")
dbutils.widgets.text("bom_table", "")
dbutils.widgets.text("client_equivalence_matrix", "")
dbutils.widgets.text("sku_equivalence_matrix", "")
dbutils.widgets.text("customer_table", "")
dbutils.widgets.text("workflow_name", "")
dbutils.widgets.text("task_name", "")
dbutils.widgets.text("file_name", "")
dbutils.widgets.text("target_table", "")
dbutils.widgets.dropdown("is_first_task", "false", ["true", "false"])
dbutils.widgets.dropdown("is_last_task", "false", ["true", "false"])


batch_execution_id = dbutils.widgets.get("batch_execution_id")
table_name = dbutils.widgets.get("table_name")
sku_table = dbutils.widgets.get("sku_table")
bom_table = dbutils.widgets.get("bom_table")
client_equivalence_matrix = dbutils.widgets.get("client_equivalence_matrix")
sku_equivalence_matrix = dbutils.widgets.get("sku_equivalence_matrix")
customer_table = dbutils.widgets.get("customer_table")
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
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import sys
sys.path.append("/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/sharedutils")
from ETLReusable import ETLPipeline
from validation_utils import ValidationUtils
import os

# COMMAND ----------

# DBTITLE 1,ions ...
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
    col, expr, lit, current_date, current_timestamp, year,
    sha2, concat_ws
)

# COMMAND ----------

from datetime import datetime
from pyspark.sql.types import StructType
from pyspark.sql.utils import AnalysisException

# COMMAND ----------

from pyspark.sql.functions import col, concat_ws
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

def Gold_reader(spark,table_name:str = None, task_execution_id: str = None, workflow_execution_id: str = None):
    # Read source tables
    GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Reader Process started', ignore=False)
    try:
        df=spark.table(table_name)
        
        GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Reader Process completed', ignore=False)
        return df
    except Exception as e:
        GLOBALLOG.error(f'Error in Gold  Reader Process: {str(e)}', ignore=False)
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

from pyspark.sql.functions import col, coalesce

def apply_client_sku_equivalence_debug(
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
        # .drop("client_code_principal", "client_code_alternative", client_col)
        # .withColumnRenamed(f"{client_col}_final", client_col)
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
            # .drop(
            #     "sku_code_custom_principal",
            #     "sku_code_custom_alternative",
            #     "client_code_custom",
            #     sku_col
            # )
            # .withColumnRenamed(f"{sku_col}_final", sku_col)
        )
        return df2

    return df1


# COMMAND ----------

from pyspark.sql.functions import col, concat_ws, sha2, lit, current_timestamp, lower, trim
from pyspark.sql.window import Window
from pyspark.sql.functions import count as spark_count
from pyspark.sql import functions as F

def Gold_transformer(
    df, 
    sku_table: str = None, 
    bom_table: str = None,
    client_equivalence_matrix: str = None,
    sku_equivalence_matrix: str = None,
    customer_table: str = None,
    task_execution_id: str = None, 
    workflow_execution_id: str = None
):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Transformation Process started', ignore=False)
    try:
        master_df = df
        sku_df = spark.table(sku_table)
        bom_df = spark.table(bom_table)
        customer_df = spark.table(customer_table)

        
        bom_filtered = bom_df.filter(
            lower(trim(col("Requirement"))) == "x" 

        ) 

        
        bom_mpp_df = bom_filtered.alias("bom").join(
            master_df.alias("mpp"),
            (col("bom.sku_code") == col("mpp.sku_code")) &
            (col("bom.component") == col("mpp.component")) &
            (col("bom.id_producing_plant") == col("mpp.id_producing_plant")),
            how="left"  
        ).select(
            col("mpp.sku_code").alias("sku_code"),
            col("mpp.component").alias("component"),
            col("mpp.id_producing_plant"),
            col("mpp.id_supplier"),
            col("mpp.approved_supplier")
        )


        RM_df = bom_mpp_df.alias("bom_mpp").join(
            sku_df.alias("spp"),
            (col("bom_mpp.component") == col("spp.sku_code")) &
            (col("bom_mpp.id_producing_plant") == col("spp.client_code")) & 
            (col("bom_mpp.id_supplier") == col("spp.id_producing_plant")),
            how="left"
        ).select(
            col("bom_mpp.component").alias("sku_code"),
            col("bom_mpp.id_supplier").alias("id_supplier"),
            col("bom_mpp.approved_supplier").alias("name"),
            col("bom_mpp.id_supplier").alias("client_code"),
            col("spp.client_name"),
        )

        
        FG_df = sku_df.filter(F.lower(F.col("required_receiptrequisition_pt")) == "x").alias("spp"). \
            select(
            col("spp.sku_code").alias("sku_code"),
            col("spp.id_producing_plant").alias("id_supplier"),
            col("spp.producing_plant").alias("name"),
            col("spp.id_producing_plant").alias("client_code"),
            col("spp.client_name"),
        )

        
        union_df = FG_df.unionByName(RM_df)
          

        debug_df = apply_client_sku_equivalence_debug(
            spark,
            df=union_df,
            client_matrix_table=client_equivalence_matrix,
            sku_matrix_table=sku_equivalence_matrix,
            client_col="client_code",
            sku_col="sku_code",
            enable_sku_equivalence=True
        )

        window_spec = Window.partitionBy(
            col("sku_code_final"),
            col("client_code_final"),
            col("id_producing_plant")
        )

        debug_df_with_count = debug_df.withColumn(
            "dup_count",
            spark_count("*").over(window_spec)
        )

        duplicate_rows = debug_df_with_count.filter(col("dup_count") > 1)

        transformed_df = apply_client_sku_equivalence(
            spark,
            df=union_df,
            client_matrix_table=client_equivalence_matrix,
            sku_matrix_table=sku_equivalence_matrix,
            client_col="client_code",
            sku_col="sku_code",
            enable_sku_equivalence=True
        ).dropDuplicates()


        
        transformed_df1 = transformed_df.alias("transform").join(
            customer_df.alias("cust"),
            (col("transform.client_code") == col("cust.site_value")),
            how="inner"
        )

        result_df = transformed_df1.select(
            col("sku_code").alias("partname"),
            concat_ws("_", col("cust.site_name"), col("client_code")).alias("partsite"),
            concat_ws("_", col("cust.site_name"), col("id_supplier")).alias("suppliersite"), # What I think we should do 
            #concat_ws("_", col("client_code"), col("name")).alias("suppliersite"), 
            #concat_ws("_", col("client_code"), col("cust.site_name")).alias("suppliersite"), #this is matching with supplier 
            #concat_ws("_", col("id_supplier"), col("name")).alias("suppliersite"), #if belive comes back with error
            col("id_supplier").alias("supplier_id")
        ).withColumn(
            "integration_id", lit(None).cast("string")
        ).withColumn(
            "execution_id", lit(task_execution_id)
        ).withColumn(
            "workflow_execution_id", lit(workflow_execution_id)
        ).withColumn(
            "create_timestamp", current_timestamp()
        ).withColumn(
            "last_updated_timestamp", current_timestamp()
        ).withColumn(
            "record_key_hash", sha2(
                concat_ws("~",
                    col("partname"),
                    col("partsite"),
                    col("suppliersite"),
                    col("supplier_id")
                ), 256
            )
        ).distinct()

        
        #final_union_df = final_union_df.withColumn("site_value", lit(9999))
        # final_union_df= final_union_df.union(final_union_df.limit(10))
        # Example: duplicate check
        df = validator.check_duplicates(
                df=result_df,
                key_columns=["partname", "partsite"],
                task_execution_id=task_execution_id,
                workflow_execution_id=workflow_execution_id,
                table_name="gold_part_supplier_mapping"
            )
        df = result_df#.withColumn("site", lit(9999))
        df = validator.check_reference(
                df=df,
                df_cols=["partname","partsite"],
                ref_table_name="beliv_prd.synexis.gold_part_master",
                table_cols=["name","sitevalue_name"],
                task_execution_id=task_execution_id,
                workflow_execution_id=workflow_execution_id,
                table_name="gold_part_supplier_mapping",
                report_type="error",
                filter_rows=False
        )

        GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Transformation Process completed', ignore=False)
        return df

    except Exception as e:
        GLOBALLOG.error(f'Error in Gold Transformation Process: {str(e)}', ignore=False)
        raise e


# COMMAND ----------

def delta_writer(result_df, target_table, task_execution_id: str = None, workflow_execution_id: str = None, mode="overwrite"):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Writer Process started', ignore=False)
    try:
        result_df.write.format("delta").mode(mode).saveAsTable(target_table)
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
    transformer_kwargs={"sku_table": sku_table, "bom_table": bom_table,"client_equivalence_matrix": client_equivalence_matrix, "customer_table": customer_table,"sku_equivalence_matrix": sku_equivalence_matrix},
    writer_kwargs={"target_table": target_table, "mode": "overwrite"},
    is_first_task=is_first_task,
    is_last_task=is_last_task
)


# COMMAND ----------

pipeline.run()
