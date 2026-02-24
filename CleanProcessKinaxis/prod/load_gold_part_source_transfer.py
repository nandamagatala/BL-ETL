# Databricks notebook source
dbutils.widgets.text("batch_execution_id", "")
dbutils.widgets.text("table_name", "")
dbutils.widgets.text("sku_table", "")
dbutils.widgets.text("client_equivalence_matrix", "")
dbutils.widgets.text("sku_equivalence_matrix", "")
dbutils.widgets.text("customer_table", "")
dbutils.widgets.text("bom_table", "")
dbutils.widgets.text("part_table", "")
dbutils.widgets.text("rr_table", "")
dbutils.widgets.text("site_table", "")
dbutils.widgets.text("workflow_name", "")
dbutils.widgets.text("task_name", "")
dbutils.widgets.text("file_name", "")
dbutils.widgets.text("target_table", "")
dbutils.widgets.dropdown("is_first_task", "false", ["true", "false"])
dbutils.widgets.dropdown("is_last_task", "false", ["true", "false"])
dbutils.widgets.text("env", "")

env = dbutils.widgets.get("env")
batch_execution_id = dbutils.widgets.get("batch_execution_id")
table_name = dbutils.widgets.get("table_name")
sku_table = dbutils.widgets.get("sku_table")
client_equivalence_matrix = dbutils.widgets.get("client_equivalence_matrix")
sku_equivalence_matrix = dbutils.widgets.get("sku_equivalence_matrix")
customer_table = dbutils.widgets.get("customer_table")
bom_table = dbutils.widgets.get("bom_table")
part_table = dbutils.widgets.get("part_table")
rr_table = dbutils.widgets.get("rr_table")
site_table = dbutils.widgets.get("site_table")
workflow_name = dbutils.widgets.get("workflow_name")
task_name = dbutils.widgets.get("task_name")
file_name = dbutils.widgets.get("file_name")
target_table = dbutils.widgets.get("target_table")
is_first_task = dbutils.widgets.get("is_first_task") == "true"
is_last_task = dbutils.widgets.get("is_last_task") == "true"




# COMMAND ----------

import os

# COMMAND ----------

token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')
 
test_branch = os.environ.get("TEST_BRANCH")
branch = test_branch or branch
 
%pip install azure-identity azure-keyvault-secrets
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import sys
from ETLReusable import ETLPipeline
from validation_utils import ValidationUtils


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
       # GLOBALLOG.error(f'Error in Gold  Reader Process: {str(e)}', ignore=False)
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

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.functions import lower, trim, concat_ws, lit, col, count as spark_count
import re

def Gold_transformer(
    df, 
    sku_table: str = None, 
    client_equivalence_matrix: str = None,
    sku_equivalence_matrix: str = None,
    customer_table: str = None,
    bom_table: str = None,
    part_table: str = None,
    rr_table: str = None,
    site_table: str = None,
    task_execution_id: str = None, 
    workflow_execution_id: str = None
):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Transformation Process started', ignore=False)
    try:
        # Load tables
        master_df = df
        sku_df = spark.table(sku_table)
        customer_df = spark.table(customer_table)
        bom_df = spark.table(bom_table)
        part_df = spark.table(part_table)
        rr_df = spark.table(rr_table)
        site_df = (
        spark.table(site_table)
        .filter(F.col("site_type").isin("SUPPLIER", "PRODUCTIONPLANT"))
        .select("value")
        )

 
        Step1_df = (
        sku_df
        .filter(F.lower(F.col("required_receiptrequisition_pt")) == "x")
        .filter(F.lower(F.col("Buy-Sell")) != "x")
        .filter(
        F.col("sku_code").rlike("^[A-Za-z].*") &   
        (~F.lower(F.col("sku_code")).like("%material%"))   
        )
        .select(
        "sku_code",
        "id_producing_plant",
        F.col("client_code").alias("client_code"),
        "producing_plant"
        )) 

        display(Step1_df)

        FG_df = Step1_df.alias("join").join(
            rr_df.alias("rr"),
            (F.col("join.sku_code") == F.col("rr.sku_code")) &
            (F.col("join.id_producing_plant") == F.col("rr.id_producing_plant")) &
            (F.col("join.client_code") == F.col("rr.client_code")),
            how="left"
        ).select(
            "join.*",
            "rr.ratio"
        )

        
        # Apply client & SKU equivalence mapping (debug)
        debug_dfFG = apply_client_sku_equivalence_debug(
            spark,
            df=FG_df,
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
        duplicate_rows = debug_dfFG.withColumn(
            "dup_count",
            spark_count("*").over(window_spec)
        ).filter(col("dup_count") > 1)

        # Apply final equivalence mapping
        transformed_dfFG = apply_client_sku_equivalence(
            spark,
            df=FG_df,
            client_matrix_table=client_equivalence_matrix,
            sku_matrix_table=sku_equivalence_matrix,
            client_col="client_code",
            sku_col="sku_code",
            enable_sku_equivalence=True
        ).dropDuplicates()

        mapped_dfFG = (part_df.alias("p").join(
        transformed_dfFG.alias("t"),
        F.col("p.name") == F.col("t.sku_code"),
        how="inner"
        ).filter(F.col("t.id_producing_plant") != F.col("p.site_value"))   
        .select(
        F.col("t.sku_code"),
        F.col("t.id_producing_plant"),
        F.col("p.site_value").alias("client_code"), 
        F.col("t.producing_plant"),
        F.col("p.business_model"),
        F.col("p.sitevalue_name"),
        F.col("p.name").alias("part_partname"),
        F.when(
            F.col("p.site_value") == F.col("t.client_code"),
            F.col("t.ratio")
        ).otherwise(F.lit(0)).alias("ratio")
    )) 
    

        # Step 5: Join with customer table
        transformed_dfFG1 = mapped_dfFG.alias("transform").join(
            customer_df.alias("cust"),
            col("transform.client_code") == col("cust.site_value"),
            how="inner"
        )

        

        # Step 6: Add identifiers
        Scen1_row_df = (
        transformed_dfFG1
        .withColumn("basekey", F.lit(None).cast("string"))
        .withColumn("partname", F.col("sku_code"))
        .withColumn("transferpartname", F.col("sku_code"))
        .withColumn("partsite", F.concat_ws("_", F.col("cust.site_name"), F.col("client_code")))
        .filter(
            (F.col("partsite") == F.col("sitevalue_name")) &
            (F.col("partname") == F.col("part_partname"))
        )
        .filter(F.col("business_model") != "PROFIT_SPLIT")
        .withColumn("suppliersite", F.concat_ws("_", F.col("producing_plant"), F.col("id_producing_plant")))
        .withColumn("transfersite", F.concat_ws("_", F.col("producing_plant"), F.col("id_producing_plant")))
        .withColumn("source_id", F.concat_ws("_", F.col("sku_code"), F.col("client_code")))
        .withColumn("supplier_id", F.col("id_producing_plant"))
        .withColumn("multipleqty", F.lit(0))
        .withColumn("minimumqty", F.lit(0))
        .withColumn("fixedleadtime", F.lit(0))
        .withColumn("target", F.col("ratio"))
        .withColumn("business_model", F.col("business_model"))
        .withColumn("type", F.lit("Transfer"))
        .withColumn("table", F.lit("Scen1").cast("string"))
        .withColumn("client_code", F.col("client_code"))
        .withColumn("execution_id", F.lit(task_execution_id))
        .withColumn("workflow_execution_id", F.lit(workflow_execution_id))
        .select(
            "basekey", "partname", "transferpartname", "partsite", "suppliersite", "transfersite",
            "source_id", "supplier_id", "multipleqty", "minimumqty", "fixedleadtime", "target", "business_model", "type", "table","client_code",
            "execution_id", "workflow_execution_id"
            ).join(site_df, F.col("partsite") == F.col("value"), "left_anti")
        )

        business_keys = [
          "partname",
          "partsite",
          "suppliersite",
          "transfersite",
          "source_id",
          "supplier_id",
          "type",
          "table"
          ]
 


        Scen1_df = (
      Scen1_row_df
     .groupBy(*business_keys)
         .agg(
        F.max("target").alias("target"),
        F.first("basekey").alias("basekey"),
        F.first("transferpartname").alias("transferpartname"),
        F.first("multipleqty").alias("multipleqty"),
        F.first("minimumqty").alias("minimumqty"),
        F.first("fixedleadtime").alias("fixedleadtime"),
        F.first("business_model").alias("business_model"),
        F.first("execution_id").alias("execution_id"),
        F.first("workflow_execution_id").alias("workflow_execution_id")
         ))



        #==============================================================================================================#
        bom_filtered = bom_df.filter(
            lower(trim(col("Requirement"))) == "x"
        )

        
        step1_df = bom_filtered.alias("bom").join(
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
            col("mpp.approved_supplier"), 
            col("mpp.rounding_unit"), 
            col("mpp.moq"), 
            col("mpp.lead_time"), 
        )

        
        step2_df = (
        step1_df.alias("j")
       .join(
        sku_df.alias("spp"),
        (F.col("j.component") == F.col("spp.sku_code")) &
        (F.col("j.id_producing_plant") == F.col("spp.client_code")) &
        (F.col("j.id_supplier") == F.col("spp.id_producing_plant")),
        how="left"
         )
         .select(
        F.col("j.sku_code"),
        F.col("j.component"),
        F.col("j.id_producing_plant"),
        F.col("j.id_supplier"),
        F.col("spp.client_code").alias("client_code"),
        F.col("j.approved_supplier"),
        F.col("j.rounding_unit"),
        F.col("j.moq"),
        F.col("j.lead_time")
         )
        )


        print("step2_df count:", step2_df.count())
        step2_df.show(5, truncate=False)

        step3_df = (
    step2_df.alias("joined")
    .join(
        rr_df.alias("rr"),
        (F.col("joined.component") == F.col("rr.sku_code")) &
        (F.col("joined.id_producing_plant") == F.col("rr.client_code")) &
        (F.col("joined.id_supplier") == F.col("rr.id_producing_plant")),
        how="left"
    )
    .select(
        F.col("joined.sku_code"),
        F.col("joined.component"),
        F.col("joined.id_producing_plant"),
        F.col("joined.id_supplier"),
        F.col("joined.client_code").alias("client_code"),
        F.col("joined.approved_supplier"),
        F.col("joined.rounding_unit"),
        F.col("joined.moq"),
        F.col("joined.lead_time"),
        F.coalesce(F.col("rr.ratio"), F.lit(0.0)).cast(DoubleType()).alias("ratio")
    )
)



      # step3_df = step2_df.select(
      # F.col("joined.sku_code"),
      # F.col("joined.component"),
      # F.col("joined.id_producing_plant"),
      # F.col("joined.id_supplier"), 
      # F.col("spp.client_code"),
      # F.col("joined.approved_supplier"),
      # F.col("joined.rounding_unit"), 
      # F.col("joined.moq"), 
      # F.col("joined.lead_time"), 
      # F.lit(0).cast(DoubleType()).alias("ratio")
      # )

        

        sku_filtered = sku_df.filter(lower(col("Buy-Sell")) == "x")

        step4_df = (
            sku_filtered.alias("sku")
            .join(
                rr_df.alias("rr"),
                (col("sku.sku_code") == col("rr.sku_code")) &
                (col("sku.id_producing_plant") == col("rr.id_producing_plant")),
                how="left"
            )
            .select(
                col("rr.sku_code").alias("sku_code"),
                col("rr.sku_code").alias("component"),
                col("rr.id_producing_plant"),
                col("rr.id_producing_plant").alias("id_supplier"),
                col("rr.client_code"),
                col("rr.producing_plant").alias("approved_supplier"),
                (col("rr.moq") * col("rr.ratio")).alias("rounding_unit"), 
                col("rr.moq").alias("moq"),
                col("rr.lead_time").alias("lead_time"),   
                col("rr.ratio").alias("ratio")
            )
                )
        
        RM_df = step3_df.unionByName(step4_df)

        # Apply client & SKU equivalence mapping (debug)
        debug_df = apply_client_sku_equivalence_debug(
            spark,
            df=RM_df,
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
        duplicate_rows = debug_df.withColumn(
            "dup_count",
            spark_count("*").over(window_spec)
        ).filter(col("dup_count") > 1)

        # Apply final equivalence mapping
        transformed_df = apply_client_sku_equivalence(
            spark,
            df=RM_df,
            client_matrix_table=client_equivalence_matrix,
            sku_matrix_table=sku_equivalence_matrix,
            client_col="client_code",
            sku_col="sku_code",
            enable_sku_equivalence=True
        ).dropDuplicates()

        print("transformed_df count:", transformed_df.count())
        transformed_df.show(5, truncate=False)

        mapped_df = ( part_df.alias("p").join(
        transformed_df.alias("t"),
        F.col("p.name") == F.col("t.component"),  
        how="inner"
        ).select(
        F.col("t.sku_code"),
        F.col("t.component"),
        F.col("t.id_producing_plant"),
        F.col("t.id_supplier"), 
        F.col("t.client_code"),
        F.col("p.site_value"),
        F.col("t.approved_supplier"),
        F.col("t.rounding_unit"), 
        F.col("t.moq"), 
        F.col("t.lead_time"),
        F.col("p.business_model").alias("business_model"),
        F.col("p.sitevalue_name"),
        F.col("p.name").alias("part_partname"),
        F.when(
            F.col("p.site_value") == F.col("t.client_code"),
            F.col("t.ratio")
        ).otherwise(F.lit(0)).alias("ratio")
    )) 


        

        print("mapped_df count:", mapped_df.count())
        mapped_df.show(5, truncate=False)


        # Step 5: Join with customer table
        transformed_df1 = mapped_df.alias("transform").join(
            customer_df.alias("cust"),
            col("transform.client_code") == col("cust.site_value"),
            how="inner"
        )

        
        print("transformed_df1 count:", transformed_df1.count())
        transformed_df1.show(5, truncate=False)

        
        Scen2_row_df = (
        transformed_df1
        .withColumn("basekey", F.lit(None).cast("string"))
        .withColumn("partname", F.col("component"))
        .withColumn("transferpartname", F.col("component"))
        .withColumn("partsite", F.concat_ws("_", F.col("cust.site_name"), F.col("transform.client_code")))
        .withColumn("suppliersite", F.concat_ws("_", F.col("approved_supplier"), F.col("id_supplier")))   
        .withColumn("transfersite", F.concat_ws("_", F.col("approved_supplier"), F.col("id_supplier")))
        .withColumn("source_id", F.concat_ws("_", F.col("component"), F.col("transform.site_value")))
        .withColumn("supplier_id", F.col("id_supplier"))
        .withColumn("multipleqty", F.col("rounding_unit"))
        .withColumn("minimumqty", F.col("moq"))
        .withColumn("fixedleadtime", F.col("lead_time"))
        .withColumn("target", F.col("ratio"))
        .withColumn("business_model", F.col("business_model"))
        .withColumn("type", F.lit("Transfer"))
        .withColumn("table", F.lit("Scen2").cast("string"))
        .withColumn("execution_id", F.lit(task_execution_id))
        .withColumn("workflow_execution_id", F.lit(workflow_execution_id))
        .filter(
            (F.concat_ws("_", F.col("cust.site_name"), F.col("transform.client_code")) == F.col("sitevalue_name")) &
            (F.col("component") == F.col("part_partname"))
        )
        .select(
        "basekey", "partname", "transferpartname", "partsite", "suppliersite", "transfersite",
        "source_id", "supplier_id","multipleqty", "minimumqty", "fixedleadtime","target", "business_model", "type", "table",
        "execution_id", "workflow_execution_id"
        )
        .distinct()
        )

        business_keys = [
          "partname",
          "partsite",
          "suppliersite",
          "transfersite",
          "source_id",
          "supplier_id",
          "type",
          "table"
          ]
        

        Scen2_df = (
        Scen2_row_df
        .groupBy(*business_keys)
        .agg(
        F.max("target").alias("target"),
        F.first("basekey").alias("basekey"),
        F.first("transferpartname").alias("transferpartname"),
        F.first("multipleqty").alias("multipleqty"),
        F.first("minimumqty").alias("minimumqty"),
        F.first("fixedleadtime").alias("fixedleadtime"),
        F.first("business_model").alias("business_model"),
        F.first("execution_id").alias("execution_id"),
        F.first("workflow_execution_id").alias("workflow_execution_id")
         ))





      #==============================================================================================
        
        
        mapped_dfFG3 = (
        part_df
        .select(
        F.col("name").alias("sku_code"),
        F.col("site_value").alias("client_code"),
        F.col("sitevalue_name").alias("sitevalue_name"),
         "business_model"
         ))


       
        print("mapped_dfFG3 count:", mapped_dfFG3.count())
        mapped_dfFG3.show(5, truncate=False)

         # Step 5: Join with customer table
        transformed_dfFG13 = mapped_dfFG3.alias("transform").join(
           customer_df.alias("cust"),
           col("transform.client_code") == col("cust.site_value"),
           how="inner"
       )

       
        print("transformed_dfFG13 count:", transformed_dfFG13.count())
        transformed_dfFG13.show(5, truncate=False)

        Scen3_df = (
        transformed_dfFG13
       .withColumn("basekey", F.lit(None).cast("string"))
       .withColumn("partname", F.col("sku_code"))
       .withColumn("transferpartname", F.col("sku_code"))
       .withColumn("partsite", F.concat_ws("_", F.col("cust.site_name"), F.col("client_code")))
       .withColumn("suppliersite", F.concat_ws("_", F.col("cust.site_name"), F.col("client_code")))
       .withColumn("transfersite", F.concat_ws("_", F.col("cust.site_name"), F.col("client_code")))
       .withColumn("source_id", F.concat_ws("_", F.col("sku_code"), F.col("client_code")))
       .withColumn("supplier_id", F.concat_ws("_", F.col("cust.site_name"), F.col("client_code")))
       .withColumn("multipleqty", F.lit(0))
        .withColumn("minimumqty", F.lit(0))
        .withColumn("fixedleadtime", F.lit(0))
        .withColumn("target", F.lit(0))
       .withColumn("business_model", F.col("business_model"))
       .withColumn("type", F.lit("Transfer"))
       .withColumn("table", F.lit("Scen3").cast("string"))
       .withColumn("execution_id", F.lit(task_execution_id))
       .withColumn("workflow_execution_id", F.lit(workflow_execution_id))
       .filter(F.col("business_model") == "PROFIT_SPLIT")   
       .select(
       "basekey", "partname", "transferpartname", "partsite", "suppliersite", "transfersite", 
       "source_id", "supplier_id","multipleqty", "minimumqty", "fixedleadtime","target", "business_model", "type", "table",
       "execution_id", "workflow_execution_id"
        ))

        print("Scen3_df count:", Scen3_df.count())
        Scen3_df.show(5, truncate=False)

        basket_df = (Scen1_df.unionByName(Scen2_df).unionByName(Scen3_df))

        dedup_keys = [
         "partname",
          "partsite",
          "suppliersite",
          "transfersite",
         "source_id",
         "supplier_id",
          "type"
        ]

        priority_window = Window.partitionBy(*dedup_keys).orderBy(
         F.when(F.col("table") == "Scen2", 1)
         .when(F.col("table") == "Scen1", 2)
         .otherwise(3)
        )

        basket_df = (
          basket_df
          .withColumn("rn", F.row_number().over(priority_window))
           .filter(F.col("rn") == 1)
          .drop("rn")
        )


    
        # Step 8: Integration ID and record key hash
        integration_id_expr = F.concat_ws(
            "~", 
            F.col("basekey"), F.col("partname"), F.col("partsite"), F.col("transfersite"),
            F.col("source_id"), F.col("supplier_id"), F.col("type")
        )

        final_columns = [
            "basekey", "partname","transferpartname", "partsite", "suppliersite","transfersite", "source_id", "supplier_id", "multipleqty", "minimumqty", "fixedleadtime","target", "type", "business_model", "table", "integration_id","execution_id", "workflow_execution_id","create_timestamp", "last_updated_timestamp", "record_key_hash"
        ]

        result_df = (
            basket_df
            .withColumn("integration_id", integration_id_expr)
            .withColumn("create_timestamp", lit(validator.get_gt_tz_now()))
            .withColumn("last_updated_timestamp", lit(validator.get_gt_tz_now()))
            .withColumn("record_key_hash", F.sha2(integration_id_expr, 256))
            .select(final_columns)
            .distinct()
        )

        print("result_df count:", result_df.count())
        result_df.show(5, truncate=False)

        df = result_df

        validated_df = validator.check_reference(
            df=df,                              # Your DataFrame to validate
            df_cols=["partname","partsite"],     # Columns in the main DataFrame
            ref_table_name= part_table, # Reference table in your catalog
            table_cols=["name", "sitevalue_name"],   # Matching columns in the reference table
            task_execution_id=task_execution_id,   # Current task execution ID
            workflow_execution_id=workflow_execution_id,   # Current workflow execution ID
            table_name=re.search(r'([^\.]+)$', target_table).group(1),
            report_type="error",
            filter_rows=False
        )

        validated_df = validator.check_reference(
            df=df,                              # Your DataFrame to validate
            df_cols=["partname","suppliersite"],     # Columns in the main DataFrame
            ref_table_name= part_table, # Reference table in your catalog
            table_cols=["name", "sitevalue_name"],   # Matching columns in the reference table
            task_execution_id=task_execution_id,   # Current task execution ID
            workflow_execution_id=workflow_execution_id,   # Current workflow execution ID
            table_name=re.search(r'([^\.]+)$', target_table).group(1),
            report_type="True",
            filter_rows=False
        )

        validated_df = validator.check_reference(
            df=df,                              
            df_cols=["partname","transfersite"],    
            ref_table_name= part_table, 
            table_cols=["name", "sitevalue_name"],   
            task_execution_id=task_execution_id,   
            workflow_execution_id=workflow_execution_id,  
            table_name=re.search(r'([^\.]+)$', target_table).group(1),
            report_type="Error",
            filter_rows=False
        )


        GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Transformation Process completed', ignore=False)
        return validated_df

    except Exception as e:
       # GLOBALLOG.error(f'Error in Gold Transformation Process: {str(e)}', ignore=False)
        raise e


# COMMAND ----------

def delta_writer(df, target_table,task_execution_id:str =None,workflow_execution_id:str =None ,mode="overwrite"):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Writer Process of started', ignore=False)
    try:
        df.write.format("delta").mode("overwrite").saveAsTable(target_table)
        GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Writer Process completed', ignore=False)
    except Exception as e:
     #   GLOBALLOG.error(msg=f'Error writing to target table {target_table} :  ' + str(e), optExcInfo=True)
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
    transformer_kwargs={"sku_table": sku_table,"client_equivalence_matrix": client_equivalence_matrix, "customer_table": customer_table,"sku_equivalence_matrix": sku_equivalence_matrix,"bom_table": bom_table,"part_table": part_table,"site_table": site_table,"rr_table": rr_table},
    writer_kwargs={"target_table": target_table, "mode": "overwrite"},
    is_first_task=is_first_task,
    is_last_task=is_last_task
)


# COMMAND ----------

pipeline.run()
