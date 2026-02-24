# Databricks notebook source
dbutils.widgets.text("batch_execution_id", "")
dbutils.widgets.text("table_name", "")
dbutils.widgets.text("sku_table", "")
dbutils.widgets.text("bom_table", "")
dbutils.widgets.text("part_table", "")
dbutils.widgets.text("rr_table", "")
dbutils.widgets.text("cost_table", "")
dbutils.widgets.text("client_equivalence_matrix", "")
dbutils.widgets.text("sku_equivalence_matrix", "")
dbutils.widgets.text("customer_table", "")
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
bom_table = dbutils.widgets.get("bom_table")
part_table = dbutils.widgets.get("part_table")
rr_table = dbutils.widgets.get("rr_table")
cost_table = dbutils.widgets.get("cost_table")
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
      #  GLOBALLOG.error(f'Error in Gold  Reader Process: {str(e)}', ignore=False)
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

from pyspark.sql.functions import (
    col, concat_ws, sha2, lit, current_timestamp, lower, trim,
    regexp_replace, format_string
)
from pyspark.sql.window import Window
from pyspark.sql.functions import count as spark_count
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
import re

def Gold_transformer(
    df,
    sku_table: str = None,
    bom_table: str = None,
    rr_table: str = None,
    cost_table: str = None,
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
        rr_df = spark.table(rr_table)
        cost_df = spark.table(cost_table)

        # filter BOM where Requirement == "x"
        bom_filtered = bom_df.filter(lower(trim(col("Requirement"))) == "x")

        step1_df = (
            bom_filtered.alias("bom")
            .join(
                master_df.alias("mpp"),
                (col("bom.sku_code") == col("mpp.sku_code")) &
                (col("bom.component") == col("mpp.component")) &
                (col("bom.id_producing_plant") == col("mpp.id_producing_plant")),
                how="left"
            )
            .select(
                col("mpp.sku_code").alias("sku_code"),
                col("mpp.component").alias("component"),
                col("mpp.id_producing_plant"),
                col("mpp.id_supplier"),
                col("mpp.umb"),
                col("mpp.rounding_unit"),
                col("mpp.moq"),
                col("mpp.unit_cost"),
                col("mpp.lead_time"),
                col("mpp.approved_supplier"),
            )
        )


        step2_df = (
    step1_df.alias("joined")
    .join(
        sku_df.alias("spp"),
        (F.col("joined.component") == F.col("spp.sku_code")) &
        (F.col("joined.id_producing_plant") == F.col("spp.client_code")) &
        (F.col("joined.id_supplier") == F.col("spp.id_producing_plant")),
        how="left"
    )
    .select(
        F.col("joined.sku_code"),
        F.col("joined.component"),
        F.col("joined.id_producing_plant"),
        F.col("joined.id_supplier"),
        F.col("spp.client_code").alias("client_code"),
        F.col("joined.umb"),
        F.col("joined.rounding_unit"),
        F.col("joined.moq"),
        F.col("joined.unit_cost"),
        F.col("joined.lead_time"),
        F.col("joined.approved_supplier")
    )
)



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
        F.col("joined.umb"),
        F.col("joined.rounding_unit"),
        F.col("joined.moq"),
        F.col("joined.unit_cost"),
        F.col("joined.lead_time"),
        F.coalesce(F.col("rr.ratio"), F.lit(0.0)).cast(DoubleType()).alias("ratio")
     )
        )

      #--------------FINISHED GOODS--------------#  

        sku_filtered = sku_df.filter(lower(col("`Buy-Sell`")) == "x")

        step4_df = (
        sku_filtered
        .withColumn("sku_code", trim(col("sku_code")))
        .withColumn("id_producing_plant", trim(col("id_producing_plant")))
        .alias("sku")
        .join(
        rr_df
            .withColumn("sku_code", trim(col("sku_code")))
            .withColumn("id_producing_plant", trim(col("id_producing_plant")))
            .alias("rr"),
        (col("sku.sku_code") == col("rr.sku_code")) &
        (col("sku.id_producing_plant") == col("rr.id_producing_plant")),
        how="left"
        )
        .select(
        col("rr.sku_code").alias("sku_code"),
        col("rr.sku_code").alias("component"),
        col("rr.id_producing_plant"),
        col("rr.id_producing_plant").alias("id_supplier"),
        lit("").alias("umb"),
        (col("rr.moq") * col("rr.ratio")).cast("int").alias("rounding_unit"),
        col("rr.moq").alias("moq"),
        col("rr.lead_time").alias("lead_time"),
        col("rr.client_code"),
        col("rr.producing_plant").alias("approved_supplier"),
        col("rr.ratio").alias("ratio"),
         )
            )


        # current month for cost lookup
        current_month = F.month(F.current_date())

        cost_agg_df = (
        cost_df
        .filter(F.col("Mes") == current_month)
        .groupBy("material", "cod_cliente", "id_producing_plant")
        .agg(F.sum("valor").alias("total_cost"))
        )
        

        step5_df = (
        step4_df.alias("joined")
        .join(
        cost_agg_df.alias("cost"),
        (F.col("joined.sku_code") == F.col("cost.material")) &
        (F.col("joined.client_code") == F.col("cost.cod_cliente")) &
        (F.col("joined.id_producing_plant") == F.col("cost.id_producing_plant")),
        how="left"
        )
        .select(
        "joined.*",
        F.coalesce(F.col("cost.total_cost"), F.lit(0)).alias("unit_cost")
        )
        )


        basket_df = step3_df.unionByName(step5_df) 


        debug_df = apply_client_sku_equivalence_debug(
            spark,
            df=basket_df,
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
            df=basket_df,
            client_matrix_table=client_equivalence_matrix,
            sku_matrix_table=sku_equivalence_matrix,
            client_col="client_code",
            sku_col="sku_code",
            enable_sku_equivalence=True
        ).dropDuplicates()

        transformed_df1 = transformed_df.alias("transform").join(
            customer_df.alias("cust"),
            col("transform.client_code") == col("cust.site_value"),
            how="inner"
        )

        # integration id that will be materialized in result_df
        integration_id_expr = concat_ws("~",
            col("basekey"), col("partname"), col("partsite"), col("suppliersite"),
            col("source_id"), col("supplier_id"), col("supplier_uom"),
            col("multipleqty"), col("minimumqty"), col("unitcost"), col("fixedleadtime")
        )

        result_df = transformed_df1.select(
            lit(None).cast("string").alias("basekey"),
            col("component").alias("partname"),
            concat_ws("_", col("approved_supplier"), col("id_supplier")).alias("partsite"),
            concat_ws("_", col("approved_supplier"), col("id_supplier")).alias("suppliersite"),
            concat_ws("_", col("component"), col("client_code")).alias("source_id"),
            col("id_supplier").alias("supplier_id"),
            col("umb").alias("supplier_uom"),
            col("rounding_unit").alias("multipleqty"),
            col("moq").alias("minimumqty"),
            format_string("%.2f", regexp_replace(col("unit_cost").cast("string"), "[$]", "").cast("double")).alias("unitcost"),
            col("lead_time").alias("fixedleadtime"),
            col("ratio").alias("target")
        ).withColumn(
            "type", lit("buy")
        ).withColumn(
            "integration_id", integration_id_expr
        ).withColumn(
            "execution_id", lit(task_execution_id)
        ).withColumn(
            "workflow_execution_id", lit(workflow_execution_id)
        ).withColumn(
            "create_timestamp", lit(validator.get_gt_tz_now())
        ).withColumn(
            "last_updated_timestamp", lit(validator.get_gt_tz_now())
        ).withColumn(
            "record_key_hash", sha2(
                concat_ws("~",
                    col("basekey"),
                    col("partname"),
                    col("partsite"),
                    col("suppliersite"),
                    col("source_id"),
                    col("supplier_id"),
                    col("supplier_uom"),
                    col("multipleqty"),
                    col("minimumqty"),
                    col("unitcost"),
                    col("fixedleadtime")
                ), 256
            )
        ).distinct()


        df_checked = validator.check_duplicates(
            df=result_df,
            key_columns=["partname", "partsite", "suppliersite", "source_id", "supplier_id", "supplier_uom"],
            task_execution_id=task_execution_id,
            workflow_execution_id=workflow_execution_id,
            table_name=re.search(r'([^\.]+)$', target_table).group(1),
        )

        validated_df = validator.check_reference(
            df=df_checked,
            df_cols=["partname", "partsite"],
            ref_table_name=part_table,  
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

from pyspark.sql.functions import current_timestamp, col , lit

def gold_writer(df, target_table, task_execution_id: str = None, workflow_execution_id: str = None, mode="overwrite"):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Writer Process started', ignore=False)
    try:
        if not spark.catalog.tableExists(target_table):
                df.write.format("delta").mode("overwrite").saveAsTable(target_table)
        else:

                df.createOrReplaceTempView("gold_updates")
                
                spark.sql(f"""
                MERGE INTO {target_table} AS target
                USING gold_updates AS source
                ON target.record_key_hash = source.record_key_hash
                WHEN MATCHED THEN
                UPDATE SET
                        target.supplier_uom = source.supplier_uom,
                        target.multipleqty = source.multipleqty,
                        target.minimumqty = source.minimumqty,
                        target.unitcost = source.unitcost,
                        target.fixedleadtime = source.fixedleadtime,
                        target.target = source.target,
                        target.last_updated_timestamp = convert_timezone('America/Guatemala', current_timestamp()),
                        target.execution_id = '{task_execution_id}',
                        target.workflow_execution_id = '{workflow_execution_id}'
                WHEN NOT MATCHED THEN
                INSERT *
                """)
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
    writer=gold_writer,
    reader_kwargs={"table_name":table_name},
    transformer_kwargs={"sku_table": sku_table, "bom_table": bom_table,"client_equivalence_matrix": client_equivalence_matrix, "customer_table": customer_table,"sku_equivalence_matrix": sku_equivalence_matrix,"rr_table": rr_table,"cost_table": cost_table},
    writer_kwargs={"target_table": target_table, "mode": "overwrite"},
    is_first_task=is_first_task,
    is_last_task=is_last_task
)


# COMMAND ----------

pipeline.run()
