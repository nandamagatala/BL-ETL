# Databricks notebook source
dbutils.widgets.text("batch_execution_id", "")
dbutils.widgets.text("table_name", "")
dbutils.widgets.text("sku_table", "")
dbutils.widgets.text("client_equivalence_matrix", "")
dbutils.widgets.text("sku_equivalence_matrix", "")
dbutils.widgets.text("customer_table", "")
dbutils.widgets.text("cost_table", "")
dbutils.widgets.text("workflow_name", "")
dbutils.widgets.text("task_name", "")
dbutils.widgets.text("file_name", "")
dbutils.widgets.text("target_table", "")
dbutils.widgets.dropdown("is_first_task", "false", ["true", "false"])
dbutils.widgets.dropdown("is_last_task", "false", ["true", "false"])


batch_execution_id = dbutils.widgets.get("batch_execution_id")
table_name = dbutils.widgets.get("table_name")
sku_table = dbutils.widgets.get("sku_table")
client_equivalence_matrix = dbutils.widgets.get("client_equivalence_matrix")
sku_equivalence_matrix = dbutils.widgets.get("sku_equivalence_matrix")
customer_table = dbutils.widgets.get("customer_table")
cost_table = dbutils.widgets.get("cost_table")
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
sys.path.append("/Workspace/Users/nsira@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/sharedutils")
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
        #df=None
        #df = spark.table("beliv_prd.synexis.error_test")


        df = validator.check_read_status(
            df=df,
            table_name="gold_part_source_make",
            task_execution_id=task_execution_id,
            workflow_execution_id=workflow_execution_id
        )
        
        GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Reader Process completed', ignore=False)
        return df
    except Exception as e:
        GLOBALLOG.error(f'Error in Gold  Reader Process: {str(e)}', ignore=False)
        raise e


# COMMAND ----------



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
from pyspark.sql.functions import col, count as spark_count

def Gold_transformer(
    df, 
    sku_table: str = None, 
    client_equivalence_matrix: str = None,
    sku_equivalence_matrix: str = None,
    customer_table: str = None,
    cost_table: str = None,
    task_execution_id: str = None, 
    workflow_execution_id: str = None
):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Transformation Process started', ignore=False)
    try:
        # Load tables
        rr_df = df
        sku_df = spark.table(sku_table)
        customer_df = spark.table(customer_table)
        cost_df = spark.table(cost_table)

        ## Step 1: Select necessary columns
        #step1_df = sku_df.filter(F.lower(F.col("required_receiptrequisition_pt")) == "x").alias("spp"). \
        #select(
        #    "sku_code",
        #    "id_producing_plant",
        #    F.col("client_code").alias("client_code"),
        #    "client_name",
        #    "producing_plant")

        step1_df = (
        sku_df
        .filter(F.lower(F.col("required_receiptrequisition_pt")) == "x")
        .filter(F.lower(F.col("Buy-Sell")) != "x")
        #.filter(
        # F.col("sku_code").rlike("^[A-Za-z].*") &  # starts with alphabet
        #(~F.lower(F.col("sku_code")).like("%material%"))  # case-insensitive exclusion
        #)
        .select(
        "sku_code",
        "id_producing_plant",
        F.col("client_code").alias("client_code"),
        "client_name",
        "producing_plant"
        ))

        print("step1_df count:", step1_df.count())
        step1_df.show(5, truncate=False)

        # Step 2: Join with rr data
        step2_df = step1_df.alias("join").join(
            rr_df.alias("rr"),
            (F.col("join.sku_code") == F.col("rr.sku_code")) &
            (F.col("join.id_producing_plant") == F.col("rr.id_producing_plant")) &
            (F.col("join.client_code") == F.col("rr.client_code")),
            how="left"
        ).select(
            "join.*",
            "rr.moq",
            "rr.lead_time",
            "rr.ratio"
        )

        print("step2_df count:", step2_df.count())
        step2_df.show(5, truncate=False)

        # Step 3: Join with cost table
        #step3_df = step2_df.alias("joined").join(
        #    cost_df.alias("cost"),
        #    (F.col("joined.sku_code") == F.col("cost.material")) &
        #    (F.col("joined.client_code") == F.col("cost.cod_cliente")) &
        #    (F.col("joined.id_producing_plant") == F.col("cost.id_producing_plant")),
        #    how="left"
        #).filter(
        #F.col("cost.Mes") == F.month(F.current_date())
        #).select(
        #    "joined.*",
        #    "cost.tipo_costo",
        #    "cost.valor"
        #) 

        
        current_month = F.month(F.current_date())

        step3_df = (
        step2_df.alias("joined")
        .join(
        cost_df.alias("cost"),
        (F.col("joined.sku_code") == F.col("cost.material")) &
        (F.col("joined.client_code") == F.col("cost.cod_cliente")) &
        (F.col("joined.id_producing_plant") == F.col("cost.id_producing_plant")) &
        (F.col("cost.Mes") == current_month),  # include only current month cost
        how="left"
         )
        .select(
        "joined.*",
        "cost.tipo_costo",
        F.coalesce(F.col("cost.valor"), F.lit(0)).alias("valor")  # default missing cost to 0
        )
        )

        print("step3_df count:", step3_df.count())
        step3_df.show(5, truncate=False)

        # Apply client & SKU equivalence mapping (debug)
        debug_df = apply_client_sku_equivalence_debug(
            spark,
            df=step3_df,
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
            df=step3_df,
            client_matrix_table=client_equivalence_matrix,
            sku_matrix_table=sku_equivalence_matrix,
            client_col="client_code",
            sku_col="sku_code",
            enable_sku_equivalence=True
        ).dropDuplicates()

        print("transformed_df count:", transformed_df.count())
        transformed_df.show(5, truncate=False)

        # Step 5: Join with customer table
        transformed_df1 = transformed_df.alias("transform").join(
            customer_df.alias("cust"),
            col("transform.client_code") == col("cust.site_value"),
            how="inner"
        )

        print("transformed_df1 count:", transformed_df1.count())
        transformed_df1.show(5, truncate=False)

        # Step 6: Add identifiers
        enriched_df = (
            transformed_df1
            .withColumn("basekey", F.lit(None).cast("string"))
            .withColumn("partname", F.col("sku_code"))
            .withColumn("partsite", F.concat_ws("_", F.col("producing_plant"), F.col("id_producing_plant")))
            #.withColumn("suppliersite", F.concat_ws("_", F.col("client_code"), F.col("cust.site_name")))
            .withColumn("suppliersite", F.concat_ws("_", F.col("producing_plant"), F.col("id_producing_plant")))#Should work
            .withColumn("source_id", F.concat_ws("_", F.col("sku_code"), F.col("client_code")))
            .withColumn("supplier_id", F.col("id_producing_plant"))
            .withColumn("minimumqty", F.col("moq") * F.col("ratio"))
            .withColumn("fixedleadtime", F.col("lead_time"))
            .withColumn("type", F.lit("make"))
            .withColumn("execution_id", F.lit(task_execution_id))
            .withColumn("workflow_execution_id", F.lit(workflow_execution_id))
        )

        # Step 7: Aggregate costs
        basket_df = enriched_df.groupBy(
            "basekey", "partname", "partsite", "suppliersite", "source_id", "supplier_id",
            "minimumqty", "fixedleadtime", "type", "execution_id", "workflow_execution_id"
        ).agg(
            F.sum(F.col("valor")).alias("unitcost"),
            F.sum(F.when(F.col("tipo_costo") == "RAW MATERIALS", F.col("valor")).otherwise(0)).alias("materialcost"),
            F.sum(F.when(F.col("tipo_costo") == "PRODUCTION FEE", F.col("valor")).otherwise(0)).alias("laborcost"),
            F.sum(F.when(F.col("tipo_costo") == "STRATEGIC MATERIALS", F.col("valor")).otherwise(0)).alias("overheadcost"),
            F.sum(F.when(F.col("tipo_costo").isin("FREIGHT", "ESCENARIOS"), F.col("valor")).otherwise(0)).alias("overheadcost2")
        )

        # Step 8: Integration ID and record key hash
        integration_id_expr = F.concat_ws(
            "~", 
            F.col("basekey"), F.col("partname"), F.col("partsite"), F.col("suppliersite"),
            F.col("source_id"), F.col("supplier_id"), F.col("minimumqty"),
            F.col("unitcost"), F.col("materialcost"), F.col("laborcost"),
            F.col("overheadcost"), F.col("overheadcost2"), F.col("fixedleadtime")
        )

        final_columns = [
            "basekey", "partname", "partsite", "suppliersite", "source_id", "supplier_id",
            "minimumqty", "unitcost", "materialcost", "laborcost", "overheadcost",
            "overheadcost2", "fixedleadtime", "type", "integration_id",
            "execution_id", "workflow_execution_id","create_timestamp","last_updated_timestamp","record_key_hash"
        ]

        result_df = (
            basket_df
            .withColumn("integration_id", integration_id_expr)
            .withColumn("create_timestamp", F.current_timestamp())
            .withColumn("last_updated_timestamp", F.current_timestamp())
            .withColumn("record_key_hash", F.sha2(integration_id_expr, 256))
            .select(final_columns)
            .distinct()
        )

        print("result_df count:", result_df.count())
        result_df.show(5, truncate=False)


        df = validator.check_duplicates(
              df=result_df,
              key_columns=["partname", "partsite","suppliersite","source_id","supplier_id"],
              task_execution_id=task_execution_id,
              workflow_execution_id=workflow_execution_id,
              table_name="gold_part_source_make"
          )
        
        #df_final = result_df.union(result_df.limit(5).withColumn("header_site", lit("9999")))
        df = result_df#.withColumn("site", lit(9999))

        validated_df = validator.check_reference(
            df=df,                              # Your DataFrame to validate
            df_cols=["partname", "partsite"],     # Columns in the main DataFrame
            ref_table_name= "beliv_prd.synexis.gold_part_master", # Reference table in your catalog
            table_cols=["name", "sitevalue_name"],   # Matching columns in the reference table
            task_execution_id=task_execution_id,   # Current task execution ID
            workflow_execution_id=workflow_execution_id,   # Current workflow execution ID
            table_name="gold_part_source_make",
            report_type="error",
            filter_rows=False
        )
        

        GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Transformation Process completed', ignore=False)
        return validated_df

    except Exception as e:
        GLOBALLOG.error(f'Error in Gold Transformation Process: {str(e)}', ignore=False)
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
                        target.minimumqty = source.minimumqty,
                        target.unitcost = source.unitcost,
                        target.materialcost = source.materialcost,
                        target.laborcost = source.laborcost,
                        target.overheadcost = source.overheadcost,
                        target.overheadcost2 = source.overheadcost2,
                        target.fixedleadtime = source.fixedleadtime,
                        target.last_updated_timestamp = current_timestamp(),
                        target.execution_id = '{task_execution_id}',
                        target.workflow_execution_id = '{workflow_execution_id}'
                WHEN NOT MATCHED THEN
                INSERT *
                """)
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
    writer=gold_writer,
    reader_kwargs={"table_name":table_name},
    transformer_kwargs={"sku_table": sku_table,"client_equivalence_matrix": client_equivalence_matrix, "customer_table": customer_table,"sku_equivalence_matrix": sku_equivalence_matrix,"cost_table": cost_table},
    writer_kwargs={"target_table": target_table, "mode": "overwrite"},
    is_first_task=is_first_task,
    is_last_task=is_last_task
)


# COMMAND ----------

pipeline.run()
