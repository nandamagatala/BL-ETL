# Databricks notebook source
dbutils.widgets.text("batch_execution_id", "")
dbutils.widgets.text("table_name", "")
dbutils.widgets.text("pricing_table", "")
dbutils.widgets.text("customer_table", "")
dbutils.widgets.text("inventory_table", "")
dbutils.widgets.text("part_table", "")
dbutils.widgets.text("workflow_name", "")
dbutils.widgets.text("task_name", "")
dbutils.widgets.text("file_name", "")
dbutils.widgets.text("target_table", "")
dbutils.widgets.dropdown("is_first_task", "false", ["true", "false"])
dbutils.widgets.dropdown("is_last_task", "false", ["true", "false"])


batch_execution_id = dbutils.widgets.get("batch_execution_id")
table_name = dbutils.widgets.get("table_name")
pricing_table = dbutils.widgets.get("pricing_table")
customer_table = dbutils.widgets.get("customer_table")
inventory_table = dbutils.widgets.get("inventory_table")
part_table = dbutils.widgets.get("part_table")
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

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.functions import col, count as spark_count, regexp_replace, format_string

def Gold_transformer(
    df,
    customer_table: str = None,
    pricing_table: str = None,
    inventory_table: str = None,
    part_table: str = None,
    task_execution_id: str = None, 
    workflow_execution_id: str = None
):
    GLOBALLOG.info(f'{GLOBALLOG.filename} Gold Transformation Process started', ignore=False)
    try:
        # Load tables
        rr_df = df
        pricing_df = spark.table(pricing_table)
        inventory_df = spark.table(inventory_table)
        part_df = spark.table(part_table)
        customer_df = spark.table(customer_table)

        # Step 1: Select necessary columns from inventory
        
        inventory_df = (
        inventory_df
        .filter((F.col("type") == "on_order") & (F.col("report_date") > F.lit("2025-05-31")))
        .select(
        "client_code_custom",
        "sku_code_custom",
        "report_date",
        "quantity",
        "type",
        "id_producing_plant"
            )
        )

        # Step 1a: Filter for report_date between 1st and 20th of the month 

        inventory_df = (
         inventory_df
        .filter(F.dayofmonth("report_date").between(1, 20))
        .filter(
        (F.month("report_date") == F.month(F.current_date())) &
        (F.year("report_date") == F.year(F.current_date()))
         )
            )


        # Step 1b: Keep only latest record per Part-Site combination
        window_spec = Window.partitionBy("sku_code_custom", "client_code_custom").orderBy(F.col("report_date").desc())
        inventory_df = (
        inventory_df
        .withColumn("row_num", F.row_number().over(window_spec))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
        )

        # Step 1c: Extract month from report_date
        inventory_df = inventory_df.withColumn("report_month", F.month("report_date"))

        # Step 2: Join with pricing_df, including month match
        inv_price_df = (
         inventory_df.alias("inv")
         .join(
        pricing_df.alias("pr"),
        (F.col("inv.sku_code_custom") == F.col("pr.material")) &
        (F.col("inv.client_code_custom") == F.col("pr.client_code")) &
        (F.col("inv.report_month") == F.col("pr.month_number")),
        how="left"
        )
        .select("inv.*", "pr.price")
        )

        ## Step 3: Join with sku table
        #step3_df = inv_price_df.alias("joined").join(
        #    sku_df.alias("sku"),
        #    (F.col("joined.sku_code_custom") == F.col("sku.sku_code")) &
        #    (F.col("joined.client_code_custom") == F.col("sku.client_code")),
        #    how="inner"
        #).select("joined.*", "sku.id_producing_plant")

        ## Step 4: Join with original df (rr_df)
        #step4_df = step3_df.alias("join").join(
        #    rr_df.alias("rr"),
        #    (F.col("join.sku_code_custom") == F.col("rr.sku_code")) &
        #    (F.col("join.client_code_custom") == F.col("rr.client_code")),
        #    how="left"
        #).select("join.*", "rr.lead_time")

        

        ## Apply client & SKU equivalence mapping (debug)
        #debug_df = apply_client_sku_equivalence_debug(
        #    spark,
        #    df=step4_df,
        #    client_matrix_table=client_equivalence_matrix,
        #    sku_matrix_table=sku_equivalence_matrix,
        #    client_col="client_code_custom",
        #    sku_col="sku_code_custom",
        #    enable_sku_equivalence=True
        #)
#
        #window_spec = Window.partitionBy(
        #    col("sku_code_final"),
        #    col("client_code_final"),
        #    col("id_producing_plant")
        #)
        #duplicate_rows = debug_df.withColumn(
        #    "dup_count", spark_count("*").over(window_spec)
        #).filter(col("dup_count") > 1)
#
        ## Apply final equivalence mapping
        #transformed_df = apply_client_sku_equivalence(
        #    spark,
        #    df=step4_df,
        #    client_matrix_table=client_equivalence_matrix,
        #    sku_matrix_table=sku_equivalence_matrix,
        #    client_col="client_code_custom",
        #    sku_col="sku_code_custom",
        #    enable_sku_equivalence=True
        #).select("join.*", "rr.lead_time").dropDuplicates()
#
        #print("transformed_df count:", transformed_df.count())
        #transformed_df.show(5, truncate=False)

        mapped_df = (part_df.alias("p").join(
        inv_price_df.alias("t"),
        F.col("p.name") == F.col("t.sku_code_custom"),
        how="inner").select("t.*",F.col("p.sitevalue_name").alias("site_value_name")))


        # Step 5: Join with customer table
        transformed_df1 = mapped_df.alias("transform").join(
            customer_df.alias("cust"),
            col("transform.client_code_custom") == col("cust.site_value"),
            how="inner"
        ).select("transform.*", "cust.site_name")

         # Step 6: Add identifiers
        enriched_df = (
         transformed_df1
            .withColumn("site", F.concat_ws("_", F.col("site_name"), F.col("client_code_custom")))
            .filter(F.col("site") == F.col("site_value_name")) 
            .withColumn("new_type", F.lit("PO").cast("string"))
            .withColumn("line", F.lit(None).cast("string"))
            .withColumn("status", F.lit("Planned").cast("string"))
            .withColumn("partname", F.col("sku_code_custom"))
            .withColumn("requestdate", F.date_format(F.col("report_date"), "yyyyMMdd"))
            .withColumn("id", F.concat_ws("_", F.col("sku_code_custom"), F.col("client_code_custom"), F.col("requestdate")))
            .withColumn("totalquantity", F.col("quantity"))
            .withColumn("duedate", F.date_format(
                (F.date_trunc("month", F.col("report_date")) + F.expr("INTERVAL 19 DAYS")),
                "yyyyMMdd"
            ))
            .withColumn("dockdate", F.lit(None).cast("string"))
            .withColumn("unitprice", F.round(F.coalesce(F.col("price"), F.lit(0.0)), 9))
            .withColumn("OrderSupplierId", F.col("id_producing_plant"))
            .withColumn("execution_id", F.lit(task_execution_id))
            .withColumn("workflow_execution_id", F.lit(workflow_execution_id))
            )

        # Step 8: Integration ID and record key hash
        integration_id_expr = F.concat_ws(
            "~", 
            F.col("id"), F.col("site"), F.col("new_type"), F.col("line"),
            F.col("status"), F.col("partname"), F.col("requestdate"),
            F.col("totalquantity"), F.col("duedate"), F.col("dockdate"),
            F.col("unitprice"), F.col("OrderSupplierId")
        )

        final_columns = [
            "id", "site", "new_type", "line", "status", "partname",
            "requestdate", "totalquantity", "duedate", "dockdate", "unitprice", "OrderSupplierId",
             "integration_id", "execution_id", "workflow_execution_id", "create_timestamp",
            "last_updated_timestamp", "record_key_hash"
        ]

        result_df = (
            enriched_df
            .withColumn("integration_id", integration_id_expr)
            .withColumn("create_timestamp", F.current_timestamp())
            .withColumn("last_updated_timestamp", F.current_timestamp())
            .withColumn("record_key_hash", F.sha2(integration_id_expr, 256))
            .select(final_columns)
            .distinct()
        )
     
        

        df = validator.check_duplicates(
              df=result_df,
              key_columns=["id", "site","totalquantity"],
              task_execution_id=task_execution_id,
              workflow_execution_id=workflow_execution_id,
              table_name="gold_scheduledreceiptrequisition"
          )
        
        #df_final = result_df.union(result_df.limit(5).withColumn("header_site", lit("9999")))
        df = result_df#.withColumn("site", lit(9999))

        validated_df = validator.check_reference(
            df=df,                              # Your DataFrame to validate
            df_cols=["partname", "site"],     # Columns in the main DataFrame
            ref_table_name= "beliv_prd.synexis.gold_part_master", # Reference table in your catalog
            table_cols=["name", "sitevalue_name"],   # Matching columns in the reference table
            task_execution_id=task_execution_id,   # Current task execution ID
            workflow_execution_id=workflow_execution_id,   # Current workflow execution ID
            table_name="gold_scheduledreceiptrequisition",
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
                        target.requestdate = source.requestdate,
                        target.totalquantity = source.totalquantity,
                        target.duedate = source.duedate,
                        target.dockdate = source.dockdate,
                        target.unitprice = source.unitprice,
                        target.ordersupplierId = source.ordersupplierId,
                        --target.fixedleadtime = source.fixedleadtime,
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
    transformer_kwargs={"customer_table": customer_table,"pricing_table": pricing_table, "inventory_table": inventory_table, "part_table": part_table},
    writer_kwargs={"target_table": target_table, "mode": "overwrite"},
    is_first_task=is_first_task,
    is_last_task=is_last_task
)


# COMMAND ----------

pipeline.run()

# COMMAND ----------

#from pyspark.sql.functions import col, sum, when
#
## Load the table
#df = spark.table("beliv_dev.synexis.gold_scheduledreceiptrequisitionnn")
#
## Generate NULL count for each column
#null_counts = df.select([sum(when(col(c).isNull(), 1).otherwise(0)).alias(c) for c in df.columns])
#
##null_counts.show(truncate=False)
#display(null_counts)
#print(df.count())
