# Databricks notebook source
token = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-TOKEN")
repo = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-REPO")
branch = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-BRANCH")

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import pandas as pd
import fsspec
import io
import os
import sys
import time
import logging

from datetime import date
from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog
from pyspark.sql.functions import col, when, row_number
from pyspark.sql import Window

# COMMAND ----------

class CleanProcess():
    def __init__(self, path_data, dl_connection, in_container, out_container, actual_date, globallog):
        self.path_data = path_data
        self.dl_connection = dl_connection
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog

    def groupData(self, dataframe):
        try:
            dataframe = dataframe \
                .groupby("sales_organization_code", "combo_code") \
                .sum("quantity_commercial") \
                .alias("combo_total")
            return dataframe
        except Exception as e:
            self.globallog.error(
                f"Error al agrupar el dataframe de ZPACK", optExcInfo=sys.exc_info()) 

    def processData(self, dataframe):
        try:
            df_raw = dataframe
            df = df_raw[["VKORG", "MATPRINC", "MATEQUIV", "QTYPRINC", "QTYEQUIV", "SPLITAPO", "REGALIA"]]

            columns = {
                "VKORG": "sales_organization_code",
                "MATPRINC": "combo_code",
                "MATEQUIV": "sku_code",
                "QTYPRINC": "combo_quantity",
                "QTYEQUIV": "units_case",
                "SPLITAPO": "split_apo",
                "REGALIA": "royalty",
            }

            df = df.rename(columns=columns)

            df_spark = spark.createDataFrame(df)

            # Columna creada para realizar la agrupación siguiente, así solo se sumara lo que no es regalía
            conditions = when(col("royalty") == "R", 0).otherwise(col("combo_quantity"))

            df_spark = df_spark.withColumn("quantity_commercial", conditions)

            # Agrupación del combo
            df_group = self.groupData(df_spark)

            # Se agrega el total del combo
            df_group = df_group \
                .withColumnRenamed("sales_organization_code","organization_sales_code_") \
                .withColumnRenamed("combo_code","combo_code_") \
                .withColumnRenamed("sum(quantity_commercial)","combo_total")

            df_spark = df_spark.join(df_group, (df_spark.sales_organization_code == df_group.organization_sales_code_) & (df_spark.combo_code == df_group.combo_code_), "left")

            conditions = when(col("royalty") == "R", 0).otherwise(col("combo_quantity") / col("combo_total"))
            df_spark = df_spark.withColumn("commercial_factor", conditions)

            conditions = when((col("units_case") <= 0) | (col("royalty") == "R"), 0).otherwise(col("combo_quantity") / col("units_case"))
            df_spark = df_spark.withColumn("invoiced_factor", conditions)

            conditions = when(col("units_case") > 0, col("combo_quantity") / col("units_case")).otherwise(0)
            df_spark = df_spark.withColumn("logistic_factor", conditions)

            df = df_spark.toPandas()

            df = df[["sales_organization_code", "combo_code", "sku_code", "combo_quantity", "units_case", "split_apo", "royalty", "commercial_factor", "invoiced_factor", "logistic_factor"]]

            return df

        except Exception as e:
            self.globallog.error(
                f"Error al procesar catálogo ZPACK", optExcInfo=sys.exc_info())

    def saveCatalog(self, dataframe,path_data):

        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)         
            dataframe.to_parquet("memory://temp.parquet", engine="pyarrow", index=False)

            with fsspec.open("memory://temp.parquet", "rb") as file:
                df_parquet = file.read()
                # blob_client.upload_blob(df_parquet, overwrite=True)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + "/CATALOGO_ZPACK.parquet"))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f"Error al procesar catálogo ZPACK", optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():

    try:
        ENV_MODE = dbutils.widgets.get("ENV_MODE")
    except:
        ENV_MODE = "kvBelivDataProd"

    dl_connection = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-CONNECTION")
    path_data = os.environ.get("BLOB_BASE_CATALOGO_ZPACK_BELIV")
    zpack_table_name = os.environ.get("ZPACK_TABLE_NAME")
    in_container = os.environ.get("CRUDOS_CONTAINER_NAME")
    out_container = os.environ.get("PROCESADOS_CONTAINER_NAME")
    log_container = os.environ.get("LOG_CONTAINER")
    log_file = os.environ.get("LOG_FILE")

    actual_date = datetime.today().strftime("%Y/%m/%d")
    log = GlobalLog("CATALOGO_ZPACK.parquet", "Catálogo ZPACK", dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(path_data, dl_connection, in_container, out_container, actual_date, log)

    log.info("Inicio de Procesamiento catálogo ZPACK", ignore=False)

    df_zpack = spark.sql(f"SELECT * FROM {zpack_table_name}")
    df_zpack = df_zpack.toPandas()

    df = clean_process.processData(df_zpack)

    for null_string_value in ["", "nan", "null", "None"]:
        df = df.replace(null_string_value, None)

    # Almacenamiento de información final
    clean_process.saveCatalog(df, path_data)

    log.info("Fin de Procesamiento catálogo ZPACK", ignore=False)

# COMMAND ----------

transformData()
