# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import pandas as pd
import io
import os
import sys
import time
import logging
import fsspec

from datetime import date
from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog

# COMMAND ----------

table_t141t = os.environ.get('T141T_TABLE')
sql = f'''SELECT    lock_status_code, 
                    lock_status_description
            FROM (
                SELECT  SPRAS,
                        MMSTA AS lock_status_code,
                        MTSTB AS lock_status_description,
                        ROW_NUMBER() OVER (PARTITION BY MMSTA ORDER BY CASE WHEN SPRAS = 'S' THEN 2 WHEN SPRAS = 'E' THEN 1 ELSE 0 END DESC) AS row_num
                FROM {table_t141t}
            ) sorted_and_numbered
            WHERE row_num = 1;'''
df_spark = spark.sql(sql)
df_lock_status = df_spark.toPandas()

# COMMAND ----------

class CleanProcess():
    def __init__(self, path_data, connection_string_data, in_container, out_container, actual_date, globallog):
        self.path_data = path_data
        self.dl_connection = connection_string_data
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog

    def extractFile(self, table_name):
        try:
            df_spark = spark.read.table(table_name)
            df = df_spark.select("MATNR", "WERKS", "EISBE", "BSTMI", "BSTMA", "BSTFE", "BSTRF", "UMLMC", "TRAME", "VKUMC", "VKTRW", "EISLO", "XCHAR", "MMSTA", "LVORM").toPandas()
            self.dataframe = df
            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo relación Centros - SKUS', optExcInfo=sys.exc_info())

    def processData(self):
        global df_lock_status
        try:
            df_raw = self.dataframe
            df = df_raw[["MATNR", "WERKS", "EISBE", "BSTMI", "BSTMA", "BSTFE", "BSTRF", "UMLMC", "TRAME", "VKUMC", "VKTRW", "EISLO", "XCHAR", "MMSTA", "LVORM"]]

            df['LVORM'] = ["true" if str(item).lower() == "x" else "false" for item in list(df['LVORM'])]
            
            columns = {
                "MATNR":"sku_code", 
                "WERKS":"location_code", 
                "EISBE":"safety_stock", 
                "BSTMI":"minimum_lot_size", 
                "BSTMA":"maximum_lot_size", 
                "BSTFE":"fixed_lot_size",
                "BSTRF":"redonded_purchase_order_quantity", 
                "UMLMC":"stock_in_transfer", 
                "TRAME":"stock_in_transit", 
                "VKUMC":"stock_transfer_sales_value", 
                "VKTRW":"transit_value_sales_price", 
                "EISLO":"minimum_safety_stock", 
                "XCHAR":"batch_management_indicator_internal",
                "MMSTA":"lock_status_code",
                "LVORM":"flag_deletion",
            }
            
            df = df.rename(columns=columns)

            df['lock_status_description'] = df['lock_status_code'].map(df_lock_status.set_index("lock_status_code")["lock_status_description"])

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)         
            df.to_parquet("memory://temp.parquet", engine='pyarrow', index=False)

            with fsspec.open("memory://temp.parquet", 'rb') as file:
                    df_parquet = file.read()
                    #blob_client.upload_blob(df_parquet, overwrite=True)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_RELACION_CENTROS_SKUS.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
                
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo relación Centros - SKUS', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    env_mode = dbutils.widgets.get('ENV_MODE') if dbutils.widgets.get('ENV_MODE') else "kvBelivDataProd"
    table_name = os.environ.get('TABLA_MARC_ECC')
    path_data = os.environ.get('BLOB_BASE_CATALOGO_RELACION_CENTRO_SKUS_BELIV')
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = datetime.today().strftime('%Y/%m/%d')
    log = GlobalLog('CATALOGO_RELACION_CENTROS_SKUS.parquet', 'Catálogo relación Centros - SKUS', dl_connection, log_container, log_file, 'zona-procesados', 'Catálogo relación Centros - SKUS')

    clean_process = CleanProcess(path_data, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento catálogo relación Centros - SKUS', ignore=False)
    clean_process.extractFile(table_name)
    clean_process.processData()
    log.info('Fin de Procesamiento catálogo relación Centros - SKUS', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


