# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import pandas as pd
import fsspec
import io
import os
import sys
import time
import logging
from librarytools import GlobalLog

from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient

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
            df = spark.sql(f"SELECT WERKS, LGORT, LGOBE, SPART, PARLG, VKORG, VTWEG, VSTEL, LIFNR, KUNNR FROM {table_name}")
            self.df = df

        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos Beliv', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            df = self.df.toPandas()

            columns = {
                "WERKS":"location_code",
                "LGORT":"warehouse_code",
                "LGOBE":"warehouse_description",
                "SPART":"division",
                "PARLG":"partner_warehouse_of_handling_unit",
                "VKORG":"sales_organization_code",
                "VTWEG":"distribution_channel_code",
                "VSTEL":"shipping_point_receiving_point",
                "LIFNR":"vendor_code",
                "KUNNR":"client_code",
            }
            
            df = df.rename(columns=columns)

            return df
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Catálogo de almacenes', optExcInfo=sys.exc_info())
    
    def saveCatalog(self, dataframe,path_data):

        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)         
            dataframe.to_parquet("memory://temp.parquet", engine='pyarrow', index=False)

            with fsspec.open("memory://temp.parquet", 'rb') as file:
                    df_parquet = file.read()
                    #blob_client.upload_blob(df_parquet, overwrite=True)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_ALMACENES.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Catálogo de almacenes', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    env_mode = dbutils.widgets.get('ENV_MODE') if dbutils.widgets.get('ENV_MODE') else "kvBelivDataProd"
    table_t001l = os.environ.get('T001L_TABLE_NAME')
    path_data = os.environ.get('BLOB_BASE_CATALOGO_ALMACENES_DESTINY')
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog(table_t001l, 'Catálogo de almacenes',dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(path_data, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Catálogo de almacenes', ignore=False)
    clean_process.extractFile(table_t001l)
    df = clean_process.processData()
    clean_process.saveCatalog(df,path_data)
    log.info('Fin de Procesamiento Catálogo de almacenes', ignore=False)



# COMMAND ----------

transformData()

# COMMAND ----------


