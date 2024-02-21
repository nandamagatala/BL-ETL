# Databricks notebook source
import os
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas==2.1.0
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
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog

# COMMAND ----------

class CleanProcess():
    def __init__(self, path_data, connection_string_data, out_container, actual_date, globallog):
        self.path_data = path_data
        self.dl_connection_data = connection_string_data
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog

    def extractFile(self, table_name):
        try:
            df_spark = spark.read.table(table_name).select("SPRAS","VKORG","VTEXT")
            self.dataframe = df_spark.toPandas()
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            df_all = self.dataframe
            df_all['prioridad'] = [2 if i == 'S' else (1 if i == 'E' else 0) for i in df_all['SPRAS']]
            df_all = df_all.sort_values(by=['prioridad'], ascending=False)
            df_all = df_all.drop_duplicates(subset=['VKORG'])
            del df_all['prioridad']
            df = df_all.reset_index(drop=True)   
            
            columns = {
                "SPRAS":"language_code",
                "VKORG":"sales_organization_code",
                "VTEXT":"sales_organization_description",
            }
            
            df = df.rename(columns=columns)

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            # Process to save data in zona-procesados
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/ORGANIZACIONES_VENTAS_TEXTO.parquet'))

            df.to_parquet("memory://temp.parquet",index=False)
            with fsspec.open("memory://temp.parquet", 'rb') as file:
                df_parquet = file.read()
                blob_client.upload_blob(df_parquet, overwrite=True)
                
        except Exception as e:
            self.globallog.error(
                f'Error al procesar organizaciones ventas texto', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    tvkot_table = os.environ.get('TABLE_NAME_TVKOT')
    path_data = os.environ.get('BLOB_BASE_ORGANIZACIONES_VENTAS_BELIV')
    dl_connection_data = os.environ.get('DLBELIVDATA_CONNECTION')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)

    log = GlobalLog(tvkot_table, 'organizaciones ventas texto', dl_connection_data, log_container, log_file, 'zona-procesados', 'organizaciones ventas texto')

    clean_process = CleanProcess(path_data, dl_connection_data, out_container, actual_date, log)

    log.info('Inicio de Procesamiento organizaciones ventas texto', ignore=False)
    clean_process.extractFile(tvkot_table)
    clean_process.processData()
    log.info('Fin de Procesamiento organizaciones ventas texto', ignore=False)

# COMMAND ----------

transformData()
