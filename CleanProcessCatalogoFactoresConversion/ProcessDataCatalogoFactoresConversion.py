# Databricks notebook source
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
    def __init__(self, path_data, path_t006a, connection_string_apex, connection_string_data, in_container, out_container, actual_date, globallog):
        self.path_data = path_data
        self.path_t006a = path_t006a
        self.dl_connection_apex = connection_string_apex
        self.dl_connection_data = connection_string_data
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog

    def extractFile(self, table_name):
        try:
            df_spark = spark.read.table(table_name)
            df = df_spark.select("MATNR", "MEINH", "UMREZ", "UMREN").toPandas()
            self.marmDFrame = df
            
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())
    
    def extractFileBeliv(self, path_file):
        try:
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection_data, container_name=self.in_container,  blob_name=path_file)
            print(path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            return bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener la tabla del container zona-crudos Beliv', optExcInfo=sys.exc_info())
    
    def processData(self, file_t006a):
        try:
            df_raw = self.marmDFrame
            df = df_raw[["MATNR", "MEINH", "UMREZ", "UMREN"]]
            
            df_t006a = pd.read_parquet(file_t006a)
            df_t006a = df_t006a[df_t006a["SPRAS"]=="S"]
            df_t006a = df_t006a[["MSEHI", "MSEHL"]]
            
            
            df['conversion_factor'] = df["UMREN"]/df["UMREZ"]
            
            df = df.merge(df_t006a, how='left', left_on=['MEINH'], right_on=['MSEHI'])
            
            df = df[["MATNR", "MEINH", "MSEHL", "UMREZ", "UMREN", "conversion_factor"]]
            
            columns = {
                "MATNR":"sku_code",
                "MEINH":"measure_name",
                "MSEHL":"measure_description",
                "UMREZ": "conversion_numerator",
                "UMREN": "conversion_denominator",
                "conversion_factor":"conversion_factor",
            }
            
            df = df.rename(columns=columns)
            
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_FACTORES_CONVERSION.parquet'))

            df.to_parquet('memory://temp.parquet',index=False)
            with fsspec.open('memory://temp.parquet', 'rb') as file:
                df_parquet = file.read()
                blob_client.upload_blob(df_parquet, overwrite=True)
                
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo de factores de conversión', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    env_mode = dbutils.widgets.get('ENV_MODE') if dbutils.widgets.get('ENV_MODE') else "kvBelivDataProd"
    table_name = os.environ.get('TABLE_NAME_MARM')
    path_data = os.environ.get('BLOB_BASE_CATALOGO_FACTORES_CONVERSION_BELIV')
    path_t006a = os.environ.get('BLOB_BASE_CATALOGO_UNIDADES_MEDIDA')
    dl_connection_apex = os.environ.get('STORAGE_DLBELIVAPEX_CONNECTION')
    dl_connection_data = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    
    path_t006a = path_t006a + str(date.today().year) + "/" + date.today().strftime("%m") + "/01/" + 'T006A.parquet'

    log = GlobalLog(table_name, 'Catálogo de factores de conversión', dl_connection_data, log_container, log_file, 'zona-procesados', table_name)

    clean_process = CleanProcess(path_data, path_t006a, dl_connection_apex, dl_connection_data, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento catálogo de factores de conversión', ignore=False)
    clean_process.extractFile(table_name)
    file_t006a = clean_process.extractFileBeliv(path_t006a)
    clean_process.processData(file_t006a)
    log.info('Fin de Procesamiento catálogo de factores de conversión', ignore=False)

# COMMAND ----------

transformData()
