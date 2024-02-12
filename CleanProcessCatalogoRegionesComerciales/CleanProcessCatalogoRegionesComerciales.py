# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install openpyxl
%pip install pandas
%pip install fsspec
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobClient, BlobServiceClient
from datetime import date,datetime
import pandas as pd
import logging
import fsspec
import time
import sys
import io
import os
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog

# COMMAND ----------

class Settings():
    # PATH DE LECTURA Y ALMACENAMIENTO
    path_apex = os.environ.get("BLOB_BASE_CATALOGO_TIPO_MATERIALES_APEX")
    path_data = os.environ.get("BLOB_BASE_CATALOGO_REGIONES_BELIV")
    # STORAGE CLOUD
    dl_connection_apex = os.environ.get('DLBELIVAPEX_CONNECTION')
    DLBELIVDATA_CONNECTION = os.environ.get('DLBELIVDATA_CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     =os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME =os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    
settings = Settings()

GLOBALLOG = GlobalLog(filename="bf_ysdtbmto0000436",
                      fuente='Catálogo de Regiones Comerciales',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento de catálogo de Regiones Comerciales', ignore=False)
actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)

# COMMAND ----------

class CleanProcess():
    def extractFile(self, container,path_file):
        try:
            blob_client = BlobClient.from_connection_string(conn_str=settings.dl_connection_apex, container_name=container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            return bytes_data
        except Exception as e:
            GLOBALLOG.error(f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())

    def processData(self,bytes_data,path_data):
        try:
            df_raw = pd.read_parquet(bytes_data)
            df_all = df_raw[["MANDT","REGIO","SPRAS","REGION_NAME"]]
            df = df_all[df_all['SPRAS'] == 'S']

            columns = {
                "MANDT":"mandante",
                "REGIO":"commercial_region_code",
                "SPRAS":"language_code",                
                "REGION_NAME":"commercial_region_name",
            }
            df = df.rename(columns=columns)

            actual_date = datetime.today().strftime('%Y/%m/%d')
            df['ingest_date'] = pd.to_datetime(actual_date)
            df['year'] = pd.to_datetime(actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(settings.DLBELIVDATA_CONNECTION)

            # Process to save data in zona-procesados
            df.to_parquet("memory://temp.parquet",index=False)
            with fsspec.open("memory://temp.parquet","rb") as f:
                df_parquet = f.read()

            blob_client = blob_service_client.get_blob_client(container=settings.PROCESADOS_CONTAINER_NAME,
                                                              blob=(path_data + actual_date + '/CATALOGO_REGIONES_COMERCIALES.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            GLOBALLOG.error(f'Error al procesar catálogo de Regiones Comerciales', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    clean_process = CleanProcess()
    bytes_data=clean_process.extractFile(settings.CRUDOS_CONTAINER_NAME,settings.path_apex + 'bf_ysdtbmto0000436.parquet')
    clean_process.processData(bytes_data,settings.path_data)

# COMMAND ----------

transformData()

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento de catálogo de Regiones Comerciales', ignore=False)
