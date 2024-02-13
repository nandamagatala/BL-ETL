# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install fastparquet
%pip install openpyxl
%pip install pyarrow
%pip install pandas
%pip install fsspec

# COMMAND ----------

from azure.storage.blob import BlobClient, BlobServiceClient
import fsspec
import pandas as pd
import io
import os
import sys
import time
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # PATH DE LECTURA Y ALMACENAMIENTO
    path_apex = os.environ.get("BLOB_BASE_CATALOGO_TIPO_MATERIALES_APEX")
    path_data = os.environ.get("BLOB_BASE_CATALOGO_OFICINAS_BELIV")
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

GLOBALLOG = GlobalLog(filename="bf_ysdtbmto0000437",
                      fuente='Catálogo de oficina de ventas',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento de catálogo de oficina de ventas', ignore=False)

# COMMAND ----------

class CleanProcess():
    def extractFile(self, container,path_file):
        try:
            blob_client = BlobClient.from_connection_string(conn_str=settings.dl_connection_apex, container_name=container,  blob_name=path_file)
            print(path_file,container)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            return bytes_data
        except Exception as e:
            GLOBALLOG.error(f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())

    def processData(self,bytes_data,path_data):
        try:
            df_raw = pd.read_parquet(bytes_data)
            columns = {
                "MANDT":"mandante", # Always 600
                "REGIO":"commercial_region_code",
                "VKBUR":"sales_office",
                "PERNR":"personnel_number", # Always 00000000
            }
            df = df_raw.rename(columns=columns)
            actual_date = datetime.today().strftime('%Y/%m/%d')

            df['ingest_date'] = pd.to_datetime(actual_date)
            df['year'] = pd.to_datetime(actual_date).year
            blob_service_client = BlobServiceClient.from_connection_string(settings.DLBELIVDATA_CONNECTION)

            # Process to save data in zona-procesados
            df.to_parquet("memory://temp.parquet",index=False)
            with fsspec.open("memory://temp.parquet","rb") as f:
                df_parquet = f.read()

            blob_client = blob_service_client.get_blob_client(container=settings.PROCESADOS_CONTAINER_NAME,
                                                              blob=(path_data + actual_date + '/CATALOGO_OFICINAS.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            GLOBALLOG.error(f'Error al procesar catálogo de Oficinas', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    clean_process = CleanProcess()
    bytes_data=clean_process.extractFile(settings.CRUDOS_CONTAINER_NAME,settings.path_apex + 'bf_ysdtbmto0000437.parquet')
    clean_process.processData(bytes_data,settings.path_data)

# COMMAND ----------

transformData()

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento de catálogo de oficina de ventas', ignore=False)
