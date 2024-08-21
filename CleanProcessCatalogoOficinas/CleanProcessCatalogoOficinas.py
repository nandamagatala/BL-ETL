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
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobClient, BlobServiceClient
from datetime import datetime
import pandas as pd
import logging
import fsspec
import sys
import os
import io

from librarytools import GlobalLog

# COMMAND ----------

class CleanProcess():
    def __init__(self,  path_data, dl_connection, in_container, out_container, actual_date, globallog):
        self.path_data = path_data
        self.dl_connection = dl_connection
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog

    def processData(self,dataframe):
        try:
            df = dataframe
            columns = {
                "MANDT":"mandante", # Always 600
                "REGIO":"commercial_region_code",
                "VKBUR":"sales_office",
                "PERNR":"personnel_number", # Always 00000000
            }
            df = df.rename(columns=columns)
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al procesar TIPO CAMBIO SAP', optExcInfo=sys.exc_info())

    def saveCatalog(self, dataframe,path_data):

        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)         
            dataframe.to_parquet("memory://temp.parquet", engine='pyarrow', index=False)

            with fsspec.open("memory://temp.parquet", 'rb') as file:
                    df_parquet = file.read()
                    #blob_client.upload_blob(df_parquet, overwrite=True)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_OFICINAS.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar TIPO CAMBIO SAP', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    # ENVIRONMENT
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
    # STORAGE CLOUD
    DLBELIVDATA_CONNECTION = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    # LOG
    LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
    LOG_FILE      = os.environ.get('LOG_FILE')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')

    path_data = os.environ.get('BLOB_BASE_CATALOGO_OFICINAS_BELIV')

    actual_date = datetime.today().strftime('%Y/%m/%d')
    log = GlobalLog('CATALOGO_OFICINAS.parquet',
                    'Catálogo de oficina de ventas',
                    DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER,
                    LOG_FILE,
                    PROCESADOS_CONTAINER_NAME,
                    CRUDOS_CONTAINER_NAME)

    clean_process = CleanProcess(path_data,DLBELIVDATA_CONNECTION,CRUDOS_CONTAINER_NAME,PROCESADOS_CONTAINER_NAME,actual_date, log)

    log.info('Inicio de Procesamiento Catálogo de oficina de ventas', ignore=False)

    df_ysdtbmto0000437 = spark.sql("""SELECT MANDT,REGIO,VKBUR,PERNR FROM bw_migracion_prd.bronze.tbl_sd_ysdtbmto0000437""")    
    df_ysdtbmto0000437 = df_ysdtbmto0000437.toPandas()   

    df = clean_process.processData(df_ysdtbmto0000437)
    print(df)

    # Almacenamiento de información final
    clean_process.saveCatalog(df,path_data)
    log.info('Fin de Procesamiento Catálogo de oficina de ventas', ignore=False)

# COMMAND ----------

transformData()
