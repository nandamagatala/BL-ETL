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
            df_raw = dataframe
            df_all = df_raw[["MANDT","REGIO","SPRAS","REGION_NAME"]]
            df = df_all[df_all['SPRAS'] == 'S']

            columns = {
                "MANDT":"mandante",
                "REGIO":"commercial_region_code",
                "SPRAS":"language_code",                
                "REGION_NAME":"commercial_region_name",
            }
            df = df.rename(columns=columns)

            return df
        
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo de Regiones Comerciales', optExcInfo=sys.exc_info())
            
    def saveCatalog(self, dataframe,path_data):

        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)         
            dataframe.to_parquet("memory://temp.parquet", engine='pyarrow', index=False)

            with fsspec.open("memory://temp.parquet", 'rb') as file:
                    df_parquet = file.read()
                    #blob_client.upload_blob(df_parquet, overwrite=True)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_REGIONES_COMERCIALES.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo de Regiones Comerciales', optExcInfo=sys.exc_info())
            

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

    path_data = os.environ.get("BLOB_BASE_CATALOGO_REGIONES_BELIV")

    actual_date = datetime.today().strftime('%Y/%m/%d')
    log = GlobalLog('CATALOGO_REGIONES_COMERCIALES.parquet',
                    'Catálogo de Regiones Comerciales',
                    DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER,
                    LOG_FILE,
                    PROCESADOS_CONTAINER_NAME,
                    CRUDOS_CONTAINER_NAME)

    clean_process = CleanProcess(path_data,DLBELIVDATA_CONNECTION,CRUDOS_CONTAINER_NAME,PROCESADOS_CONTAINER_NAME,actual_date, log)

    log.info('Inicio de Procesamiento Catálogo de Regiones Comerciales', ignore=False)

    df_regiones = spark.sql("""SELECT * FROM bw_migracion_prd.bronze.tbl_sd_ysdtbmto0000436""")    
    df_regiones = df_regiones.toPandas()   
    
    df = clean_process.processData(df_regiones)
    print(df)

    # Almacenamiento de información final
    clean_process.saveCatalog(df,path_data)
    log.info('Fin de Procesamiento Catálogo de Regiones Comerciales', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


