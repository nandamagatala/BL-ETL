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
from pyspark.sql.functions import col,when,row_number
from pyspark.sql import Window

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
            df_all = df_raw[["SPRAS","LAND1","LANDX","NATIO","LANDX50","NATIO50"]]
            df_all['prioridad'] = [2 if i == 'S' else (1 if i == 'E' else 0) for i in df_all['SPRAS']]
            df_all = df_all.sort_values(by=['prioridad'], ascending=False)
            df_all = df_all.drop_duplicates(subset=['LAND1'])
            del df_all['prioridad']
            df = df_all.reset_index(drop=True)   
            
            
            columns = {
                "SPRAS":"language_code",
                "LAND1":"country_code",
                "LANDX":"country_name",
                "NATIO":"nationality_name",
                "LANDX50":"country_long_name",
                "NATIO50":"nationality_long_name",
            }
            
            df = df.rename(columns=columns)

            return df
            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo de países', optExcInfo=sys.exc_info())
            
    def saveCatalog(self, dataframe,path_data):

        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)         
            dataframe.to_parquet("memory://temp.parquet", engine='pyarrow', index=False)

            with fsspec.open("memory://temp.parquet", 'rb') as file:
                    df_parquet = file.read()
                    #blob_client.upload_blob(df_parquet, overwrite=True)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_PAISES.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo de países', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    env_mode = dbutils.widgets.get('ENV_MODE') if dbutils.widgets.get('ENV_MODE') else "kvBelivDataProd"
    path_data = os.environ.get('BLOB_BASE_CATALOGO_PAISES_BELIV')
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    t005t_table = os.environ.get('T005T_TABLE_NAME')
    actual_date = datetime.today().strftime('%Y/%m/%d')
    log = GlobalLog('CATALOGO_PAISES.parquet', 'Catálogo de países', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(path_data,dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Catálogo de países', ignore=False)

    df_paises = spark.sql(f"SELECT * FROM {t005t_table}")
    df_paises = df_paises.toPandas()   
    
    df = clean_process.processData(df_paises)
    print(df)

    # Almacenamiento de información final
    clean_process.saveCatalog(df,path_data)
    log.info('Fin de Procesamiento Catálogo de países', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


