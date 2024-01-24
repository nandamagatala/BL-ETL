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
import re

from datetime import date
from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File
from librarytools import GlobalLog
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, regexp_replace, col
from pyspark.sql.types import StructType, StructField, StringType, FloatType, DateType, LongType
from typing import Dict, Any, Optional

# COMMAND ----------

class CleanProcess():
    def __init__(self, dl_connection: str, in_container: str, out_container: str, actual_date: str, globallog: GlobalLog):
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in dl_connection.split(';')) }
        self.storage_account_name = dl_connection_dict['AccountName']
        self.storage_account_access_key = dl_connection_dict['AccountKey']
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog

    def configureSpark(self):
        try:
            spark.conf.set(
                f'fs.azure.account.key.{self.storage_account_name}.dfs.core.windows.net',
                self.storage_account_access_key
            )
            # spark.conf.set(f"fs.azure.account.key.{os.environ.get('DLBELIVDATA_CONNECTION')}.dfs.core.windows.net",os.environ.get('DLBELIVDATA_KEY_CONNECTION'))
        except Exception as e:
            self.globallog.error(
                f'Error al configurar spark', optExcInfo=sys.exc_info())
            
    def extractFile(self, path_file):
        try:
            #path_file = path_file.replace((self.in_container + '/'), '')
            #blob_client = BlobClient.from_connection_string(conn_str=dl_connection, container_name=self.in_container,  blob_name=path_file)
            #print(path_file,dl_connection,self.in_container)
            #blob_data = blob_client.download_blob()
            #bytes_data = io.BytesIO()
            #blob_data.download_to_stream(bytes_data)
            #datalakecentralprd
            #connection_process_url = f"abfss://{os.environ.get('CRUDOS_CONTAINER_NAME')}@{os.environ.get('DLBELIVDATA_NAME')}.dfs.core.windows.net/"
            connection_process_url = f"abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/"
            print(connection_process_url+path_file)
            dataF = spark.read.format('parquet').option("inferSchema","false").load(connection_process_url+path_file)
            return dataF
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())


# COMMAND ----------

class SaveProcess():
    def __init__(self, dl_connection: str, in_container: str, actual_date: str, globallog: GlobalLog):
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in dl_connection.split(';')) }
        self.storage_account_name = dl_connection_dict['AccountName']
        self.storage_account_access_key = dl_connection_dict['AccountKey']
        self.in_container = in_container
        self.actual_date = actual_date
        self.globallog = globallog

    def configureSpark(self):
        try:
            spark.conf.set(
                f'fs.azure.account.key.{self.storage_account_name}.dfs.core.windows.net',
                self.storage_account_access_key
            )
        except Exception as e:
            self.globallog.error(
                f'Error al configurar spark', optExcInfo=sys.exc_info())
            
    def overwriteTable(self, dataframe: DataFrame, table_name: str):
        try:
            df = dataframe
            df.write.format("delta").mode("overwrite").saveAsTable(table_name)
        except Exception as e:
            self.globallog.error(
                f'Error al hacer el overwrite en la tabla {table_name}', optExcInfo=sys.exc_info()) 

# COMMAND ----------

# Define your custom schema
t179t_schema = StructType([
    StructField("MANDT", StringType(), True),
    StructField("SPRAS", StringType(), True),
    StructField("PRODH", StringType(), True),
    StructField("VTEXT", StringType(), True)
   
])

# COMMAND ----------

def transformData():
    path_origin_apex = os.environ.get('BLOB_BASE_APEX')
    path_t179t_beliv = os.environ.get('BLOB_BASE_T179T_BELIV')
    table_t179t = os.environ.get('TABLE_SAP_T179T')
    table_896 = os.environ.get('TABLE_SAP_896')
    table_900 = os.environ.get('TABLE_SAP_900')
    
    dl_connection_apex = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVAPEX-CONNECTION')    
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    path_file_896 = path_origin_apex + 'bf_ymmtbact0000896.parquet'
    path_file_900 = path_origin_apex + 'bf_ymmtbact0000900.parquet'    
    path_file_t179t_beliv = path_t179t_beliv + str(date.today().year) + '/' + date.today().strftime("%m") + '/' +  date.today().strftime("%d") + '/T179T.parquet'
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('SAP migration tables', 'SAP Migration Tables', dl_connection, log_container, log_file, out_container, in_container)

    log.info('Inicio de Procesamiento SAP Migration Tables', ignore=False)
    
    #Se configura spark para SAP Believe

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)
    clean_process.configureSpark()

    df_t179t = clean_process.extractFile(path_file_t179t_beliv)
    print(df_t179t.count())

    #Se configura spark para SAP APEX

    clean_process = CleanProcess(dl_connection_apex, in_container, out_container, actual_date, log)
    clean_process.configureSpark()


    df_896 = clean_process.extractFile(path_file_896)
    print(df_896.count())
    df_900 = clean_process.extractFile(path_file_900)
    print(df_900.count())

    
    

    save_process = SaveProcess(dl_connection, in_container, actual_date, log)

    #Se configura spark
    save_process.configureSpark()

    save_process.overwriteTable(df_t179t,table_t179t)
    save_process.overwriteTable(df_896,table_896)
    save_process.overwriteTable(df_900,table_900)


    log.info('Fin de Procesamiento SAP Migration Tables', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


