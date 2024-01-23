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
    def __init__(self, dl_connection: str, apex_connection : str, in_container: str, out_container: str, actual_date: str, globallog: GlobalLog):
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
        except Exception as e:
            self.globallog.error(
                f'Error al configurar spark', optExcInfo=sys.exc_info())
            
    def extractFile(self, path_file, dl_connection):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=dl_connection, container_name=self.in_container,  blob_name=path_file)
            #print(path_file,dl_connection,self.in_container)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            return bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())
    
    def dfAddRequiredColumns(self, df: DataFrame, year_column: Optional[str] = None) -> DataFrame:
        try:
            if year_column:
                df = df.select(
                    *[c for c in df.columns],
                    to_date(lit(self.actual_date), 'yyyy/MM/dd').alias('ingest_date'),
                    lit(year(df[year_column])).cast(LongType()).alias('year')
                )
            else:
                df = df.select(
                    *[c for c in df.columns],
                    to_date(lit(self.actual_date), 'yyyy/MM/dd').alias('ingest_date'),
                )
                df = df.select(
                    *[c for c in df.columns],
                    lit(year(df.ingest_date)).cast(LongType()).alias('year')
                )
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al agregar los campos requeridos', optExcInfo=sys.exc_info()) 
    
    
            


# COMMAND ----------

def transformData():
    path_origin_apex = os.environ.get('BLOB_BASE_APEX')
    path_t179t_beliv = os.environ.get('BLOB_BASE_T179T_BELIV')
    table_t179t = os.environ.get('TABLE_SAP_T179T')
    table_896 = os.environ.get('TABLE_SAP_T179T')
    table_900 = os.environ.get('TABLE_SAP_T179T')
    
    dl_connection_apex = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVAPEX-CONNECTION')

    dl_connection_data = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-CONNECTION')

    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    path_file_896 = in_container + '/' + path_origin_apex + 'bf_ymmtbact0000896.parquet'
    path_file_900 = in_container + '/' + path_origin_apex + 'bf_ymmtbact0000900.parquet'    
    path_file_t179t_beliv = in_container + '/' + path_t179t_beliv + str(date.today().year) + '/' + date.today().strftime("%m") + '/' +  date.today().strftime("%d") + '/T179T.parquet'
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('SAP migration tables', 'SAP Migration Tables', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, dl_connection_apex, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Mighty Pop Dispatch Sales', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark()

    file_t179t = clean_process.extractFile(path_file_t179t_beliv, dl_connection_data)
    file_896 = clean_process.extractFile(path_file_896, dl_connection_apex)
    file_900 = clean_process.extractFile(path_file_900, dl_connection_apex)
    
    df_t179t = pd.read_parquet(file_t179t)
    df_896 = pd.read_parquet(file_896)
    df_900 = pd.read_parquet(file_900)

    print(df_900)


    log.info('Fin de Procesamiento MP Dispatch Sales', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------


