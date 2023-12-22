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

import os
import sys

from typing import Dict, Any, Optional, List
from datetime import datetime, date
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, when
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, DateType, LongType, ByteType
from librarytools import GlobalLog
import pandas as pd


# COMMAND ----------

import pandas as pd
import io
import os
import sys
import time
import logging
import difflib

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog

# COMMAND ----------

class CleanProcess():
    def __init__(self, path, connection_string, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog
    
    def extractFileSharepoint(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            print('-- path_file', path_file)
            print(self.dl_connection) 
            print(self.in_container)  
            
            blob_client = BlobClient.from_connection_string(
                    conn_str=self.dl_connection, 
                    container_name=self.in_container,  
                    blob_name=path_file
                )
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            print('error al obtene el documento')
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info()
            )
    
    def getFile(self):
        return pd.read_excel(self.file)
    
    def add_date(self, df):
        df['ingest_date'] = date.today()
        df['year']= date.today().year
        df['last_updated'] = 1

    def send_to_process_layer(self, df):
        df_parquet = df.to_parquet(index=False)
        final_path = self.path + self.actual_date + '/Nielsen.parquet'
        blob_service_client = BlobServiceClient.from_connection_string(
                self.dl_connection)
        blob_client = blob_service_client.get_blob_client(
        container=self.out_container, blob=(final_path))
        print('stored in', final_path, self.out_container, )
        blob_client.upload_blob(df_parquet, overwrite=True)



    

# COMMAND ----------

def transformData():    
    path = 'creado_interno/nielsen_dictionary_country_map/'
    dl_connection = dbutils.secrets.get(scope='kvBelivDataDev', key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file = in_container + '/' + path + actual_date + '/Nielsen.xlsx'
    log = GlobalLog('Nielsen.xlsx', 'NieslenDictionaryCountryMap', dl_connection, log_container, log_file, 'zona-procesados', 'Sharepoint')

    clean_process = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Sharepoint', ignore=False)
    

    clean_process.extractFileSharepoint(path_file)
    df = clean_process.getFile()
    clean_process.add_date(df)
    clean_process.send_to_process_layer(df)


    log.info('Fin de Procesamiento Sharepoint', ignore=False)



# COMMAND ----------

transformData()

# COMMAND ----------


