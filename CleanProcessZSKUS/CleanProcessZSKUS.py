# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow==10.0.1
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
            
            columns = {
                "MANDT":"mandt",
                "MATNR":"sku_code",
                "CONV_8_ONZAS":"conv_8_oz",
                "CONV_CAJ_CONSO":"conv_conso_box",
                "CONV_HECTO_LITRO":"conv_hecto_l",
                "CONV_A_BOTELLAS":"conv_bottle",
                "PROPIEDAD":"property",
            }
            
            df = df_raw.rename(columns=columns)

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            #Transformación previa del tipo de dato timestamp
            df['ingest_date'] = pd.to_datetime(df['ingest_date']).astype('datetime64[ms]')
            df['year'] = pd.to_datetime(df['year'], format='%Y').dt.year

            return df
                       
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo ZSKUS', optExcInfo=sys.exc_info())
            
    def saveCatalog(self, dataframe,path_data):

        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)         
            dataframe.to_parquet("memory://temp.parquet", engine='pyarrow', index=False, version='2.0')

            with fsspec.open("memory://temp.parquet", 'rb') as file:
                    df_parquet = file.read()
                    #blob_client.upload_blob(df_parquet, overwrite=True)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_ZSKUS.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo ZSKUS', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path_data = os.environ.get('BLOB_BASE_CATALOGO_ZSKUS_BELIV')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = datetime.today().strftime('%Y/%m/%d')
    log = GlobalLog('ZSKUS.parquet', 'Catálogo ZSKUS', dl_connection, log_container, log_file, 'zona-procesados', 'Catálogo ZSKUS')

    clean_process = CleanProcess(path_data, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento catálogo ZSKUS', ignore=False)

    df_zskus = spark.sql("""SELECT MANDT,MATNR,CONV_8_ONZAS,CONV_CAJ_CONSO,CONV_HECTO_LITRO,
                            CONV_A_BOTELLAS,PROPIEDAD FROM bw_migracion_prd.bronze.tbl_sd_zskus""")    
    df_zskus = df_zskus.toPandas()   

    df = clean_process.processData(df_zskus)
    display(df)

    # Almacenamiento de información final
    clean_process.saveCatalog(df,path_data)
    log.info('Fin de Procesamiento catálogo ZSKUS', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


