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

from datetime import date, datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog
from pyspark.sql.functions import col

# COMMAND ----------

class CleanProcess():
    def __init__(self, path_data, connection_string_data, out_container, actual_date, globallog):
        self.path_data = path_data
        self.dl_connection_data = connection_string_data
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog

    def extractFile(self, table_name):
        try:
            df_spark = spark.read.table(table_name)
            df = df_spark.select("MATNR", "MEINH", "UMREZ", "UMREN")
            self.marmDFrame = df
            
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())
    
    def processData(self, t006a_table):
        try:
            df = self.marmDFrame
            
            df_t006a = spark.sql(f"SELECT MSEHI, MSEHL FROM {t006a_table} WHERE SPRAS = 'S';")
            
            df = df.withColumn('conversion_factor', col("UMREN")/ col("UMREZ"))
            
            df = df.join(df_t006a, df.MEINH == df_t006a.MSEHI, 'left')
        
            df = df.select("MATNR", "MEINH", "MSEHL", "UMREZ", "UMREN", "conversion_factor").toPandas()
            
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
    table_marm_name = os.environ.get('TABLE_NAME_MARM')
    table_t006a_name = os.environ.get('TABLE_NAME_T006A')
    path_data = os.environ.get('BLOB_BASE_CATALOGO_FACTORES_CONVERSION_BELIV')
    dl_connection_data = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog(f"tables -> {table_marm_name}, {table_t006a_name}", 'Catálogo de factores de conversión', dl_connection_data, log_container, log_file, 'zona-procesados', table_marm_name)

    clean_process = CleanProcess(path_data, dl_connection_data, out_container, actual_date, log)

    log.info('Inicio de Procesamiento catálogo de factores de conversión', ignore=False)
    clean_process.extractFile(table_marm_name)
    clean_process.processData(table_t006a_name)
    log.info('Fin de Procesamiento catálogo de factores de conversión', ignore=False)

# COMMAND ----------

transformData()
