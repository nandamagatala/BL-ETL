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
from azureconnection import AzureConnection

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
                "escenario_cd":"scenery", # 
                "divisa_destino_cd":"currency", #
                "tasa_cambio_divisa_val":"factor", #
                "periodo_mes_dt":"period", #
                "anio_cd":"year",
                "tipo_tasa_txt":"currency_account"
            }
            
            df = df.rename(columns=columns)
            df['currency_account'] = df['currency_account'].apply(lambda x: 'AVG' if x == 'Average Rate' else ('ENDING' if x == 'Ending Rate' else x))
            df['year'] = df['year'].astype(str)
            #df['fisc_per'] = df['period'].dt.year.astype(str) + '0' + df['period'].dt.month.astype(str).str.zfill(2)
            df['fisc_per'] = df['year']+ "0"+ df['mes_cd'].apply(lambda x: f"{x:02d}")
            
            df = df.drop(columns=['divisa_fuente_cd']) 

            return df
            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar TIPO CAMBIO SAP', optExcInfo=sys.exc_info())
    
    def saveCatalog(self, dataframe,path_data):
        azureConnect = AzureConnection(self.dl_connection)
        azureConnect.connect()
        full_path = self.path_data + self.actual_date + '/TIPO_CAMBIO'
        azureConnect.upload_dataframe(dataframe, full_path, self.out_container)


# COMMAND ----------

from pyspark.sql.functions import to_date, col, year, month

def transformData():
    try: 
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"

    path_data = os.environ.get('BLOB_BASE_TIPO_CAMBIO_BELIV')
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    table_divisas = os.environ.get('TABLE_DIVISAS')
    actual_date = datetime.today().strftime('%Y/%m/%d')
    log = GlobalLog('TIPO_CAMBIO.parquet', 'Tipo cambio SAP', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(path_data,dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Tipo cambio SAP', ignore=False)

    df_cambio = spark.sql(f"""SELECT * FROM {table_divisas}""")

    df_cambio = df_cambio.withColumn("anio_cd", year(col("periodo_mes_dt")))
    df_cambio = df_cambio.withColumn("mes_cd", month(col("periodo_mes_dt")))

    df_cambio = df_cambio.toPandas()
    df = clean_process.processData(df_cambio)

    # Almacenamiento de información final
    clean_process.saveCatalog(df,path_data)
    log.info('Fin de Procesamiento Tipo cambio SAP', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


