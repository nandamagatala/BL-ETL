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
            df = dataframe
            
            columns = {
                "escenario_cd":"scenery", # 
                "divisa_destino_cd":"currency", #
                "tasa_cambio_divisa_val":"factor", #
                "periodo_mes_dt":"period", #
                "anio_cd":"year" 
            }
            
            df = df.rename(columns=columns)
            df['currency_account'] = "AVG"
            df['year'] = df['year'].astype(str)
            #df['fisc_per'] = df['period'].dt.year.astype(str) + '0' + df['period'].dt.month.astype(str).str.zfill(2)
            df['fisc_per'] = df['year']+ "0"+ df['mes_cd'].apply(lambda x: f"{x:02d}")
            
            df = df.drop(columns=['tipo_tasa_txt', 'divisa_fuente_cd']) 

            return df
            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar TIPO CAMBIO SAP', optExcInfo=sys.exc_info())
    
    # def saveCatalog(self, dataframe,path_data):

    #     try:
    #         blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)         
    #         dataframe.to_parquet("memory://temp.parquet", engine='pyarrow', index=False)

    #         with fsspec.open("memory://temp.parquet", 'rb') as file:
    #                 df_parquet = file.read()
    #                 #blob_client.upload_blob(df_parquet, overwrite=True)

    #         blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/TIPO_CAMBIO.parquet'))
    #         blob_client.upload_blob(df_parquet, overwrite=True)
    #     except Exception as e:
    #         self.globallog.error(
    #             f'Error al procesar TIPO CAMBIO SAP', optExcInfo=sys.exc_info())

# COMMAND ----------

from pyspark.sql.functions import to_date, col, year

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
    actual_date = datetime.today().strftime('%Y/%m/%d')
    log = GlobalLog('TIPO_CAMBIO.parquet', 'Tipo cambio SAP', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(path_data,dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Tipo cambio SAP', ignore=False)

    df_cambio = spark.sql("""SELECT * FROM integrations_prd.oracle_epm_public.datos_divisas_oracle_epm WHERE tipo_tasa_txt='Average Rate'""")

    df_cambio = df_cambio.withColumn("anio_cd", year(col("periodo_mes_dt")))
    # df_cambio.show()

    df_cambio = df_cambio.toPandas()
    df = clean_process.processData(df_cambio)
    print(df)

    # Almacenamiento de información final
    # clean_process.saveCatalog(df,path_data)
    # log.info('Fin de Procesamiento Tipo cambio SAP', ignore=False)


# COMMAND ----------

transformData()

# COMMAND ----------


