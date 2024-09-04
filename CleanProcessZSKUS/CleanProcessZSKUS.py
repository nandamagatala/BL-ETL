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
from pandas_methods import rename_dataframe_columns
from azureconnection import AzureConnection
from pyspark.sql.functions import col,when,row_number
from pyspark.sql import Window

# COMMAND ----------

column_names = {
    'mandt':["mandt",str],
    'matnr':["sku_code", str],
    'conv_8_onzas':["conv_8_oz",float],
    'conv_caj_conso':["conv_conso_box",float],
    'conv_hecto_litro':["conv_hecto_l", float],
    'conv_a_botellas':["conv_bottle", float],
    'propiedad':["property", str]
}

# COMMAND ----------

def transformData():
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"

    path_data = os.environ.get('BLOB_BASE_CATALOGO_ZSKUS_BELIV')
    table_name = os.environ.get('ZSKUS_TABLE')
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = datetime.today().strftime('%Y/%m/%d')
    log = GlobalLog('CATALOGO_ZSKUS.parquet', 'Catálogo ZSKUS', dl_connection, log_container, log_file, out_container, in_container)

    azureConnect = AzureConnection(dl_connection)
    azureConnect.connect()

    log.info('Inicio de Procesamiento catálogo ZSKUS', ignore=False)

    df_zskus = spark.sql(f"""SELECT MANDT,MATNR,CONV_8_ONZAS,CONV_CAJ_CONSO,CONV_HECTO_LITRO,
                            CONV_A_BOTELLAS,PROPIEDAD FROM {table_name}""")    
    df_zskus = df_zskus.toPandas()

    # Rename and cast the columns in the DataFrame
    df = rename_dataframe_columns(df_zskus, column_names)
    print(df.columns)

    # Almacenamiento de información final
    full_path = f'{path_data}{actual_date}/CATALOGO_ZSKUS'
    azureConnect.upload_dataframe(df, full_path, out_container)    
    log.info('Fin de Procesamiento catálogo ZSKUS', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


