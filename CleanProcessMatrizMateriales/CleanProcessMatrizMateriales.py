# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install openpyxl
%pip install pandas
%pip install fsspec
%pip install xlrd
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
from datetime import time as dtime
import pandas as pd
import numpy as np
import warnings
import logging
import calendar
import time
import io
import os
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    _env_mode = dbutils.widgets.get('ENV_MODE')
    # STORAGE CLOUD
    DLBELIVDATA_CONNECTION = dbutils.secrets.get(scope=_env_mode, key='DLBELIVDATA-CONNECTION')
    _dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in DLBELIVDATA_CONNECTION.split(';')) }
    DLBELIVDATA_NAME = _dl_connection_dict['AccountName']
    DLBELIVDATA_KEY_CONNECTION = _dl_connection_dict['AccountKey']
    # CONTAINER
    CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    # PATH
    materiales ="creado_interno/matriz/materiales/"

settings = Settings()

GLOBALLOG = GlobalLog(filename="Matriz Materiales",
                      fuente='Matriz de Equivalencias - Materiales',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento Matriz de Equivalencias de Materiales', ignore=False)

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-resultados',origen='zona-procesados')

spark.conf.set(f"fs.azure.account.key.{settings.DLBELIVDATA_NAME}.dfs.core.windows.net",settings.DLBELIVDATA_KEY_CONNECTION)
connection_process_url = f"abfss://{settings.PROCESADOS_CONTAINER_NAME}@{settings.DLBELIVDATA_NAME}.dfs.core.windows.net/"

# COMMAND ----------

def main(lecture):
    lecture = lecture.rename(columns={'Código de Cliente':'client_code_custom',
                                      'SKU - Principal':'sku_code_custom_principal',
                                      'Versión alternativa':'sku_code_custom_alternative',
                                      'Orden de visualización':'order',
                                      'Razón de alternativa':'alternative_reason',
                                      'Fecha Fin':'end_date',
                                      'Área':'area'})
    lecture['sku_code_custom_principal'] = lecture['sku_code_custom_principal'].str.upper()
    lecture['sku_code_custom_alternative'] = lecture['sku_code_custom_alternative'].str.upper()
    lecture['end_date'] = lecture['end_date'].astype(str)
    for col in lecture.columns:
        if lecture[col].dtype == 'object':
            lecture[col] = lecture[col].str.strip()
    lecture['end_date']=pd.to_datetime(lecture['end_date'], format='%Y-%m-%d')
    lecture=lecture.fillna(pd.NaT)
    return lecture

# COMMAND ----------

lista = azureConnection.blobs_from(dias=1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.materiales,extension='xlsx')
for file in lista:
    print('________   ' + file+ '   ________')
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    materialMatriz = main(lecture)
    azureConnection.upload_dataframe(materialMatriz,str(file.split('.')[0]),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento Matriz de Equivalencias de Materiales', ignore=False)
