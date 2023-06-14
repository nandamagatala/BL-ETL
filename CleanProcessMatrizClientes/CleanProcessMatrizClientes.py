# Databricks notebook source
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pandas
# MAGIC %pip install xlrd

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
from generales import AzureConnection
from generales import GlobalLog
warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_NAME            =os.environ.get('DLBELIVDATA_NAME')
    DLBELIVDATA_KEY_CONNECTION  =os.environ.get('DLBELIVDATA_KEY_CONNECTION')
    DLBELIVDATA_CONNECTION      =os.environ.get('DLBELIVDATA_CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    # PATH
    clientes ="/matriz/clientes/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='Matriz de Equivalencias - Clientes')

GLOBALLOG.info(msg='Inicio de procesamiento Matriz de Equivalencias de Clientes',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-resultados',origen='zona-procesados')

spark.conf.set(f"fs.azure.account.key.{settings.DLBELIVDATA_NAME}.dfs.core.windows.net",settings.DLBELIVDATA_KEY_CONNECTION)
connection_process_url = f"abfss://{settings.PROCESADOS_CONTAINER_NAME}@{settings.DLBELIVDATA_NAME}.dfs.core.windows.net/"
current_date = datetime.now().strftime("%Y-%m-%d")

# COMMAND ----------

def main(lecture):
    lecture = lecture.rename(columns={'Código de cliente principal':'client_code_principal',
                                      'Código de cliente alternativo':'client_code_alternative',
                                      'Codigo de pais':'country_code',
                                      'Razón de alternativa':'alternative_reason'})
    lecture['client_code_principal'] = lecture['client_code_principal'].str.upper()
    lecture['client_code_alternative'] = lecture['client_code_alternative'].str.upper()
    lecture['country_code'] = lecture['country_code'].str.upper()
    for col in lecture.columns:
        if lecture[col].dtype == 'object':
            lecture[col] = lecture[col].str.strip()
    lecture=lecture.fillna(pd.NaT)
    return lecture

# COMMAND ----------

lista = azureConnection.blobs_from(dias=1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.clientes,extension='xlsx')
for file in lista:
    print('________   ' + file+ '   ________')
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    clientMatriz = main(lecture)
    azureConnection.upload_dataframe(clientMatriz,str(file.split('.')[0]),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info(msg='Fin de procesamiento Matriz de Equivalencias de Clientes',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')
