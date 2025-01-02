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
import pandas as pd
import numpy as np
import warnings
import logging
import time
import io
import os
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # ENVIRONMENT
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
    # STORAGE CLOUD
    DLBELIVDATA_NAME           = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-NAME')
    DLBELIVDATA_KEY_CONNECTION = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-KEY-CONNECTION')
    DLBELIVDATA_CONNECTION     = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     =os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME =os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    # RUTAS LECTURA
    # CONSUMO
    macrotrends_consumer="macroeconomics/macrotrends/world_consumer/"
    # POBLACIÓN
    macrotrends_population="macroeconomics/macrotrends/world_population/"

settings = Settings()

GLOBALLOG = GlobalLog(filename="Macrotrends",
                      fuente='Macrotrends',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento Macrotrends', ignore=False)

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying to connect to azure:  ' + str(e),optExcInfo=True)

# COMMAND ----------

def cleaner(source,df_input):
    if source=='world_consumer':
        df_input['spending'].replace("[$&+:;=?@#|'<>^*()%!]","",regex=True,inplace=True)
        df_input['spending'].replace("[A-Z]","",regex=True,inplace=True)
        df_input['perCapita'].replace("[$&+:;=?@#|'<>^*()%!]","",regex=True,inplace=True)
        df_input['perCapita'].replace("[A-Z]","",regex=True,inplace=True)
        df_input['growthRate'].replace("[$&+:;=?@#|'<>^*()%!]","",regex=True,inplace=True)
        df_input['growthRate'].replace("[A-Z]","",regex=True,inplace=True)
        df_input['year']=df_input['year'].astype('Int64')
        # Limpieza
        df_input['spending'].fillna(0,inplace=True)
        df_input['spending'].replace('',0,inplace=True)
        # is na replace with 0
        df_input['perCapita'].fillna(0,inplace=True)
        df_input['perCapita'].replace('',0,inplace=True)
        # replace '' with 0
        df_input['growthRate'].fillna(0,inplace=True)
        df_input['growthRate'].replace('',0,inplace=True)
        # quitando comas
        df_input['spending'].replace(',','',regex=True,inplace=True)
        df_input['perCapita'].replace(',','',regex=True,inplace=True)
        df_input['growthRate'].replace(',','',regex=True,inplace=True)
        df_input['spending']=df_input['spending'].astype('float')
        df_input['perCapita']=df_input['perCapita'].astype('float')
        df_input['growthRate']=df_input['growthRate'].astype('float')
        df_input.dropna(subset=['year'],inplace=True)
        df_input['date']=pd.to_datetime(df_input['year'],format='%Y')
        df_input['date']=df_input['date'].dt.date
        return df_input
    if source=='world_population':
        df_input['growthRate'].replace("[$&+:;=?@#|'<>^*()%!]","",regex=True,inplace=True)
        df_input['growthRate'].replace("[A-Z]","",regex=True,inplace=True)
        df_input['growthRate'].fillna(0,inplace=True)
        df_input['growthRate'].replace('',0,inplace=True)
        df_input['growthRate']=df_input['growthRate'].astype('float')
        df_input.dropna(subset=['year'],inplace=True)
        df_input['date']=pd.to_datetime(df_input['year'],format='%Y')
        df_input['date']=df_input['date'].dt.date
        return df_input

# COMMAND ----------

Dias=5

# COMMAND ----------

lista_consumer = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.macrotrends_consumer,extension='parquet')
for file in lista_consumer:
    print('________   ' + file+ '   ________')
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    df_output_consumer=cleaner('world_consumer',lecture)
    azureConnection.upload_dataframe(df_output_consumer,file.split('.')[0],settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

lista_population = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.macrotrends_population,extension='parquet')
for file in lista_population:
    print('________   ' + file+ '   ________')
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    df_output_population=cleaner('world_population',lecture)
    azureConnection.upload_dataframe(df_output_population,file.split('.')[0],settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento Macrotrends', ignore=False)
