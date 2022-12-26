# Databricks notebook source
from azure.storage.filedatalake import DataLakeServiceClient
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
from generales import AzureConnection
from generales import GlobalLog
import configparser

warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    config = configparser.ConfigParser()
    config.read('config.ini')
    # STORAGE CLOUD
    STORAGE_DLBELIVDATA_NAME            =os.environ.get('STORAGE_DLBELIVDATA_NAME')
    STORAGE_DLBELIVDATA_KEY_CONNECTION  =os.environ.get('STORAGE_DLBELIVDATA_KEY_CONNECTION')
    STORAGE_DLBELIVDATA_CONNECTION      =os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')

    DLBELIVDATA_NAME            ="dlbelivdataprod"
    DLBELIVDATA_KEY_CONNECTION  ="RvATTFM6WOKosdVRYx6750rySSj/zbsCKnyPULftDECHzO+WLofKo8Dez8tN0BOXLlzqliSEUBhR+AStIW7Rwg=="
    DLBELIVDATA_CONNECTION      =f"DefaultEndpointsProtocol=https;AccountName={DLBELIVDATA_NAME};AccountKey={DLBELIVDATA_KEY_CONNECTION};EndpointSuffix=core.windows.net"

    CRUDOS_CONTAINER_NAME      	= "zona-crudos" #os.environ.get('STORAGE_CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME   = "zona-procesados" #os.environ.get('STORAGE_PROCESADOS_CONTAINER_NAME')
    
    # LOG
    LOG_CONTAINER=  "logs" #os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  "log_" #os.environ.get('LOG_FILE')
    cci_route  ="macroeconomics/oecd/cci/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,LOG_CONTAINER=settings.LOG_CONTAINER,LOG_FILE=settings.LOG_FILE,filename='__init__', actual_date=actual_date, fuente='Lectura de zona-crudos CCI para zona-procesados')
GLOBALLOG.info(msg='Inicio de procesamiento OECD',ignore=False,zonaDestino='Zona-Procesados',origen='API-CCI')

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_NAME,settings.DLBELIVDATA_KEY_CONNECTION,settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying to connect to azure:  ' + str(e),optExcInfo=True)

try:
    blob_service_client=BlobServiceClient.from_connection_string(settings.DLBELIVDATA_CONNECTION)
    container_client = blob_service_client.get_container_client(settings.CRUDOS_CONTAINER_NAME)
except Exception as e:
    print(e)
    GLOBALLOG.error(msg=f"Error trying to connect to azure in {settings.STORAGE_CRUDOS_CONTAINER_NAME}: " + str(e),optExcInfo=True)

# COMMAND ----------

def metadata_path(str_path):
	splitInput=str_path.split('/')
	file_name=splitInput[-1]
	inputPath=str_path.replace(file_name,'')
	outputPath=inputPath.replace('zona-crudos','')
	sourceOrigin=splitInput[3]
	ftype=str(file_name.split('.')[-1]).lower()
	return inputPath,outputPath,sourceOrigin,file_name,ftype

def main(myblobName):
	inputPath,outputPath,sourceOrigin,file_name,ftype=metadata_path(myblobName)
	df_entrada=azureConnection.download_file_to_dataframe(inputPath,file_name,ftype)
	df_entrada.rename(columns={'INDICATOR':'indicator','SUBJECT':'subject','FREQUENCY':'frequency','Value':'value','COUNTRY':'country'},inplace=True)
	df_entrada['date']=df_entrada['TIME'].astype(str)+"-01"
	df_entrada['date']=pd.to_datetime(df_entrada['date'],format='%Y-%m-%d')
	df_entrada=df_entrada[['indicator','subject','frequency','country','value','date']]
	df_entrada.replace({'frequency': {'M': 'month'}},inplace=True)
	return file_name,df_entrada,outputPath

# COMMAND ----------

source_blob_list = container_client.list_blobs(name_starts_with=settings.cci_route)
for blob in source_blob_list:
    if "parquet" in blob.name:
        blob_name= settings.CRUDOS_CONTAINER_NAME+'/'+blob.name
        file_name_output,df_output,outputPath= main(settings.CRUDOS_CONTAINER_NAME+'/'+blob.name)
        azureConnection.upload_dataframe(file_name_output,df_output,outputPath,settings.PROCESADOS_CONTAINER_NAME)

GLOBALLOG.info(msg='Fin del procesamiento OECD',ignore=False,zonaDestino='Zona-Procesados',origen='API-CCI')
