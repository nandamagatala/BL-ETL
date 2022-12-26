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
    macrotrends_route="macroeconomics/macrotrends/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,LOG_CONTAINER=settings.LOG_CONTAINER,LOG_FILE=settings.LOG_FILE,filename='__init__', actual_date=actual_date, fuente='Lectura de zona-crudos CCI para zona-procesados')
GLOBALLOG.info(msg='Inicio de procesamiento Macrotrends',ignore=False,zonaDestino='Zona-Procesados',origen='API-CCI')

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
	return file_name,df_entrada,outputPath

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
        return df_input
    if source=='world_population':
        df_input['growthRate'].replace("[$&+:;=?@#|'<>^*()%!]","",regex=True,inplace=True)
        df_input['growthRate'].replace("[A-Z]","",regex=True,inplace=True)
        df_input['growthRate'].fillna(0,inplace=True)
        df_input['growthRate'].replace('',0,inplace=True)
        df_input['growthRate']=df_input['growthRate'].astype('float')
        return df_input

# COMMAND ----------

source_blob_list = container_client.list_blobs(name_starts_with=settings.macrotrends_route+'world_consumer/')
for blob in source_blob_list:
    if "parquet" in blob.name:
        blob_name= settings.CRUDOS_CONTAINER_NAME+'/'+blob.name
        file_name_output,df_input,outputPath= main(settings.CRUDOS_CONTAINER_NAME+'/'+blob.name)
        df_output_consumer=cleaner('world_consumer',df_input)
        # year to fist day of the year
        df_output_consumer.dropna(subset=['year'],inplace=True)
        df_output_consumer['date']=pd.to_datetime(df_output_consumer['year'],format='%Y')
        azureConnection.upload_dataframe(file_name_output,df_output_consumer,outputPath,settings.PROCESADOS_CONTAINER_NAME)

source_blob_list = container_client.list_blobs(name_starts_with=settings.macrotrends_route+'world_population/')
for blob in source_blob_list:
    if "parquet" in blob.name:
        blob_name= settings.CRUDOS_CONTAINER_NAME+'/'+blob.name
        file_name_output,df_input,outputPath= main(settings.CRUDOS_CONTAINER_NAME+'/'+blob.name)
        df_output_population=cleaner('world_population',df_input)
        df_output_population['date']=pd.to_datetime(df_output_population['year'],format='%Y')
        azureConnection.upload_dataframe(file_name_output,df_output_population,outputPath,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info(msg='Fin del procesamiento Macrotrends',ignore=False,zonaDestino='Zona-Procesados',origen='API-CCI')
