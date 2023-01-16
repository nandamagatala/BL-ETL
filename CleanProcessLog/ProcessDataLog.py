# Databricks notebook source
from azure.storage.filedatalake import DataLakeServiceClient
from azure.storage.blob import BlobServiceClient
from datetime import datetime, timedelta
from calendar import month
import pandas as pd
import warnings
import logging
import time
import io
import os
# Variables
from generales import AzureConnection
from generales import GlobalLog
import configparser
import pytz

warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    STORAGE_DLBELIVDATA_NAME            =os.environ.get('STORAGE_DLBELIVDATA_NAME')
    STORAGE_DLBELIVDATA_KEY_CONNECTION  =os.environ.get('STORAGE_DLBELIVDATA_KEY_CONNECTION')
    STORAGE_DLBELIVDATA_CONNECTION      =os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
    STORAGE_CRUDOS_CONTAINER_NAME      	=os.environ.get('STORAGE_CRUDOS_CONTAINER_NAME')
    STORAGE_PROCESADOS_CONTAINER_NAME   =os.environ.get('STORAGE_PROCESADOS_CONTAINER_NAME')
    STORAGE_RESULTADOS_CONTAINER_NAME   =os.environ.get('STORAGE_RESULTADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER= os.environ.get('LOG_CONTAINER')
    LOG_FILE	 = os.environ.get('LOG_FILE')

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.STORAGE_DLBELIVDATA_CONNECTION,LOG_CONTAINER=settings.LOG_CONTAINER,LOG_FILE=settings.LOG_FILE,filename='__init__', actual_date=actual_date, fuente='Lectura de zona-crudos RYD para zona-procesados')

spark.conf.set(f"fs.azure.account.key.{settings.STORAGE_DLBELIVDATA_NAME}.dfs.core.windows.net",settings.STORAGE_DLBELIVDATA_KEY_CONNECTION)

tz=pytz.timezone('America/Guatemala')

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.STORAGE_DLBELIVDATA_NAME,settings.STORAGE_DLBELIVDATA_KEY_CONNECTION,settings.STORAGE_DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying to connect to azure:  ' + str(e),optExcInfo=True)
GLOBALLOG.info(msg='LAKE CONNECTED',ignore=False,zonaDestino=settings.STORAGE_PROCESADOS_CONTAINER_NAME,origen=settings.STORAGE_CRUDOS_CONTAINER_NAME)

# Lectura de archivos en la zona de procesados
try:
    blob_service_client=BlobServiceClient.from_connection_string(settings.STORAGE_DLBELIVDATA_CONNECTION)
    container_client = blob_service_client.get_container_client(settings.LOG_CONTAINER)
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure in {settings.STORAGE_PROCESADOS_CONTAINER_NAME}: " + str(e),optExcInfo=True)
GLOBALLOG.info(msg=f"LAKE CONNECTED in {settings.STORAGE_PROCESADOS_CONTAINER_NAME}",ignore=False,zonaDestino=settings.STORAGE_RESULTADOS_CONTAINER_NAME,origen=settings.STORAGE_CRUDOS_CONTAINER_NAME)

# COMMAND ----------

def fecha_loader(dias):
    days_before = datetime.today() - timedelta(days=dias)
    date_list = [days_before + timedelta(days=x+1) for x in range(0, (datetime.today() - days_before).days)]
    date_str = [x.strftime("%Y/%m/%d/").replace('/0','/') for x in date_list]
    return date_str

# COMMAND ----------

logs=pd.DataFrame([])
#
first_day_month = datetime.today() - timedelta(days=datetime.today().day-1)
date_list = [first_day_month + timedelta(days=x) for x in range(0, (datetime.today() - first_day_month).days)]
date_list.append(datetime.today())
for i in date_list:
    date_str = i.strftime("%Y/%m/%d/").replace('/0','/')
    source_blob_list = container_client.list_blobs(name_starts_with=date_str)
    for blob in source_blob_list:
        if "csv" in blob.name:
            print('_'*50)
            filename=str(blob.name).split('/')[-1]
            path_log=str(settings.LOG_CONTAINER+'/'+blob.name).replace(filename,'')
            print(path_log+filename)
            iteracion=azureConnection.download_file_to_dataframe(path_log,filename,'csv')
            iteracion['log_timestamp']=filename.split('.')[0]
            # averiguar el estado de la fuente
            # convertirlo a spark
            # guardarlo en delta lake
            logs=pd.concat([logs,iteracion],axis=0)
# estructuración
logs.rename(columns={'zona':'zone',
                    'origen':'origin',
                    'fuente':'source',
                    'tipo':'type',
                    'archivo':'file',
                    'codigo_fuente':'source_code',
                    'linea':'line',
                    'excepcion':'exception',
                    'mensaje':'message',
                    'contenido':'content'},inplace=True)


# COMMAND ----------

logs.tail(2)

# COMMAND ----------

logs_p=logs.loc[logs['source']=='Trade Investment Tool',:]
#
logs_p['inicio']=logs_p['message'].str.contains('Inicio')
logs_p['fin']=logs_p['message'].str.contains('Fin')
#reuslt=logs_p[["log_timestamp","zone","origin","source","type","file","source_code","inicio","fin"]].groupby(["log_timestamp"],as_index=False).max()
reuslt=logs_p[["log_timestamp","zone","origin","source","type","file","inicio","fin"]].groupby(["log_timestamp"],as_index=False).max()
reuslt['completado']=reuslt['inicio'] * reuslt['fin']
reuslt['date']=[datetime.fromtimestamp(int(x.split('_')[-1]),tz=tz) for x in list(reuslt['log_timestamp'])]

# COMMAND ----------

month=first_day_month.month
if month < 10:
    month = '0'+month
azureConnection.upload_dataframe(month,reuslt,f"logs_procesados/{first_day_month.year}/",settings.LOG_CONTAINER)

# COMMAND ----------

reuslt
