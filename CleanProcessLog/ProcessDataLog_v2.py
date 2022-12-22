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
spark.conf.set("fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net",os.environ.get('AZURE_KEY'))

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
print(datetime.today())

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.STORAGE_DLBELIVDATA_CONNECTION,LOG_CONTAINER=settings.LOG_CONTAINER,LOG_FILE=settings.LOG_FILE,filename='__init__', actual_date=actual_date, fuente='Lectura de zona-crudos para zona-procesados')

# spark.conf.set(f"fs.azure.account.key.{settings.STORAGE_DLBELIVDATA_NAME}.dfs.core.windows.net",settings.STORAGE_DLBELIVDATA_KEY_CONNECTION)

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
table = f"abfss://logs@dlbelivdataprod.dfs.core.windows.net/resultados/"

try:
    df_table = spark.read.load(table, format='delta', header=True)
except Exception as e:
    print(e)
#
# first_day_month = datetime.today() - timedelta(days=datetime.today().day-1)
# date_list = [first_day_month + timedelta(days=x) for x in range(0, (datetime.today() - first_day_month).days)]
# date_list.append(datetime.today())
date_list = fecha_loader(1)
for date_str in date_list:
#     date_str = i.strftime("%Y/%m/%d/").replace('/0','/')
    source_blob_list = container_client.list_blobs(name_starts_with=date_str)
    for blob in source_blob_list:
        if "csv" in blob.name:
            print('_'*50)
            filename=str(blob.name).split('/')[-1]
            path_log=str(settings.LOG_CONTAINER+'/'+blob.name).replace(filename,'')
            print(path_log+filename)
            # preguntar si ya existe el log agregado en la tabla detal se debe de ir a la siguiente iteración
            df_existe = df_table.where(df_table["log_timestamp"] == filename.split('.')[0])
            if df_existe.count() > 0:
                print('ya existe ', filename.split('.')[0], df_existe.count())
                continue
            print('se agregará', filename.split('.')[0])
            iteracion=azureConnection.download_file_to_dataframe(path_log,filename,'csv')
            iteracion['log_timestamp']=filename.split('.')[0]
            # averiguar el estado de la fuente
            # convertirlo a spark
            # guardarlo en delta lake
#             logs=pd.concat([logs,iteracion],axis=0)
# estructuración
            iteracion.rename(columns={'zona':'zone',
                                'origen':'origin',
                                'fuente':'source',
                                'tipo':'type',
                                'archivo':'file',
                                'codigo_fuente':'source_code',
                                'linea':'line',
                                'excepcion':'exception',
                                'mensaje':'message',
                                'contenido':'content'},inplace=True)
            is_started = 'Inicio' in ''.join(iteracion['message'])
            is_ended = 'Fin' in ''.join(iteracion['message'])
            is_completed = is_started and is_ended
            if 'error' in ''.join(iteracion['type']):
                print(''.join(iteracion['message']))
            x = {
                "log_timestamp":[filename.split('.')[0]],
                "zone":[iteracion['zone'][0]],
                "origin":[iteracion['origin'][0]],
                "source":[iteracion['source'][0]],
                "type":[iteracion['type'].iloc[-1]],
                "file":[iteracion['file'].iloc[-1]],
                "content":[iteracion['content'].iloc[-1]],
                "is_started":[is_started],
                "is_ended":[is_ended],
                "is_completed":[is_completed],
                "duration":[iteracion['timestamp'].max()-iteracion['timestamp'].min()],
            }
            df_x = pd.DataFrame(x)
            df_x['content']=df_x['content'].astype(str)
            df_x['zone']=df_x['zone'].astype(str)
            df_x['origin']=df_x['origin'].astype(str)
            df_x['file']=df_x['file'].astype(str)
#             iteracion['is_started']=iteracion['message'].str.contains('Inicio')
#             iteracion['is_ended']=iteracion['message'].str.contains('Fin')
#             iteracion['duration']=iteracion['timestamp'].max()-iteracion['timestamp'].min()
            #result=logs_p[["log_timestamp","zone","origin","source","type","file","source_code","inicio","fin"]].groupby(["log_timestamp"],as_index=False).max()
#             result=iteracion[["log_timestamp","zone","origin","source","type","file","start","end","content"]].groupby(["log_timestamp"],as_index=False).max()
#             result['is_completed']=result['inicio'] * result['fin']
            df_x['date']=[datetime.fromtimestamp(int(x.split('_')[-1]),tz=tz) for x in list(df_x['log_timestamp'])]
            df_x['year']=[pd.to_datetime(x).year for x in list(df_x['date'])]
#             print(type(df_x['is_started'][0]))
            df_spark = spark.createDataFrame(df_x)
            df_spark.show()
            df_spark.write.format("delta").mode("append").save(table)


# COMMAND ----------

# month=first_day_month.month
# if month < 10:
#     month = '0'+month
# azureConnection.upload_dataframe(month,result,f"logs_procesados/{first_day_month.year}/",settings.LOG_CONTAINER)
