# Databricks notebook source
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pandas
# MAGIC %pip install xlrd

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime, timedelta
import pandas as pd
import warnings
import logging
import time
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
    STORAGE_DLBELIVDATA_CONNECTION      =os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
    # LOG
    LOG_CONTAINER= os.environ.get('LOG_CONTAINER')
    LOG_FILE	 = os.environ.get('LOG_FILE')

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')
print(datetime.today())

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.STORAGE_DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='Logs')

GLOBALLOG.info(msg='Inicio de lectura de Logs',ignore=False,zonaDestino='zona-procesados',origen='Logs')

pz = pytz.timezone('America/Guatemala')
horas_diff = int(pz.utcoffset(datetime.now()).total_seconds() / 3600) * -1

# COMMAND ----------

try:
	azureConnection=AzureConnection(settings.STORAGE_DLBELIVDATA_CONNECTION)
	azureConnection.connect()
except Exception as e:
	GLOBALLOG.error(msg=f'Error trying to connect to azure: ' + str(e),optExcInfo=True)

# COMMAND ----------

try:
    table = f"abfss://logs@dlbelivdataprod.dfs.core.windows.net/resultados/"
    df_table = spark.read.load(table, format='delta', header=True)
except Exception as e:
    print(e)

# COMMAND ----------

Dias=1
logs=pd.DataFrame([])
lista = azureConnection.blobs_from(dias=Dias,container=settings.LOG_CONTAINER,basePath='',extension='csv')
for file in lista:
    print('_________   ' + file+ '   __________')
    filename=str(file).split('/')[-1]
    path_log=str(settings.LOG_CONTAINER+'/'+file).replace(filename,'')
    # preguntar si ya existe el log agregado en la tabla detal se debe de ir a la siguiente iteración
    df_existe = df_table.where(df_table["log_timestamp"] == filename.split('.')[0])
    if df_existe.count() > 0:
        print('ya existe ', filename.split('.')[0], df_existe.count())
        continue
    print('se agregará', filename.split('.')[0])
    iteracion=azureConnection.download_file_to_dataframe(settings.LOG_CONTAINER,file)
    iteracion['log_timestamp']=filename.split('.')[0]
    # averiguar el estado de la fuente
    # convertirlo a spark
    # guardarlo en delta lake
    # logs=pd.concat([logs,iteracion],axis=0)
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
    df_x['date']=df_x['log_timestamp'].astype(str).str.split('_').str[1].astype(int)
    df_x['date']=pd.to_datetime(df_x['date'],unit='s')
    df_x['date']=df_x['date']-pd.Timedelta(hours=horas_diff)
    df_x['year']=df_x['date'].dt.year
    #print(type(df_x['is_started'][0]))
    df_spark = spark.createDataFrame(df_x)
    df_spark.show()
    df_spark.write.format("delta").mode("append").save(table)

# COMMAND ----------

GLOBALLOG.info(msg='Fin de lectura de Logs',ignore=False,zonaDestino='zona-procesados',origen='Logs')
