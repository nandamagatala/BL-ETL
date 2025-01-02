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

import pandas as pd
import warnings
import io
import os
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
pd.set_option('display.max_columns', None)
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
    # PATH
    oecd  ="macroeconomics/oecd/cci/"

settings = Settings()

GLOBALLOG = GlobalLog(filename="OECD",
                      fuente='OECD',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento OECD', ignore=False)

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
	azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
	azureConnection.connect()
except Exception as e:
	GLOBALLOG.error(msg=f'Error trying to connect to azure: ' + str(e),optExcInfo=True)

# COMMAND ----------

def metadata_path(str_path):
	splitInput=str_path.split('/')
	file_name=splitInput[-1]
	inputPath=str_path.replace(file_name,'')
	outputPath=inputPath.replace('zona-crudos','')
	sourceOrigin=splitInput[3]
	ftype=str(file_name.split('.')[-1]).lower()
	return inputPath,outputPath,sourceOrigin,file_name,ftype

def main(df_entrada):
	df_entrada=df_entrada[df_entrada['INDICATOR']=='CCI']
	df_entrada.rename(columns={'INDICATOR':'indicator',
     							'SUBJECT':'subject',
	     						'FREQUENCY':'frequency',
		     					'OBS_VALUE':'value',
			     				'COUNTRY':'country'},inplace=True)
	df_entrada['date']=df_entrada['TIME_PERIOD'].astype(str)+"-01"
	df_entrada['date']=pd.to_datetime(df_entrada['date'],format='%Y-%m-%d').dt.date
	df_entrada["year"]=pd.to_datetime(df_entrada['TIME_PERIOD'],format='%Y-%m').dt.year
	df_entrada=df_entrada[['indicator','subject','frequency','country','value','date','year']]
	df_entrada.replace({'frequency': {'M': 'month'}},inplace=True)
	df_entrada=df_entrada[df_entrada['country'].notnull()]
	return df_entrada

# COMMAND ----------

Dias=2
lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.oecd,extension='parquet')
for file in lista:
    print('_________   ' + file+ '   __________')
    lecture = main(azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file))
    azureConnection.upload_dataframe(lecture,file.split('.')[0],settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento OECD', ignore=False)
