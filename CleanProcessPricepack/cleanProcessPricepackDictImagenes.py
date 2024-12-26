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

from datetime import datetime
import pandas as pd
import warnings
import os
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
from pandas_methods import rename_dataframe_columns

warnings.simplefilter("ignore")
# quitar limite de columnas
pd.set_option('display.max_columns', None)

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
    # DICIONARIOS
    dic_images_path = "creado_interno/base_pricepack_images/diccionario_imagenes/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d')

GLOBALLOG = GlobalLog(filename='Pricepack',
                      fuente='Diccionario Imágenes Pricepack',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info(msg='Inicio de procesamiento de Diccionario Imágenes Pricepack',ignore=False)

# COMMAND ----------

try:
    azConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

diccionario_imagenes={
    'id sku':['id_sku',str],
    'nombre imagen':['image_name',str]
}

# COMMAND ----------

# Diccionario Imagenes Nielsen
dict_img = azConnection.blobs_from(container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.dic_images_path,extension='xlsx')
dict_img = dict_img[0]
print('________   ' + dict_img + '   ________')
df_dict_img = azConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=dict_img)
# Seleccionar las columnas que se utilizan en el diccionario
df_dict_img = df_dict_img[["ID SKU","NOMBRE IMAGEN"]]
df_dict_img = rename_dataframe_columns(df_dict_img, diccionario_imagenes)
# Cargar el diccionario limpio
azConnection.upload_dataframe(df_dict_img,settings.dic_images_path+"dict_images",settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info(msg='Fin de procesamiento de Diccionario Imágenes Pricepack',ignore=False)
