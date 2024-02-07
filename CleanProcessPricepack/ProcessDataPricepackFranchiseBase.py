# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
import pandas as pd
import numpy as np
import warnings
import os
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
warnings.simplefilter("ignore")
# quitar limite de columnas
pd.set_option('display.max_columns', None)

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_NAME            =os.environ.get('DLBELIVDATA_NAME')
    DLBELIVDATA_KEY_CONNECTION  =os.environ.get('DLBELIVDATA_KEY_CONNECTION')
    DLBELIVDATA_CONNECTION      =os.environ.get('DLBELIVDATA_CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     =os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME =os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    # BASE FRANCHISE
    base_franchise_path  = "creado_interno/base_pricepack/base_pricepack_franchise/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d')

GLOBALLOG = GlobalLog(filename='Nielsen',
                      fuente='Procesamiento de Imágenes Pricepack',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-resultados',
                      origen='zona-crudos')

#GLOBALLOG.info(msg='Inicio de procesamiento No CBC',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

def rename_convert(df,diccionario):
    # Renombrar
    for columna in diccionario.keys():
        df.rename(columns={columna:diccionario[columna][0]},inplace=True)
    for columna in diccionario.keys():
        df[diccionario[columna][0]]=df[diccionario[columna][0]].astype(diccionario[columna][1])
    return df

# COMMAND ----------

diccionario_franchise={
    'País':['country',str],
    'Categoría':['main_segment',str],
    'Segmento':['occasion',str],
    'Empresa':['producer',str],
    'Marca':['brand',str],
    'ML x Unidad':['size_in_ml',float],
    'Tipo Empaque':['container',str],
    'Unidades x Caja':['units_per_case',float],
    'Posición':['position',str],
    'Share of Market':['share_of_market',float],
    'Share of Segment':['share_of_segment',float],
    'DP':['dp',float],
    'DN':['dn',float],
    'PTC-Price to Consumer x U':['ptc_price_to_consumer_x_u',float],
    'Precio Promedio PTC x U':['average_price_ptc_x_u',float],
    'Precio Promedio PTC x U - DTT':['average_price_ptc_x_u_dtt',float],
    'PTR-Price to Retail x Cj':['ptr_price_to_retal_x_cj',float],
    'ID Imagen':['image_id',str],
    'Codigo':['code',str],
    'Litros':['liters',float],
    'DP.1':['dp_1',float],
    'DN.1':['dn_1',float],
    'Margen al trade':['margin_to_trade',float],
    'Subcanales':['sub_channels',str]
}

# COMMAND ----------

base_franchise_path = azureConnection.blobs_from(dias=1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.base_franchise_path,extension='xlsx')
base_franchise_path=base_franchise_path[0]
df_base_franchise = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=base_franchise_path)

# COMMAND ----------

#df_base_franchise = df_base_franchise.loc[df_base_franchise['Unidades x Caja'] != 'z']
df_base_franchise=rename_convert(df_base_franchise,diccionario_franchise)

df_base_franchise['brand'] = df_base_franchise['brand'].str.upper()
df_base_franchise['country'] = df_base_franchise['country'].str.upper()
#df_base_franchise['channel'] = "TRADICIONAL"
df_base_franchise['producer'] = df_base_franchise['producer'].str.upper()
df_base_franchise['occasion'] = df_base_franchise['occasion'].str.upper()
df_base_franchise['container'] = df_base_franchise['container'].str.upper()
df_base_franchise['main_segment'] = df_base_franchise['main_segment'].str.upper()
df_base_franchise = df_base_franchise.replace({'nan': pd.NA})
df_base_franchise = df_base_franchise.replace({'NAN': pd.NA})
df_base_franchise = df_base_franchise.replace({'NaN': pd.NA})

# COMMAND ----------

df_base_franchise.drop(['Unnamed: 22'],axis=1,inplace=True)

# COMMAND ----------

azureConnection.upload_dataframe(df_base_franchise,"creado_interno/pricepack/franchise/pricepack_franchise",settings.PROCESADOS_CONTAINER_NAME)
