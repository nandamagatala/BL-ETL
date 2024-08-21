# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install pandas
%pip install fsspec
%pip install pyarrow
%pip install openpyxl
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from typing import Dict, Any, Optional
from datetime import datetime,date
import pandas as pd
import numpy as np
import fsspec
import sys
import os
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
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
    CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
    LOG_FILE      = os.environ.get('LOG_FILE')
    # RUTAS DISTRIBUIDORES
    dictionary_path = "creado_interno/nielsen_dictionary/"

settings = Settings()

GLOBALLOG = GlobalLog(filename="Nielsen Diccionarios",
                      fuente='Nielsen Diccionarios',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de actualización de diccionarios Nielsen a zona de procesados', ignore=False)

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

diccionario_mktTag={
  "mkt_tag"            :["mkt_tag",str],
  "Region"             :["mkt_tag_dict",str],
  "Country"            :["country",str],
  "Incluir PricePack"  :["include_pricepack",str],
}

diccionario_segment={
  "Country"      :["country",str],
  "segment"      :["segment",str],
  "producer"     :["producer",str],
  "brand"        :["brand",str],
  "sub_brand"    :["sub_brand",str],
  # Campos Dict
  "Main_Segment" :["main_segment_dict",str],
  "Segment2"     :["segment_dict",str],
  "Producer3"    :["producer_dict",str],
  "Brand4"       :["brand_dict",str],
}

diccionario_size={
  "size"           :["size",str],
  "container"      :["container",str],
  "Size"           :["size_dict",str],
  "Container"      :["container_dict",str],
  "Retornabilidad" :["returnability_dict",str],
  "Occasion"       :["occasion_dict",str],
}

diccionario_flavor={
  "Main_Segment" :["main_segment_dict",str],
  "Segment2"     :["segment_dict",str],
  "Producer3"    :["producer_dict",str],
  "Brand4"       :["brand_dict",str],
  # Se obtiene
  "Flavor"       :["flavor_dict",str],
}

def uniformidad_tipos_pd(df,diccionario):
    for key, value in diccionario.items():
        df.rename(columns={key: value[0]}, inplace=True)
        df[value[0]] = df[value[0]].astype(value[1])
        if value[1] == str:
          df[value[0]] = df[value[0]].apply(lambda x: x if x != 'nan' else None)
          df[value[0]] = df[value[0]].str.strip()
    return df

# COMMAND ----------

lista = azureConnection.blobs_from(dias=1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.dictionary_path,extension='xlsx')
# Archivos a procesar en la lista
filterFilesCountries=["Dic_Nielsen_GT",
                      "Dic_Nielsen_SV",
                      "Diccionario_ecuador",
                      "Dic_Nielsen_HN",
                      "Dic_Nielsen_NI",
                      "Dic_Nielsen_PERU"]
lista = [x for x in lista if any([y in x for y in filterFilesCountries])]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Diccionario MKT TAG

# COMMAND ----------

# Descargar todos los archivos de la lista y unirlos en un solo dataframe
df_dic_mktTag = pd.DataFrame()
for file in lista:
	lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sheet_name=0)
	df_dic_mktTag = pd.concat([df_dic_mktTag,uniformidad_tipos_pd(lecture,diccionario_mktTag)])
# Columnas a mayusculas
columns_upper = ["mkt_tag","mkt_tag_dict","country","include_pricepack"]
for col in columns_upper:
	df_dic_mktTag[col] = df_dic_mktTag[col].str.upper()
# Eliminar duplicados
df_dic_mktTag = df_dic_mktTag.drop_duplicates()
# extraer la fecha del nombre del archivo 'creado_interno/nielsen_dictionary/2024/06/26/Dic_Nielsen_GT.xlsx'
fecha = file[34:45]
path_almacenamiento = settings.dictionary_path + "mkt_tag/" + fecha + "mkt_tag"
print(path_almacenamiento)
azureConnection.upload_dataframe(df_dic_mktTag,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Diccionario Segment

# COMMAND ----------

# Descargar todos los archivos de la lista y unirlos en un solo dataframe
df_dic_segment = pd.DataFrame()
for file in lista:
	lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sheet_name=1)
	df_dic_segment = pd.concat([df_dic_segment,uniformidad_tipos_pd(lecture,diccionario_segment)])

# Columnas a mayusculas
columns_upper = ["country","segment","producer","brand","sub_brand","main_segment_dict","segment_dict","producer_dict","brand_dict"]
for col in columns_upper:
	df_dic_segment[col] = df_dic_segment[col].str.upper()

# Eliminar duplicados
df_dic_segment = df_dic_segment.drop_duplicates()
# extraer la fecha del nombre del archivo 'creado_interno/nielsen_dictionary/2024/06/26/Dic_Nielsen_GT.xlsx'
fecha = file[34:45]
path_almacenamiento = settings.dictionary_path + "segment/" + fecha + "segment"
print(path_almacenamiento)
azureConnection.upload_dataframe(df_dic_segment,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Diccionario Size

# COMMAND ----------

# Descargar todos los archivos de la lista y unirlos en un solo dataframe
df_dic_size = pd.DataFrame()
for file in lista:
	lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sheet_name=2)
	df_dic_size = pd.concat([df_dic_size,uniformidad_tipos_pd(lecture,diccionario_size)])

df_dic_size = df_dic_size.drop("returnability",axis=1)
# Columnas a mayusculas
columns_upper = ["size","container","size_dict","container_dict","returnability_dict","occasion_dict"]
for col in columns_upper:
	df_dic_size[col] = df_dic_size[col].str.upper()

# Eliminar duplicados
df_dic_size = df_dic_size.drop_duplicates()
# extraer la fecha del nombre del archivo 'creado_interno/nielsen_dictionary/2024/06/26/Dic_Nielsen_GT.xlsx'
fecha = file[34:45]
path_almacenamiento = settings.dictionary_path + "size/" + fecha + "size"
print(path_almacenamiento)
azureConnection.upload_dataframe(df_dic_size,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Diccionario Flavor

# COMMAND ----------

# Descargar todos los archivos de la lista y unirlos en un solo dataframe
df_dic_flavor = pd.DataFrame()
for file in lista:
	lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sheet_name=3)
	df_dic_flavor = pd.concat([df_dic_flavor,uniformidad_tipos_pd(lecture,diccionario_flavor)])

# Columnas a mayusculas
columns_upper = ["main_segment_dict","segment_dict","producer_dict","brand_dict","flavor_dict"]
for col in columns_upper:
	df_dic_flavor[col] = df_dic_flavor[col].str.upper()

# Eliminar duplicados
df_dic_flavor = df_dic_flavor.drop_duplicates()
# extraer la fecha del nombre del archivo 'creado_interno/nielsen_dictionary/2024/06/26/Dic_Nielsen_GT.xlsx'
fecha = file[34:45]
path_almacenamiento = settings.dictionary_path + "flavor/" + fecha + "flavor"
print(path_almacenamiento)
azureConnection.upload_dataframe(df_dic_flavor,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de actualización de diccionarios Nielsen a zona de procesados', ignore=False)
