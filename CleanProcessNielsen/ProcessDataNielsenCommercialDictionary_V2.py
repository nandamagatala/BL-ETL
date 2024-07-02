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

from pyspark.sql.types import StructType, StructField, StringType, FloatType, DateType, LongType
from pyspark.sql.functions import lit, year, to_date, regexp_replace,col,when
from pyspark.sql.dataframe import DataFrame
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
    # STORAGE CLOUD
    DLBELIVDATA_NAME           = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-NAME')
    DLBELIVDATA_KEY_CONNECTION = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-KEY-CONNECTION')
    DLBELIVDATA_CONNECTION     = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
    LOG_FILE      = os.environ.get('LOG_FILE')
    # RUTAS DISTRIBUIDORES
    dictionary_path = "creado_interno/nielsen_dictionary_v2/"

settings = Settings()

GLOBALLOG = GlobalLog(filename="No CBC Diccionarios",
                      fuente='Actualización de diccionarios No CBC',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de actualización de diccionarios No CBC a zona de procesados', ignore=True)

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

diccionario_mktTag={
  "mkt_tag"            :["mkt_tag",str],
  "Region"             :["region",str],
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
    return df

# COMMAND ----------

lista = azureConnection.blobs_from(dias=2,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.dictionary_path,extension='xlsx')
file = lista[0]

# COMMAND ----------

file

# COMMAND ----------

# MAGIC %md
# MAGIC ## Diccionario MKT TAG

# COMMAND ----------

lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sheet_name=0)
df_dic_mktTag = uniformidad_tipos_pd(lecture,diccionario_mktTag)
path_almacenamiento = settings.dictionary_path + "mkt_tag/" + file.replace(settings.dictionary_path,"").replace("nielsen_dictionary_v2.xlsx","mkt_tag")
azureConnection.upload_dataframe(df_dic_mktTag,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Diccionario Segment

# COMMAND ----------

lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sheet_name=1)
df_dic_segment = uniformidad_tipos_pd(lecture,diccionario_segment)
path_almacenamiento = settings.dictionary_path + "segment/" + file.replace(settings.dictionary_path,"").replace("nielsen_dictionary_v2.xlsx","segment")
azureConnection.upload_dataframe(df_dic_segment,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Diccionario Size

# COMMAND ----------

lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sheet_name=2)
df_dic_size = uniformidad_tipos_pd(lecture,diccionario_size)
df_dic_size = df_dic_size.drop("returnability",axis=1)
path_almacenamiento = settings.dictionary_path + "size/" + file.replace(settings.dictionary_path,"").replace("nielsen_dictionary_v2.xlsx","size")
azureConnection.upload_dataframe(df_dic_size,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Diccionario Flavor

# COMMAND ----------

lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sheet_name=3)
df_dic_flavor = uniformidad_tipos_pd(lecture,diccionario_flavor)
path_almacenamiento = settings.dictionary_path + "flavor/" + file.replace(settings.dictionary_path,"").replace("nielsen_dictionary_v2.xlsx","flavor")
azureConnection.upload_dataframe(df_dic_flavor,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de actualización de diccionarios No CBC a zona de procesados', ignore=True)
