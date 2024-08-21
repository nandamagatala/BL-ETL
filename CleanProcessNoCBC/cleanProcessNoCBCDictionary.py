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
    diccionario =os.environ.get('BLOB_BASE_NO_CBC_DICCIONARIOS')

settings = Settings()

GLOBALLOG = GlobalLog(filename="No CBC Diccionarios",
                      fuente='Actualización de diccionarios No CBC',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de actualización de diccionarios No CBC a zona de procesados', ignore=False)

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

diccionario_sku={
  "sku"                :["internal_sku",str],
  "codigo_sku_externo" :["external_sku",str], #sku
  "distribuidor"       :["external_distributor",str],
  "descripcion_sku_externo" :["external_sku_description",str], #sku_description
  "descripcion_sku"    :["internal_sku_description",str],
  "categoria"          :["internal_category",str],
  "marca"              :["internal_brand",str],
  "tamano_ml"          :["internal_ml_per_unit",str],
  "empaque"            :["internal_package",str],
  "sabor"              :["internal_flavor",str],
  "unidades_caja"      :["internal_units_per_box",float],
  "relacion"           :["relation",float]
}

diccionario_clientes={
  "Distributor"  :["distributor_dict",str],
  "Company"      :["company_dict",str],
  "client_code"  :["client_code_company",int],
  "sap_name"     :["sap_name",str]
}

diccionario_divisas={
  "distributor" :["distributor_currency",str],
  "moneda"      :["currency",str]
}

diccionario_canales={
  "distributor"  :["distributor_channel",str],
  "external_client_code"  :["external_client_code_channel",str],
  "channel"      :["channel",str],
  "Region"       :["region",str]
}

diccionario_china={
	"First item_product_attributes"	:["sku_description",str],
	"Quantity"   :["quantity",int],
	"Combo name" :["combo_name",str]
	
}

# COMMAND ----------

class No_CBC:
    def funcion_limpieza(self,file,diccionario_columnas):
        try:
            try:
                for j in file.columns.to_list():
                    try:
                        new_name=diccionario_columnas[j][0]
                        file.rename(columns={j:new_name},inplace=True)
                        if diccionario_columnas[j][1]=='date':
                            file[new_name]=pd.to_datetime(file[new_name].astype(str).str[:10], format='%Y-%m-%d', errors='coerce')
                        else:
                            file[new_name]=file[new_name].astype(diccionario_columnas[j][1])
                    except Exception as e:
                        print(f"Error en limpieza de columna {j}")
                        print(f"Error {e}")
                for j in file.columns.to_list():
                    if file[j].dtype=='object':
                       
                        file[j]= file[j].str.upper().str.strip()
                        # Convertir valores 'NAN' literales a NaN
                        file[j] = file[j].replace('NAN', np.nan)
                        # Convertir todos los NaN a None
                        file[j] = file[j].apply(lambda x: x.upper().strip() if isinstance(x, str) else None)

            except Exception as e:
                print(f"Descripción de error {e}")
            file.reset_index(drop=True,inplace=True)
            return file
        except Exception as e:
            print(f"Descripción de error {e}")

# COMMAND ----------

def main(filename,esquema):
    lista = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.diccionario,extension='xlsx')
    file = [x for x in lista if filename in x][0]
    print('________   ' + file+ '   ________')
    df_entrada = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    try:
        print('Entrada shape: '+ str(df_entrada.shape))
    except:
        return None

    limpieza=No_CBC()
    df_nocbc= limpieza.funcion_limpieza(df_entrada,esquema)
    print('salida shape : '+ str(df_nocbc.shape))
    print('outputPath: '+'zona-procesados/'+ str(file.split('.')[0].replace(' ','')))
    return df_nocbc,file.split('.')[0].replace(' ','')

# COMMAND ----------

# MAGIC %md
# MAGIC ### Diccionario de SKU'S

# COMMAND ----------

filename="diccionario_ventas.xlsx"
diccionario_ventas,path_almacenamiento = main(filename,diccionario_sku)
diccionario_ventas = diccionario_ventas.rename(columns={'external_sku':'sku','external_sku_description':'sku_description'})
diccionario_ventas['internal_ml_per_unit'] = diccionario_ventas['internal_ml_per_unit'].replace({'ML':''}, regex=True)
diccionario_ventas['internal_ml_per_unit'] = diccionario_ventas['internal_ml_per_unit'].astype(float)
diccionario_ventas["internal_ml_per_unit"] = diccionario_ventas["internal_ml_per_unit"].astype("Int64")
diccionario_ventas["relation"].fillna(1,inplace=True)
diccionario_ventas['relation'] = diccionario_ventas['relation'].astype(float)
azureConnection.upload_dataframe(diccionario_ventas,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Diccionario Clientes

# COMMAND ----------

filename="diccionario_clientes.xlsx"
df_dic_clientes,path_almacenamiento = main(filename,diccionario_clientes)
df_dic_clientes = df_dic_clientes.dropna(subset=['client_code_company'])
df_dic_clientes = df_dic_clientes.drop(columns=['Unnamed: 4'])
azureConnection.upload_dataframe(df_dic_clientes,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Diccionario Divisas

# COMMAND ----------

filename="diccionario_divisas.xlsx"
df_dic_divisas,path_almacenamiento = main(filename,diccionario_divisas)
azureConnection.upload_dataframe(df_dic_divisas,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Diccionario Canales

# COMMAND ----------

filename="diccionario_canales.xlsx"
df_dic_canales,path_almacenamiento = main(filename,diccionario_canales)
df_dic_canales['distributor_channel'] = df_dic_canales['distributor_channel'].replace('IMPADOEL','IMPA DOEL')
df_dic_canales['external_client_code_channel'] = df_dic_canales['external_client_code_channel'].str.replace('-','')
df_dic_canales['external_client_code_channel'] = df_dic_canales['external_client_code_channel'].replace('',float('nan'))
df_dic_canales = df_dic_canales.dropna(subset=['external_client_code_channel'])
df_dic_canales['external_client_code_channel'] = df_dic_canales['external_client_code_channel'].astype(float)
df_dic_canales["external_client_code_channel"] = df_dic_canales["external_client_code_channel"].astype("Int64")
df_dic_canales = df_dic_canales.drop_duplicates(subset=['distributor_channel','external_client_code_channel'], keep='first')
azureConnection.upload_dataframe(df_dic_canales,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Diccionario China Sales
# MAGIC

# COMMAND ----------

filename="diccionario_china.xlsx"
diccionario,path_almacenamiento = main(filename,diccionario_china)
azureConnection.upload_dataframe(diccionario,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de actualización de diccionarios No CBC a zona de procesados', ignore=False)
