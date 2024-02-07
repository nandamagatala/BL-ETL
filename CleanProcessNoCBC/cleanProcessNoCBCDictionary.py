# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install fsspec
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import os
import sys
import fsspec
import pandas as pd

from typing import Dict, Any, Optional
from datetime import datetime
from datetime import date
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, regexp_replace,col,when
from pyspark.sql.types import StructType, StructField, StringType, FloatType, DateType, LongType
from librarytools import GlobalLog
from azureconnection import AzureConnection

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
	"sku"						:["internal_sku",str],
	"codigo_sku_externo"		:["external_sku",str], #sku
	"distribuidor"				:["external_distributor",str],
	"descripcion_sku_externo"	:["external_sku_description",str], #sku_description
	"descripcion_sku"			:["internal_sku_description",str],
	"categoria"					:["internal_category",str],
	"marca"						:["internal_brand",str],
	"tamano_ml"					:["internal_ml_per_unit",str],
	"empaque"					:["internal_package",str],
	"sabor"						:["internal_flavor",str],
	"unidades_caja"				:["internal_units_per_box",float],
	"relacion"					:["relation",float]
}

diccionario_clientes={
	"sku"						:["internal_sku",str],
	"codigo_sku_externo"		:["external_sku",str], #sku
	"distribuidor"				:["external_distributor",str],
	"descripcion_sku_externo"	:["external_sku_description",str], #sku_description
	"descripcion_sku"			:["internal_sku_description",str],
	"categoria"					:["internal_category",str],
	"marca"						:["internal_brand",str],
	"tamano_ml"					:["internal_ml_per_unit",str],
	"empaque"					:["internal_package",str],
	"sabor"						:["internal_flavor",str],
	"unidades_caja"				:["internal_units_per_box",float],
	"relacion"					:["relation",float]
}

diccionario_china={
	"First item_product_attributes"	:["sku_description",str],
	"Quantity":["quantity",int],
	"Combo name":["combo_name",str]
	
}

# COMMAND ----------

class No_CBC:
    def limpieza_personalizada(self,columna,nombre_columna):
        try:
            columna=columna.astype(str).str.strip()
            if nombre_columna=='ml_per_unit':
                columna=columna.astype(str).str.strip()
                columna=columna.replace('ml','',regex=True)
                columna=columna.replace('Ml','',regex=True)
                columna=columna.replace('ML','',regex=True)
                columna=columna.replace('ML','',regex=True)
                columna=columna.replace('LT','',regex=True)
                columna=columna.astype(str).str.strip()
                columna=columna.astype(int)
            if nombre_columna=="internal_units_per_box":
                columna=columna.replace('', np.nan)
                columna=columna.fillna(0)
            return columna
        except Exception as e:
            print('error',e)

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
                        file[j]=file[j].str.upper().str.strip()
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
diccionario,path_almacenamiento = main(filename,diccionario_clientes)
#diccionario = diccionario.rename(columns={'external_sku':'sku','external_sku_description':'sku_description'})
azureConnection.upload_dataframe(diccionario,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Diccionario de clientes

# COMMAND ----------

filename="diccionario_clientes.xlsx"
diccionario,path_almacenamiento = main(filename,diccionario_sku)
azureConnection.upload_dataframe(diccionario,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ###Diccionario China Sales
# MAGIC

# COMMAND ----------

filename="diccionario_china.xlsx"
diccionario,path_almacenamiento = main(filename,diccionario_china)
actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
diccionario['ingest_date'] = pd.to_datetime(actual_date)
diccionario['year'] = int(pd.to_datetime(actual_date).year)
azureConnection.upload_dataframe(diccionario,path_almacenamiento,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------


