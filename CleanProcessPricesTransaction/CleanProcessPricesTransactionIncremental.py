# Databricks notebook source
# Secrets necesarios para la instalación de librerías
token = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-TOKEN")
repo = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-REPO")
branch = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-BRANCH")

# COMMAND ----------

# Instalación de librerías necesarias
%pip install azure-storage-blob
%pip install openpyxl
%pip install pandas
%pip install fsspec
%pip install xlrd
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

# Librerías necesarias para el procedimiento
import io
import os
import time
import logging
import warnings
import numpy as np
import pandas as pd
from datetime import datetime, timedelta
from azure.storage.blob import BlobServiceClient

# COMMAND ----------

# Módulos necesarios para el procedimiento
from azureconnection import AzureConnection
from librarytools import GlobalLog

# COMMAND ----------

# Desactivar warnings
warnings.simplefilter("ignore")

# COMMAND ----------

# Clase Settings con las configuraciones del procedimiento
class Settings():
    ENV_MODE = "kvBelivDataProd" # dbutils.widgets.get("ENV_MODE")
    DLBELIVDATA_NAME = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-NAME")
    DLBELIVDATA_KEY_CONNECTION = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-KEY-CONNECTION")
    DLBELIVDATA_CONNECTION = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-CONNECTION")
    CRUDOS_CONTAINER_NAME = os.environ.get("CRUDOS_CONTAINER_NAME")
    PROCESADOS_CONTAINER_NAME = os.environ.get("PROCESADOS_CONTAINER_NAME")
    LOG_CONTAINER = os.environ.get("LOG_CONTAINER")
    LOG_FILE = os.environ.get("LOG_FILE")
    path = "SAP/SAP_ECC/A305/"

# COMMAND ----------

# Instancia de las configuraciones del procedimiento
settings = Settings()

# COMMAND ----------

# Instancia del GlobalLog para los logs del procedimiento
global_log = GlobalLog(
    filename="SAP_Transacción_Precios",
    fuente="SAP Transacción Precios",
    dl_connection=settings.DLBELIVDATA_CONNECTION,
    log_container=settings.LOG_CONTAINER,
    log_file=settings.LOG_FILE,
    zona="zona-procesados",
    origen="zona-crudos",
)

# COMMAND ----------

# Log del inicio del procesamiento de la data de la Transacción de Precios de SAP
global_log.info("Inicio del procesamiento de la Transacción de Precios de SAP Incremental", ignore=False)

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
	azure_connection = AzureConnection(settings.DLBELIVDATA_CONNECTION)
	azure_connection.connect()
except Exception as e:
	global_log.error(msg=f"Error intentando conectar con Azure: {e}", optExcInfo=True)

# COMMAND ----------

# Días a buscar para cada tabla de SAP en zona de crudos
days = 5

# COMMAND ----------

# Obtención de archivos de la tabla A305
files = azure_connection.blobs_from(
    dias=days,
    container=settings.CRUDOS_CONTAINER_NAME,
    basePath=settings.path,
    extension="parquet",
)

# COMMAND ----------

# Obtención del archivo necesario de la tabla A305
if (len(files) >= 1):
    files = files[-1]

# COMMAND ----------

# Lectura del archivo encontrado y almacenamiento como dataframe
if (files):
    df = azure_connection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME, path=files)

# COMMAND ----------

# Función para limpiar las columnas del dataframe
def clean_df(df, columns_to_drop=[], columns_to_keep=[], rename_mapping=dict()):

    # Columnas a eliminar del dataframe
    if (columns_to_drop):
        df = df.drop(columns_to_drop, axis=1)

    # Columnas a conservar del dataframe
    if (columns_to_keep):
        df = df[columns_to_keep]

    # # Las columnas se pasan a minúsculas
    # df.columns = [column.lower() for column in df.columns]

    # Mapeo a realizar de los nombres de las columnas
    if (rename_mapping):

        # Iteración sobre las columnas del dataframe
        for column in df.columns.to_list():

            # Cambio del nombre de cada columna y casteo del tipo necesario
            try:
                new_column_name = rename_mapping[column][0]
                df.rename(columns={column: new_column_name}, inplace=True)
                df[new_column_name] = df[new_column_name].astype(rename_mapping[column][1])
            except Exception as e:
                print(f"Error en limpieza de la columna {column}. Descripción del error: {e}")

    # Retorno del dataframe limpio
    return df

# COMMAND ----------

# Lista de columnas innecesarias para la transacción en la tabla A305
a_305_columns_to_drop = ["MANDT", "KAPPL", "KFRST", "KBSTAT"]

# COMMAND ----------

# Mapeo de las columnas de la tabla A305
a_305_column_mapping = {
    "kschl": ["condition_type", str],
    "vkorg": ["sales_organization", str],
    "vtweg": ["distribution_channel", str],
    "kunnr": ["customer_number", str],
    "matnr": ["material_number", str],
    "datbi": ["validity_end_date", str],
    "datab": ["validity_start_date", str],
    "knumh": ["condition_record_number", str],
}

# COMMAND ----------

# Limpieza de la tabla A305
if (files):
    df = clean_df(df, columns_to_drop=a_305_columns_to_drop)
    print(df.columns)

# COMMAND ----------

# Función que formatea las fechas de SAP
def format_date(date):
    year, month, day = date[:4], date[4:6], date[6:]
    if (int(year) > 2099): year = "2099"
    formatted_date = f"{day}/{month}/{year}"
    return formatted_date

# COMMAND ----------

# Formateo de las columnas de tipo date de la tabla A305
if (files):
    df["validity_end_date"] = df["validity_end_date"].apply(lambda item: pd.to_datetime(format_date(item), format="%Y-%m-%d"))
    df["validity_start_date"] = df["validity_start_date"].apply(lambda item: pd.to_datetime(format_date(item), format="%Y-%m-%d"))

# COMMAND ----------

# Verificación del dataframe a subir
if (files):

    # Subida del dataframe a zona de procesados
    df = df.replace("", None)
    df = df.replace("nan", None)
    azure_connection.upload_dataframe(df, files.split(".")[0], settings.PROCESADOS_CONTAINER_NAME)
    print(f"El archivo {files} se subió correctamente a zona de procesados")

# COMMAND ----------

# Log del fin del procesamiento de la data de la Transacción de Precios de SAP
global_log.info("Fin del procesamiento de la Transacción de Precios de SAP Incremental", ignore=False)
