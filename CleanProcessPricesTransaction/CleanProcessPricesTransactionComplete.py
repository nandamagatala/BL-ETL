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
    a_305_path = "SAP/SAP_ECC/A305/"
    konp_path = "SAP/SAP_ECC/KONP/"
    makt_path = "SAP/SAP_ECC/MAKT/"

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
global_log.info("Inicio del procesamiento de la Transacción de Precios de SAP", ignore=False)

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
a_305 = azure_connection.blobs_from(
    dias=days,
    container=settings.CRUDOS_CONTAINER_NAME,
    basePath=settings.a_305_path,
    extension="parquet",
)

# COMMAND ----------

# Obtención de archivos de la tabla KONP
konp = azure_connection.blobs_from(
    dias=days,
    container=settings.CRUDOS_CONTAINER_NAME,
    basePath=settings.konp_path,
    extension="parquet",
)

# COMMAND ----------

# Obtención de archivos de la tabla MAKT
makt = azure_connection.blobs_from(
    dias=days,
    container=settings.CRUDOS_CONTAINER_NAME,
    basePath=settings.makt_path,
    extension="parquet",
)

# COMMAND ----------

# Obtención del archivo necesario de la tabla A305
if (len(a_305) >= 1):
    a_305 = list(filter(lambda item: not item.endswith("_inc.parquet"), a_305))
    a_305 = a_305[-1]

# Obtención del archivo necesario de la tabla KONP
if (len(konp) >= 1):
    konp = konp[-1]

# Obtención del archivo necesario de la tabla MAKT
if (len(makt) >= 1):
    makt = makt[-1]

# COMMAND ----------

# Lectura de los archivos encontrados y almacenamiento como dataframes
if (a_305 and konp and makt):
    a_305_df = azure_connection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME, path=a_305)
    konp_df = azure_connection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME, path=konp)
    makt_df = azure_connection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME, path=makt)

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
if (a_305):
    a_305_df = clean_df(a_305_df, columns_to_drop=a_305_columns_to_drop)
    print(a_305_df.columns)

# COMMAND ----------

# Lista de columnas innecesarias para la transacción en la tabla KONP
konp_columns_to_keep = ["KNUMH", "KSCHL", "KONWA", "KMEIN", "KRECH", "LOEVM_KO", "VALTG", "KBETR", "KPEIN", "ZTERM", "VALDT"]

# COMMAND ----------

# Mapeo de las columnas de la tabla KONP
konp_column_mapping = {
    "knumh": ["condition_record_number", str],
    "kschl": ["condition_class", str],
    "konwa": ["rate_unit", str],
    "kmein": ["condition_unit", str],
    "krech": ["calculation_type", str],
    "loevm_ko": ["deletion_indicator", str],
    "valtg": ["additional_value_days", str],
    "kbetr": ["rate", float],
    "kpein": ["condition_pricing_unit", float],
    "zterm": ["terms_of_payment_key", str],
    "valdt": ["fixed_value_date", str],
}

# COMMAND ----------

# Limpieza de la tabla KONP
if (konp):
    konp_df = clean_df(konp_df, columns_to_keep=konp_columns_to_keep)
    print(konp_df.columns)

# COMMAND ----------

# Lista de columnas innecesarias para la transacción en la tabla MAKT
makt_columns_to_drop = ["MANDT", "MAKTG"]

# COMMAND ----------

# Mapeo de las columnas de la tabla MAKT
makt_column_mapping = {
    "matnr": ["material_number", str],
    "spras": ["language_key", str],
    "maktx": ["material_description", str],
}

# COMMAND ----------

# Limpieza de la tabla MAKT
if (makt):
    makt_df = clean_df(makt_df, columns_to_drop=makt_columns_to_drop)
    print(makt_df.columns)

# COMMAND ----------

# Función que formatea las fechas de SAP
def format_date(date):
    year, month, day = date[:4], date[4:6], date[6:]
    if (int(year) > 2099): year = "2099"
    formatted_date = f"{day}/{month}/{year}"
    return formatted_date

# COMMAND ----------

# Formateo de las columnas de tipo date de la tabla A305
if (a_305):
    a_305_df["DATBI"] = a_305_df["DATBI"].apply(lambda item: pd.to_datetime(format_date(item)))
    a_305_df["DATAB"] = a_305_df["DATAB"].apply(lambda item: pd.to_datetime(format_date(item)))

# COMMAND ----------

# Verificación de los dataframes a subir
if (a_305 and konp and makt):

    # Lista de paths y dataframes a subir a zona de procesados
    paths = [a_305, konp, makt]
    dataframes = [a_305_df, konp_df, makt_df]

    # Subida de los dataframes a zona de procesados
    for path, dataframe in zip(paths, dataframes):
        dataframe = dataframe.replace("", None)
        dataframe = dataframe.replace("nan", None)
        azure_connection.upload_dataframe(dataframe, path.split(".")[0], settings.PROCESADOS_CONTAINER_NAME)
        print(f"El archivo {path} se subió correctamente a zona de procesados")

# COMMAND ----------

# Log del fin del procesamiento de la data de la Transacción de Precios de SAP
global_log.info("Fin del procesamiento de la Transacción de Precios de SAP", ignore=False)
