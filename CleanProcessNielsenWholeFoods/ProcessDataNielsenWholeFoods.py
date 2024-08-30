# Databricks notebook source
token = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-TOKEN")
repo = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-REPO")
branch = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-BRANCH")

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install azure-storage-file-datalake
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import os
import sys
import pandas as pd

from typing import Dict, Any, Optional
from datetime import datetime
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, when, max
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, DateType, LongType
from librarytools import GlobalLog
from azureconnection import AzureConnection

from azure.storage.blob import BlobServiceClient

# COMMAND ----------

ENV_MODE = dbutils.widgets.get("ENV_MODE")
dl_connection = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-CONNECTION")
crudos_container_name = os.environ.get("CRUDOS_CONTAINER_NAME")
procesados_container_name = os.environ.get("PROCESADOS_CONTAINER_NAME")

# COMMAND ----------

azure_connection = AzureConnection(dl_connection)
azure_connection.connect()

# COMMAND ----------

days = 7
file_list = azure_connection.blobs_from(
    dias=days,
    container=crudos_container_name,
    basePath="nielsen/wholefoods_us/",
    extension="xlsx",
)

# COMMAND ----------

# Función para limpiar y formatear los nombres de las columnas
def clean_column_name(column):
    column = column.lower()  # Convertir a minúsculas
    column = column.replace(" ", "_")  # Reemplazar espacios por guiones bajos
    column = column.replace("-", "_")  # Reemplazar guiones por guiones bajos
    column = column.replace("/", "_")  # Reemplazar barras por guiones bajos
    column = column.replace("%", "pct")  # Reemplazar % por pct
    column = column.replace("$", "dollar")  # Reemplazar $ por dollar
    column = column.replace("&", "and")  # Reemplazar & por and
    column = column.replace("(", "")  # Eliminar paréntesis
    column = column.replace(")", "")  # Eliminar paréntesis
    column = column.replace(":", "")  # Eliminar dos puntos
    column = column.replace("#", "number")  # Reemplazar # por number
    column = column.replace("'", "")  # Eliminar comillas
    return column

# COMMAND ----------

# Definir la función para calcular report_date
def calculate_report_date(date):

    # Si la fecha es de la segunda quincena, retornar el primer día del mes
    if (date.day > 15):
        return pd.Timestamp(date.year, date.month, 1)

    # Si la fecha es de la primera quincena, retornar el primer día del mes pasado
    else:
        if (date.month == 1):
            return pd.Timestamp((date.year - 1), 12, 1)
        else:
            return pd.Timestamp(date.year, (date.month - 1), 1)

# COMMAND ----------

# Iteración sobre los archivos encontrados
for file in file_list:

    # Identificación del archivo procesado
    print(f"Leyendo archivo {file}")

    # Descarga de los dataframes desde zona de crudos
    df = azure_connection.download_file_to_dataframe(container=crudos_container_name, path=file)

    # Renombrado de columnas
    original_columns = list(df.columns).copy()
    df.columns = [clean_column_name(column) for column in original_columns]

    # Columnas extra a agregar sobre fechas y períodos de tiempo
    df["period_ending"] = df["periods"].apply(lambda item: item.split(" ")[-1]) # La fecha es la última parte del string
    df["period_ending"] = pd.to_datetime(df["period_ending"], format="%m/%d/%y")
    df["report_date"] = df["period_ending"].apply(calculate_report_date)
    df["weeks"] = df["periods"].apply(lambda item: item.split(" ")[3]) # El índice 3 es la cantidad de semanas
    df["time_period"] = "MONTH"

    # Limpieza de posibles valores nulos en formato string
    df = df.applymap(lambda x: None if pd.isna(x) else x)
    for value in ["nan", "NaN", "None", "null"]:
        df = df.replace(value, None)

    # Carga de archivos a zona de procesados
    azure_connection.upload_dataframe(df, file.split(".")[0], procesados_container_name)

