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

# Desactivar warnings e impresión de datasets máximos de pandas
warnings.simplefilter("ignore")
pd.set_option("display.max_columns", None)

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
    dichter = "dichter/"

# COMMAND ----------

# Instancia de las configuraciones del procedimiento
settings = Settings()

# COMMAND ----------

# Instancia del GlobalLog para los logs del procedimiento
global_log = GlobalLog(
    filename="Dichter",
    fuente="Dichter",
    dl_connection=settings.DLBELIVDATA_CONNECTION,
    log_container=settings.LOG_CONTAINER,
    log_file=settings.LOG_FILE,
    zona="zona-procesados",
    origen="zona-crudos",
)

# COMMAND ----------

# Log del inicio del procesamiento de la data de Dichter
global_log.info("Inicio del procesamiento de Dichter", ignore=False)

# COMMAND ----------

# Diccionario de Dichter, donde la llave es el nombre de la columna y el valor es una lista con el renombrado y el tipo de dato
diccionario_dichter = {
    "año": ["year", int],
    "mes": ["month_name", str],
    "añomes": ["date", str],
    "pos": ["pos", str],
    "idpos": ["id_pos", float],
    "trimestre": ["quarter", str],
    "número mes": ["month", int],
    "supercategoría": ["super_category", str],
    "supercategoría 2": ["super_category_2", str],
    "categoría": ["category", str],
    "categoría 2": ["category_2", str],
    "subcategoría": ["sub_category", str],
    "subcategoría 2": ["sub_category_2", str],
    "segmento": ["segment", str],
    "segmento 2": ["segment_2", str],
    "segmento precio": ["segment_price", str],
    "empaque": ["packaging", str],
    "empaque 2": ["packaging_2", str],
    "presentación": ["presentation", str],
    "presentación 2": ["presentation_2", str],
    "variedad": ["variety", str],
    "variedad 2": ["variety_2", str],
    "aroma sabor": ["aroma_flavor", str],
    "aroma sabor 2": ["aroma_flavor_2", str],
    "contenido": ["content", str],
    "rangos": ["ranges", str],
    "sku": ["sku_description", str],
    "skuh": ["sku_description_h", str],
    "upc": ["upc", str],
    "upch": ["upch", str],
    "fabricante": ["manufacturer", str],
    "fabricante 2": ["manufacturer_2", str],
    "distribuidor": ["distributor", str],
    "marca": ["brand", str],
    "marca 2": ["brand_2", str],
    "submarca": ["sub_brand", str],
    "cadena": ["chain", str],
    "cadena 2": ["chain_2", str],
    "país": ["country", str],
    "holding": ["holding", str],
    "zona unificada": ["unified_zone", str],
    "provincia / departamento": ["province_department", str],
    "formato": ["format", str],
    "punto de venta": ["point_of_sale", str],
    "dólares": ["dollars", float],
    "moneda local": ["local_currency", float],
    "factor": ["factor", int],
    "un. estándar": ["standard_units", float],
    "un. originales": ["original_units", float],
    "tipo venta": ["sales_type", str],
    "hectolitros": ["hectoliters", float],
}

# COMMAND ----------

# Función que renombra las columnas del dataframe
def rename_dataframe_columns(df):

    # Limpieza de los nombres de las columnas
    df.columns = df.columns.str.lower().str.strip().str.replace("\xa0", " ")

    # Conversión de la columna a str para poder reemplazar
    if ("conversión" in df.columns.to_list()):
        df["conversion"] = df["conversión"].astype(str)
        df["conversion"] = df["conversión"].apply(lambda item: str(item).replace(",", "."))

    # Iteración sobre las columnas del dataframe
    for column in df.columns.to_list():

        # Cambio del nombre de cada columna y casteo del tipo necesario
        try:
            new_column_name = diccionario_dichter[column][0]
            df.rename(columns={column: new_column_name}, inplace=True)
            df[new_column_name] = df[new_column_name].astype(diccionario_dichter[column][1])
        except Exception as e:
            print(f"Error en limpieza de la columna {column}. Descripción del error: {e}")

    # Retorno del dataframe con las columnas renombradas
    return df

# COMMAND ----------

# Función para calcular los litros de cada fila
def calculate_lts(row):

    # Si unit_measure es null, se retorna cero
    if (pd.isna(row["unit_measure"])):
        return 0

    # Si unit_measure es una unidad, se calculan los litros
    elif (row["unit_measure"] in ["Ml", "Gr"]):
        return row["content_value"] / 1000 * row["original_units"]

    # En cualquier otro caso se retorna el contenido de la fila
    else:
        return row["content_value"]

# COMMAND ----------

# Función para calcular los mililitros de cada fila
def calculate_ml(row):

    # Si se tienen los valores necesarios, se calculan los mililitros
    if (pd.notna(row["lts"]) and row["original_units"] != 0 and row["factor"] != 0):
        return (row["lts"] / row["original_units"] / row["factor"]) * 1000

    # En cualquier otro caso se retorna cero
    else:
        return 0

# COMMAND ----------

# Función para realizar cálculos de nuevas columnas para el dataframe
def calculate_lts_and_ml(df):

    # Columnas del dataframe
    df_columns = list(df.columns)

    # Renombrado de la columna a original_units
    if ("unidades originales" in df_columns):
        df["original_units"] = df["unidades originales"].apply(lambda item: item)
        df = df.drop("unidades originales", axis=1)

    # Separación de content en content_value y unit_measure
    contenido = df["content"].str.split(" ", n=1, expand=True)
    df["content_value"] = contenido[0]
    df["unit_measure"] = contenido[1]

    # Reemplazo de valores "Otros" de content a cero
    df["content_value"] = df["content_value"].replace("Otros", 0)
    df["content_value"] = df["content_value"].astype(float)

    # Cálculo de las columnas lts y ml
    df["lts"] = df.apply(calculate_lts, axis=1)
    df["ml"] = df.apply(calculate_ml, axis=1)

    # Cálculo de fechas
    df["date"] = pd.to_datetime(df["date"], format="%Y%m", errors="coerce")
    df["year"] = df["date"].dt.year
    df["month"] = df["date"].dt.month

    # Retorno del dataframe con las nuevas columnas calculadas
    return df

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
	azure_connection = AzureConnection(settings.DLBELIVDATA_CONNECTION)
	azure_connection.connect()
except Exception as e:
	global_log.error(msg=f"Error intentando conectar con Azure: {e}", optExcInfo=True)

# COMMAND ----------

# Días y archivos obtenidos de la zona de crudos
days = 7
files = azure_connection.blobs_from(
    dias=days,
    container=settings.CRUDOS_CONTAINER_NAME,
    basePath=settings.dichter,
    extension="csv",
)

# COMMAND ----------

# Iteración sobre todos los archivos obtenidos
for file in files:

    # Impresión del archivo que se está procesando
    print(f"-> Procesando el archivo: {file}")

    # Descarga del archivo en formato de dataframe
    read_dataframe = azure_connection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME, path=file)

    # Renombre y limpieza de los nombres de las columnas
    read_dataframe.columns = read_dataframe.columns.str.lower().str.replace("[", "")
    read_dataframe.columns = read_dataframe.columns.str.lower().str.replace("]", "")
    read_dataframe = rename_dataframe_columns(read_dataframe)

    # Lista con las columnas a eliminar
    columns_to_drop = [
        "chain_2",
        "category_2",
        "packaging_2",
        "month_name",
        "presentation_2",
        "ranges",
        "segment_2",
        "aroma_flavor_2",
        "sub_category_2",
        "super_category_2",
        "manufacturer_2",
        "brand_2",
        "quarter",
        "variety_2",
    ]

    # Eliminación de columnas innecesarias
    for column_to_drop in columns_to_drop:
        read_dataframe.drop(columns=[column_to_drop], inplace=True, errors="ignore")

    # Cálculo de columnas y eliminación de valores "nan"
    df = calculate_lts_and_ml(read_dataframe)
    df = df.replace("nan", None)

    # Subida del archivo limpio y listo para la zona de procesados
    azure_connection.upload_dataframe(df, file.split(".")[0], settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# Log del fin del procesamiento de la data de Dichter
global_log.info("Fin del procesamiento de Dichter", ignore=False)
