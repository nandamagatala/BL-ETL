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

# Ambiente sobre el cual ejecutar el notebook
env_mode = dbutils.widgets.get("ENV_MODE")

# COMMAND ----------

# Conexión al datalake
dl_name = dbutils.secrets.get(scope=env_mode, key="DLBELIVDATA-NAME")
dl_key_connection = dbutils.secrets.get(scope=env_mode, key="DLBELIVDATA-KEY-CONNECTION")
dl_connection = dbutils.secrets.get(scope=env_mode, key="DLBELIVDATA-CONNECTION")

# COMMAND ----------

# Contenedores y archivos a utilizar para la extracción, carga y logs
in_container = os.environ.get("CRUDOS_CONTAINER_NAME")
out_container = os.environ.get("PROCESADOS_CONTAINER_NAME")
log_container = os.environ.get("LOG_CONTAINER")
log_file = os.environ.get("LOG_FILE")

# COMMAND ----------

# Path en zona de crudos a leer
iri_uk_path = "iri/uk_market_data/"

# COMMAND ----------

# Instancia del GlobalLog para los logs del procedimiento
global_log = GlobalLog(
    filename="IRI_UK_Market_Data",
    fuente="IRI UK Market Data",
    dl_connection=dl_connection,
    log_container=log_container,
    log_file=log_file,
    zona="zona-procesados",
    origen="zona-crudos",
)

# COMMAND ----------

# Log del inicio del procesamiento de la data de IRI UK Market Data
global_log.info("Inicio del procesamiento de IRI UK Market Data", ignore=False)

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
    azure_connection = AzureConnection(dl_connection)
    azure_connection.connect()
except Exception as e:
    global_log.error(msg=f"Error intentando conectar con Azure: {e}", optExcInfo=True)

# COMMAND ----------

# Días a revisar con la conexión
days = 7

# COMMAND ----------

# Lectura de los archivos a disponibilizar
paths = azure_connection.blobs_from(
    dias=days,
    container=in_container,
    basePath=iri_uk_path,
    extension="xlsx",
)

# COMMAND ----------

# Obtención del path del último archivo leído
if (len(paths) > 0):
    file_path = paths[-1]

# COMMAND ----------

# Cálculo de la fecha del reporte
report_date = "/".join(file_path.split("/")[-4:-1])

# COMMAND ----------

# Mapeo de renombre de las columnas del dataframe
column_mapping = {
    "time": ["period", str],
    "measure": ["measure", str],
    "product": ["sku_description", str],
    "market": ["market", str],
    "data value": ["sales_pounds", float],
    "category": ["category", str],
    "subcategory": ["subcategory", str],
    "brand": ["brand", str],
    "manufacturer": ["manufacturer", str],
    "sizedesc": ["size_description", str],
    "occasion": ["occasion", str],
    "segment": ["segment", str],
    "subsegment": ["subsegment", str],
    "size total": ["size_total", int],
    "packcount": ["pack_count", str],
    "locationinstore": ["location_in_store", str],
    "lunchbox": ["lunchbox", str],
    "private label": ["private_label", str],
    "flavour": ["flavour", str],
    "packtype": ["pack_type", str],
    "level": ["level", str],
    "brandtier": ["brand_tier", str],
    "superbrand": ["super_brand", str],
    "ean": ["ean", str],
}

# COMMAND ----------

# Función que renombra las columnas del dataframe
def rename_dataframe_columns(df, mapping):

    # Limpieza de los nombres de las columnas
    df.columns = df.columns.str.lower().str.strip().str.replace("\xa0", " ")

    # Iteración sobre las columnas del dataframe
    for column in df.columns.to_list():

        # Cambio del nombre de cada columna y casteo del tipo necesario
        try:
            new_column_name = mapping[column][0]
            df.rename(columns={column: new_column_name}, inplace=True)
            df[new_column_name] = df[new_column_name].astype(mapping[column][1])
        except Exception as e:
            print(f"Error en limpieza de la columna {column}. Descripción del error: {e}")

    # Obtención de la columna time_frame que indica cuanto tiempo abarca la carga de datos en la fila
    df["time_frame"] = df["period"].apply(lambda x: "YEAR" if (x.split(" ")[0] == "MAT") else "4 WEEKS")

    # Obtención de la fecha de la columna time
    df["period"] = df["period"].apply(lambda x: x.split(" ")[-1])
    df["period"] = pd.to_datetime(df["period"], format="%d/%m/%y")

    # Retorno del dataframe con las columnas renombradas
    return df

# COMMAND ----------

# Función que agrega otras columnas necesarias al dataframe
def add_dataframe_columns(df):

    # Cambio de las columnas de "measure" que dicen "Value" a "Sales Pounds"
    df["measure"] = df["measure"].apply(lambda item: item.replace("Value", "Sales Pounds"))

    # Filtramos las filas donde measure es "Sales Pounds"
    df_sales_pounds = df[df["measure"] == "Sales Pounds"].copy()

    # Para obtener los valores de volume, hacemos un pivot
    df_pivot = df.pivot_table(index=["period", "sku_description"], columns="measure", values="sales_pounds").reset_index()

    # Renombramos la columna "sales_pounds" a "sales_000_pounds" y dividimos entre 1000
    df_sales_pounds["sales_000_pounds"] = df_sales_pounds["sales_pounds"] / 1000

    # Eliminamos la columna "sales_pounds"
    df_sales_pounds.drop(columns=["sales_pounds"], inplace=True)

    # Añadimos la columna "volume_000_liters"
    df_pivot["volume_000_liters"] = df_pivot["Volume"] / 1000

    # Nos quedamos solo con las columnas necesarias
    df = df_sales_pounds.merge(df_pivot[["period", "sku_description", "volume_000_liters"]], on=["period", "sku_description"])

    # Eliminación de la columna de medida, que ya no es necesaria
    df = df.drop("measure", axis=1)

    # Cálculo de las ventas en miles por unidades
    df["sales_000_units"] = df["volume_000_liters"] / (df["size_total"] / 1_000)

    # Cálculo del precio promedio en libras esterlinas
    df["avg_price_pounds"] = np.where(df["sales_000_units"] == 0, 0, df["sales_000_pounds"] / df["sales_000_units"])

    # Fecha de creación del reporte y de ingestión de la data
    df["report_date"] = pd.to_datetime(datetime.strptime(report_date, '%Y/%m/%d'), format="%y/%m/%d")
    df["ingest_date"] = pd.to_datetime(datetime.today().strftime("%y/%m/%d"), format="%y/%m/%d")

    # Retorno del dataframe con las transformaciones finalizadas
    return df

# COMMAND ----------

# Columnas del dataframe cuyos valores deben pasar a upper
columns_to_upper = [
    "category",
    "subcategory",
    "brand",
    "manufacturer",
    "occasion",
    "segment",
    "subsegment",
    "pack_count",
    "location_in_store",
    "lunchbox",
    "private_label",
    "flavour",
    "pack_type",
    "brand_tier",
    "super_brand",
]

# COMMAND ----------

# Conversión de los valores de las columnas a mayúsculas
def upper_dataframe_columns(df, columns_to_upper):
    for column_to_upper in columns_to_upper:
        df[column_to_upper] = df[column_to_upper].apply(lambda item: item.upper())
    return df

# COMMAND ----------

# Carga del archivo encontrado como dataframe de pandas
if (len(paths) > 0):

    # Lectura del archivo desde el data lake
    df = azure_connection.download_file_to_dataframe(container=in_container, path=file_path, sheet_name="ALL SKUS")

    # Limpieza del dataframe
    df = rename_dataframe_columns(df, column_mapping)
    df = add_dataframe_columns(df)
    df = upper_dataframe_columns(df, columns_to_upper)

    # Limpieza de posibles valores nulos en formato string
    df = df.applymap(lambda x: None if (pd.isna(x)) else x)
    for value in ["nan", "NaN", "None", "null"]:
        df = df.replace(value, None)

    # Subida del archivo limpio y listo para la zona de procesados
    azure_connection.upload_dataframe(df, file_path.split(".")[0], out_container)

# COMMAND ----------

# Log del fin del procesamiento de la data de IRI UK Market Data
global_log.info("Fin del procesamiento de IRI UK Market Data", ignore=False)
