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

# Ambiente de ejecución del notebook
ENV_MODE = "kvBelivDataProd" # dbutils.widgets.get("ENV_MODE")

# COMMAND ----------

# Credenciales del datalake
dl_name = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-NAME")
dl_key_connection = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-KEY-CONNECTION")
dl_connection = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-CONNECTION")

# COMMAND ----------

# Variables de entorno obtenidas del cluster
crudos_container_name = os.environ.get("CRUDOS_CONTAINER_NAME")
procesados_container_name = os.environ.get("PROCESADOS_CONTAINER_NAME")
log_container = os.environ.get("LOG_CONTAINER")
log_file = os.environ.get("LOG_FILE")
lif_wordpress = "lif/wordpress_ecommerce/"

# COMMAND ----------

# Instancia del GlobalLog para los logs del procedimiento
global_log = GlobalLog(
    filename="Lif_Wordpress_Clients_Catalog",
    fuente="Lif Wordpress Clients Catalog",
    dl_connection=dl_connection,
    log_container=log_container,
    log_file=log_file,
    zona="zona-procesados",
    origen="zona-crudos",
)

# COMMAND ----------

# Log del inicio del procesamiento de la data de Lif Wordpress Clients Catalog
global_log.info("Inicio del procesamiento de Lif Wordpress Clients Catalog", ignore=False)

# COMMAND ----------

# Tablas necesarias para la creación del catálogo de clientes
orders_catalog_tables = [
    "wp_wc_order_stats",
    "wp_wc_order_product_lookup",
    "wp_wc_product_meta_lookup",
]

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
    azure_connection = AzureConnection(dl_connection)
    azure_connection.connect()
except Exception as e:
    global_log.error(msg=f"Error intentando conectar con Azure: {e}", optExcInfo=True)

# COMMAND ----------

# Días a buscar en el data lake
days = 1

# COMMAND ----------

# Obtención de archivos del data lake
files = azure_connection.blobs_from(
    dias=days,
    container=crudos_container_name,
    basePath=lif_wordpress,
    extension="csv",
)

# COMMAND ----------

files

# COMMAND ----------

# Paths de las tablas para el catálogo de clientes, filtrando los archivos que no se van a usar
orders_catalog_table_paths = list(filter(lambda file: file.split("/")[-1].split(".")[0] in orders_catalog_tables, files))

# COMMAND ----------

# Paths a las tablas necesarias
for table_path in orders_catalog_table_paths:
    table_path_name = table_path.split("/")[-1].split(".")[0]
    if (table_path_name == "wp_wc_order_stats"):
        order_stats_path = table_path
    elif (table_path_name == "wp_wc_order_product_lookup"):
        order_product_lookup_path = table_path
    elif (table_path_name == "wp_wc_product_meta_lookup"):
        product_meta_lookup_path = table_path

# COMMAND ----------

# Descargas de los dataframes para armar el catálogo
order_stats = azure_connection.download_file_to_dataframe(container=crudos_container_name, path=order_stats_path)
order_product_lookup = azure_connection.download_file_to_dataframe(container=crudos_container_name, path=order_product_lookup_path)
product_meta_lookup = azure_connection.download_file_to_dataframe(container=crudos_container_name, path=product_meta_lookup_path)

# COMMAND ----------

# Lista con los dataframes originales a utilizar
original_tables_dataframes = [order_stats, order_product_lookup, product_meta_lookup]

# COMMAND ----------

# Ciclo que pasa las columnas a minúsculas
for dataframe in original_tables_dataframes:
    dataframe.columns = [column.lower() for column in list(dataframe.columns)]

# COMMAND ----------

# Paths a almacenar
paths = [path.split(".")[0] for path in orders_catalog_table_paths]

# COMMAND ----------

# Almacenamiento de cada tabla en zona de procesados
for path in paths:
    if (path.endswith("order_stats")):
        new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_order_stats"
        azure_connection.upload_dataframe(order_stats, new_df_path, procesados_container_name)
    elif (path.endswith("order_product_lookup")):
        new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_order_product_lookup"
        azure_connection.upload_dataframe(order_product_lookup, new_df_path, procesados_container_name)
    elif (path.endswith("product_meta_lookup")):
        new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_product_meta_lookup"
        azure_connection.upload_dataframe(product_meta_lookup, new_df_path, procesados_container_name)
