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

# Modo de ejecución del ambiente del notebook
# ENV_MODE = dbutils.widgets.get("ENV_MODE")
ENV_MODE = "kvBelivDataProd"

# COMMAND ----------

# Constantes para la conexión del data lake
dl_name = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-NAME")
dl_key_connection = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-KEY-CONNECTION")
dl_connection = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-CONNECTION")

# COMMAND ----------

# Contenedores del data lake
crudos_container_name = os.environ.get("CRUDOS_CONTAINER_NAME")
procesados_container_name = os.environ.get("PROCESADOS_CONTAINER_NAME")
log_container = os.environ.get("LOG_CONTAINER")
log_file = os.environ.get("LOG_FILE")
lif_wordpress = "lif/wordpress_ecommerce/"

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
    azure_connection = AzureConnection(dl_connection)
    azure_connection.connect()
except Exception as e:
    print(f"Error intentando conectar con Azure: {e}")
    # global_log.error(msg=f"Error intentando conectar con Azure: {e}", optExcInfo=True)

# COMMAND ----------

# Días y archivos obtenidos de la zona de crudos
days = 14
files = azure_connection.blobs_from(
    dias=days,
    container=crudos_container_name,
    basePath=lif_wordpress,
    extension="csv",
)

# COMMAND ----------

posts_dataframes_list = list()

# COMMAND ----------

# Iteración sobre los archivos encontrados
for file in files:

    # Descarga del archivo en formato de dataframe
    read_dataframe = azure_connection.download_file_to_dataframe(container=crudos_container_name, path=file)

    dataframe_name = file.split("/")[-1].split(".")[0]

    if (dataframe_name in ["wp_posts", "wp_postmeta"]):
        print("con", dataframe_name, "se hace wp_product_catalog")
        posts_dataframes_list.append(read_dataframe)

    # # Subida del archivo limpio y listo para la zona de procesados
    # azure_connection.upload_dataframe(read_dataframe, file.split(".")[0], procesados_container_name)

# COMMAND ----------

posts_dataframes_list

# COMMAND ----------

postmeta, posts = posts_dataframes_list

# COMMAND ----------

postmeta

# COMMAND ----------

posts
