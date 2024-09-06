# Databricks notebook source
# Ambiente de ejecución del notebook
ENV_MODE = "kvBelivDataProd" # dbutils.widgets.get("ENV_MODE")

# COMMAND ----------

# Secrets necesarios para la instalación de librerías
token = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-TOKEN")
repo = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-REPO")
branch = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-BRANCH")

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
    filename="Lif_Wordpress_Products_Catalog",
    fuente="Lif Wordpress Products Catalog",
    dl_connection=dl_connection,
    log_container=log_container,
    log_file=log_file,
    zona="zona-procesados",
    origen="zona-crudos",
)

# COMMAND ----------

# Log del inicio del procesamiento de la data de Lif Wordpress Products Catalog
global_log.info("Inicio del procesamiento de Lif Wordpress Products Catalog", ignore=False)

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

# Tablas necesarias para la creación del catálogo de productos
products_catalog_tables = [
    "wp_posts",
    "wp_postmeta",
    "wp_terms",
    "wp_term_taxonomy",
    "wp_term_relationships",
]

# COMMAND ----------

# Paths de las tablas para el catálogo de clientes
products_catalog_table_paths = list(filter(lambda file: file.split("/")[-1].split(".")[0] in products_catalog_tables, files))

# COMMAND ----------

# Bandera para detectar si hay archivos nuevos para actualizar el catálogo de productos
new_files = (len(products_catalog_table_paths) > 0)

# COMMAND ----------

# Instancia de los paths a las tablas en zona de crudos
wp_posts_path, wp_postmeta_path, wp_terms_path, wp_term_taxonomy_path, wp_term_relationships_path = "", "", "", "", ""

# COMMAND ----------

# Paths a las tablas necesarias
for table_path in products_catalog_table_paths:
    table_path_name = table_path.split("/")[-1].split(".")[0]
    if (table_path_name == "wp_posts"):
        wp_posts_path = table_path
    elif (table_path_name == "wp_postmeta"):
        wp_postmeta_path = table_path
    elif (table_path_name == "wp_terms"):
        wp_terms_path = table_path
    elif (table_path_name == "wp_term_taxonomy"):
        wp_term_taxonomy_path = table_path
    elif (table_path_name == "wp_term_relationships"):
        wp_term_relationships_path = table_path

# COMMAND ----------

# Instancia inicial de los dataframes a utilizar
posts, postmeta, terms, term_taxonomy, term_relationships = None, None, None, None, None

# COMMAND ----------

# Función para descargar un dataframe sólo si su path existe
def download_if_exists(connection, container, path):
    try:
        return connection.download_file_to_dataframe(container=container, path=path) if (path) else None
    except:
        return None

# COMMAND ----------

# Tablas necesarias para la creación del catálogo de productos
if (new_files):
    posts = download_if_exists(azure_connection, crudos_container_name, wp_posts_path)
    terms = download_if_exists(azure_connection, crudos_container_name, wp_terms_path)
    term_taxonomy = download_if_exists(azure_connection, crudos_container_name, wp_term_taxonomy_path)
    term_relationships = download_if_exists(azure_connection, crudos_container_name, wp_term_relationships_path)

# COMMAND ----------

# Celda para descargar postmeta
if (new_files and wp_postmeta_path):

    # Variables para descargar directamente postmeta
    blob_service_client = BlobServiceClient.from_connection_string(dl_connection)
    file_client = blob_service_client.get_blob_client(container=crudos_container_name, blob=wp_postmeta_path)

    # Descarga directa de postmeta
    with io.BytesIO() as bytes_io:
        downloaded_file = file_client.download_blob()
        downloaded_blob = downloaded_file.readinto(bytes_io)
        csv_file = bytes_io.getvalue().decode("utf-8")
        postmeta = pd.read_csv(io.StringIO(csv_file))

# COMMAND ----------

# Lista con los dataframes originales a utilizar
if (new_files):
    original_tables_dataframes = [posts, postmeta, terms, term_taxonomy, term_relationships]

# COMMAND ----------

# Ciclo que pasa las columnas a minúsculas
if (new_files):
    for dataframe in original_tables_dataframes:
        if (dataframe is not None):
            dataframe.columns = [column.lower() for column in list(dataframe.columns)]

# COMMAND ----------

# Limpieza de los nombres de las columnas de posts
if (posts is not None):
    posts.columns = [col.replace("post", "product") for col in posts.columns]
    columns_to_decode = ["product_title", "product_content", "product_excerpt"]
    for column_to_decode in columns_to_decode:
        posts[column_to_decode] = posts[column_to_decode].apply(lambda item: item.encode("latin1").decode("utf-8") if (type(item) == str) else item)

# COMMAND ----------

# Limpieza de los nombres de las columnas de postmeta
if (postmeta is not None):
    columns_to_decode = ["meta_value"]
    for column_to_decode in columns_to_decode:
        try:
            postmeta[column_to_decode] = postmeta[column_to_decode].apply(lambda item: item.encode("latin1").decode("utf-8") if (type(item) == str) else item)
        except:
            continue

# COMMAND ----------

# Limpieza de los nombres de las columnas de terms
if (terms is not None):
    columns_to_decode = ["name"]
    for column_to_decode in columns_to_decode:
        terms[column_to_decode] = terms[column_to_decode].apply(lambda item: item.encode("latin1").decode("utf-8") if (type(item) == str) else item)

# COMMAND ----------

# Paths a almacenar
if (new_files):
    paths = [path.split(".")[0] for path in products_catalog_table_paths]

# COMMAND ----------

# Almacenamiento de cada tabla en zona de procesados
if (new_files):
    for path in paths:
        if (path.endswith("posts")):
            new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_posts"
            azure_connection.upload_dataframe(posts, new_df_path, procesados_container_name)
        elif (path.endswith("postmeta")):
            new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_postmeta"
            azure_connection.upload_dataframe(postmeta, new_df_path, procesados_container_name)
        elif (path.endswith("terms")):
            new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_terms"
            azure_connection.upload_dataframe(terms, new_df_path, procesados_container_name)
        elif (path.endswith("term_taxonomy")):
            new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_term_taxonomy"
            azure_connection.upload_dataframe(term_taxonomy, new_df_path, procesados_container_name)
        elif (path.endswith("term_relationships")):
            new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_term_relationships"
            azure_connection.upload_dataframe(term_relationships, new_df_path, procesados_container_name)

# COMMAND ----------

# Log del fin del procesamiento de la data de Lif Wordpress Products Catalog
global_log.info("Fin del procesamiento de Lif Wordpress Products Catalog", ignore=False)
