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
products_catalog_tables = [
    "wp_posts",
    "wp_postmeta",
    "wp_terms",
    "wp_term_taxonomy",
    "wp_term_relationships",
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
days = 2

# COMMAND ----------

# Obtención de archivos del data lake
files = azure_connection.blobs_from(
    dias=days,
    container=crudos_container_name,
    basePath=lif_wordpress,
    extension="csv",
)

# COMMAND ----------

# Paths de las tablas para el catálogo de clientes
products_catalog_table_paths = list(filter(lambda file: file.split("/")[-1].split(".")[0] in products_catalog_tables, files))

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

# Tablas necesarias para la creación del catálogo de productos
wp_posts = azure_connection.download_file_to_dataframe(container=crudos_container_name, path=wp_posts_path)
terms = azure_connection.download_file_to_dataframe(container=crudos_container_name, path=wp_terms_path)
term_taxonomy = azure_connection.download_file_to_dataframe(container=crudos_container_name, path=wp_term_taxonomy_path)
term_relationships = azure_connection.download_file_to_dataframe(container=crudos_container_name, path=wp_term_relationships_path)

# COMMAND ----------

# Variables para descargar directamente wp_postmeta
blob_service_client = BlobServiceClient.from_connection_string(dl_connection)
file_client = blob_service_client.get_blob_client(container=crudos_container_name, blob=wp_postmeta_path)

# Descarga directa de wp_postmeta
with io.BytesIO() as bytes_io:
    downloaded_file = file_client.download_blob()
    downloaded_blob = downloaded_file.readinto(bytes_io)
    csv_file = bytes_io.getvalue().decode("utf-8")
    wp_postmeta = pd.read_csv(io.StringIO(csv_file))

# COMMAND ----------

# Lista con los dataframes originales a utilizar
original_tables_dataframes = [wp_posts, wp_postmeta, terms, term_taxonomy, term_relationships]

# COMMAND ----------

# Ciclo que pasa las columnas a minúsculas
for dataframe in original_tables_dataframes:
    dataframe.columns = [column.lower() for column in list(dataframe.columns)]

# COMMAND ----------

# Catálogo de posts uniendo posts y postmeta
wp_catalog = pd.merge(wp_posts, wp_postmeta, how="left", left_on="id", right_on="post_id")

# COMMAND ----------

# Posts que están categorizados como productos diferentes
skus = wp_catalog[wp_catalog["post_type"] == "product"]

# COMMAND ----------

# IDs para obtener diferentes SKUs
sku_ids = list(set(skus["id"]))

# COMMAND ----------

# Obtención de los SKUs encontrados
wp_id_catalog = wp_catalog[wp_catalog["id"].isin(sku_ids)]

# COMMAND ----------

# Verificación de que cada combinación de "ID" y "meta_key" sea única
unique_df = wp_id_catalog.groupby(["id", "meta_key"], as_index=False).first()

# COMMAND ----------

# Pivotar el DataFrame
pivot_df = unique_df.pivot(index="id", columns="meta_key", values="meta_value")

# COMMAND ----------

# Restablecer el índice para que "id" vuelva a ser una columna
pivot_df.reset_index(inplace=True)

# COMMAND ----------

# Unir las columnas originales que son útiles con el DataFrame pivotado
original_columns = [
    "id",
    "post_author",
    "post_date",
    "post_content",
    "post_title",
    "post_excerpt",
    "post_status",
    "post_modified",
    "post_type",
]

# COMMAND ----------

# Extraer solo las columnas originales del DataFrame
original_df = wp_id_catalog[original_columns].drop_duplicates()

# COMMAND ----------

# Unir el DataFrame original con el DataFrame pivotado
product_catalog = pd.merge(original_df, pivot_df, on="id", how="left")

# COMMAND ----------

# Columnas a conservar de wp_postmeta
pivoted_df_columns = [
    "_edit_last",
    "_price",
    "_product_attributes",
    "_sku",
    "_sold_individually",
    "_stock_status",
    "_tax_status",
    "total_sales",
]

# COMMAND ----------

# Catálogo de productos sin duplicados
product_catalog = product_catalog[original_columns + pivoted_df_columns].drop_duplicates()

# COMMAND ----------

# Mapeo de las columnas para renombrar provenientes de wp_postmeta
pivoted_df_columns_mapping = {
    "_edit_last": "edit_last",
    "_price": "price",
    "_product_attributes": "product_attributes",
    "_sku": "sku",
    "_sold_individually": "sold_individually",
    "_stock_status": "stock_status",
    "_tax_status": "tax_status",
    "total_sales": "total_sales",
}

# COMMAND ----------

# Renombrado de las columnas obtenidas de pivotar de wp_postmeta
for column in pivoted_df_columns_mapping:
    product_catalog.rename(columns={column: pivoted_df_columns_mapping[column]}, inplace=True)

# COMMAND ----------

# Obtención de las categorías para crear el catálogo de productos
terms_by_taxonomy = pd.merge(terms, term_taxonomy, how="inner", on="term_id")
categories = pd.merge(terms_by_taxonomy, term_relationships, how="inner", on="term_taxonomy_id")

# COMMAND ----------

# Columnas necesarias para la agregación de categorías
product_categories = categories[["name", "taxonomy", "object_id"]]

# COMMAND ----------

# Obtención de las taxonomías que consisten en categorías y marcas para el catálogo
product_cats = product_categories[product_categories["taxonomy"] == "product_cat"]
product_brands = product_categories[product_categories["taxonomy"] == "product_brand"]

# COMMAND ----------

# Agrupación de las categorías por object_id y combina los nombres en una lista
product_cats_grouped = product_cats.groupby("object_id")["name"].apply(list).reset_index()
product_cats_grouped.columns = ["id", "product_categories"]

# COMMAND ----------

# Unión tomando en cuenta que "object_id" en product_categories es "ID" en product_catalog
product_catalog = product_catalog.merge(
    product_brands[["object_id", "name"]], 
    left_on="id", 
    right_on="object_id", 
    how="left",
)

# COMMAND ----------

# Renombrado de la columna "name" para indicar la marca en el catálogo
product_catalog = product_catalog.rename(columns={"name": "product_brand"})

# COMMAND ----------

# Unión de product_catalog con las categorías
product_catalog = product_catalog.merge(
    product_cats_grouped,
    on="id",
    how="left",
)

# COMMAND ----------

# Conversión de valores NaN en listas vacías
product_catalog["product_categories"] = product_catalog["product_categories"].apply(lambda item: item if (isinstance(item, list)) else [])

# COMMAND ----------

# Elimina la columna "object_id" si no la necesitas en el resultado final
product_catalog = product_catalog.drop(columns=["object_id"])

# COMMAND ----------

product_catalog.info()

# COMMAND ----------

# Path a utilizar para guardar en el datalake
data_lake_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_product_catalog"

# COMMAND ----------

# Paths a almacenar
paths = [path.split(".")[0] for path in products_catalog_table_paths]

# COMMAND ----------

# Almacenamiento de cada tabla en zona de procesados
for path in paths:
    if (path.endswith("posts")):
        new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_posts"
        azure_connection.upload_dataframe(wp_posts, new_df_path, procesados_container_name)
    elif (path.endswith("postmeta")):
        new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_postmeta"
        azure_connection.upload_dataframe(wp_postmeta, new_df_path, procesados_container_name)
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

# Almacenamiento del catálogo de productos en zona de procesados
azure_connection.upload_dataframe(product_catalog, data_lake_path, procesados_container_name)
