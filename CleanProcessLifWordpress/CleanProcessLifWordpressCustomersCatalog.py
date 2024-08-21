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
clients_catalog_tables = [
    "wp_users",
    "wp_automatewoo_customers",
    "wp_mailpoet_subscribers",
    "wp_wc_customer_lookup",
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
clients_catalog_table_paths = list(filter(lambda file: file.split("/")[-1].split(".")[0] in clients_catalog_tables, files))

# COMMAND ----------

# Paths a las tablas necesarias
for table_path in clients_catalog_table_paths:
    table_path_name = table_path.split("/")[-1].split(".")[0]
    if (table_path_name == "wp_users"):
        wp_users_path = table_path
    elif (table_path_name == "wp_automatewoo_customers"):
        wp_automatewoo_customers_path = table_path
    elif (table_path_name == "wp_mailpoet_subscribers"):
        wp_mailpoet_subscribers_path = table_path
    elif (table_path_name == "wp_wc_customer_lookup"):
        wp_wc_customer_lookup_path = table_path

# COMMAND ----------

# Descargas de los dataframes para armar el catálogo
users = azure_connection.download_file_to_dataframe(container=crudos_container_name, path=wp_users_path)
aw_customers = azure_connection.download_file_to_dataframe(container=crudos_container_name, path=wp_automatewoo_customers_path)
mp_subscribers = azure_connection.download_file_to_dataframe(container=crudos_container_name, path=wp_mailpoet_subscribers_path)
wc_customers = azure_connection.download_file_to_dataframe(container=crudos_container_name, path=wp_wc_customer_lookup_path)

# COMMAND ----------

# Lista con los dataframes originales a utilizar
original_tables_dataframes = [users, aw_customers, mp_subscribers, wc_customers]

# COMMAND ----------

# Ciclo que pasa las columnas a minúsculas
for dataframe in original_tables_dataframes:
    dataframe.columns = [column.lower() for column in list(dataframe.columns)]

# COMMAND ----------

# Join de la tabla de usuarios y clientes
customers = pd.merge(users, aw_customers, how="left", left_on="id", right_on="user_id")
customers = customers[["id", "user_login", "user_nicename", "user_email", "user_registered", "last_purchased", "subscribed", "subscribed_date"]]

# COMMAND ----------

# Join de la tabla de clientes y suscriptores
customers_subs = pd.merge(customers, mp_subscribers, how="left", left_on="id", right_on="wp_user_id")
customers_subs = customers_subs[["id", "user_login", "user_nicename", "first_name", "last_name", "user_email", "user_registered", "last_purchased", "subscribed", "subscribed_date", "created_at", "updated_at", "last_purchase_at"]]

# COMMAND ----------

# Join para la creación del catálogo de clientes
customer_catalog = pd.merge(customers_subs, wc_customers, how="left", left_on="id", right_on="user_id")
customer_catalog = customer_catalog[["id", "user_login", "user_nicename", "first_name", "last_name", "user_email", "user_registered", "last_purchased", "subscribed", "subscribed_date", "created_at", "updated_at", "last_purchase_at", "postcode", "city", "state"]]
customer_catalog = customer_catalog.rename(columns={"id": "user_id"})

# COMMAND ----------

customer_catalog

# COMMAND ----------

# Path a utilizar para guardar en el datalake
data_lake_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_customer_catalog"

# COMMAND ----------

# Paths a almacenar
paths = [path.split(".")[0] for path in clients_catalog_table_paths]

# COMMAND ----------

# Almacenamiento de cada tabla en zona de procesados
for path in paths:
    if (path.endswith("users")):
        new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_users"
        azure_connection.upload_dataframe(users, new_df_path, procesados_container_name)
    elif (path.endswith("automatewoo_customers")):
        new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_automatewoo_customers"
        azure_connection.upload_dataframe(aw_customers, new_df_path, procesados_container_name)
    elif (path.endswith("mailpoet_subscribers")):
        new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_mailpoet_subscribers"
        azure_connection.upload_dataframe(mp_subscribers, new_df_path, procesados_container_name)
    elif (path.endswith("customer_lookup")):
        new_df_path = f"{lif_wordpress}{datetime.today().strftime('%Y/%m/%d')}/ecomm_lif_customer_lookup"
        azure_connection.upload_dataframe(wc_customers, new_df_path, procesados_container_name)

# COMMAND ----------

# Almacenamiento del catálogo de clientes en zona de procesados
azure_connection.upload_dataframe(customer_catalog, data_lake_path, procesados_container_name)
