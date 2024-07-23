# Databricks notebook source
# Secretos necesarios para instalar librerías
token = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-TOKEN")
repo = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-REPO")
branch = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-BRANCH")

# COMMAND ----------

# Instalación de librerías importantes para el proceso
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}
%pip install azure-identity azure-keyvault-secrets
%pip install azure-storage-blob
%pip install Office365-REST-Python-Client
%pip install openpyxl
%pip install pandas

# COMMAND ----------

# Proceso para importar librerías de Python
import os
import io
import sys
import pandas as pd
from datetime import datetime
from pyspark.sql.functions import to_date, lit, current_date, col

# COMMAND ----------

# Proceso para importar librerías propias
from librarytools import GlobalLog
from azureconnection import AzureConnection
from sendautomatedemail import SendAutomatedEmail

# COMMAND ----------

# Instancia de un objeto que envía correos de error
send_email = SendAutomatedEmail(
    dbutils.secrets.get(scope="kvBelivDataProd", key="TENANT-ID-APPLICATION-KV"),
    dbutils.secrets.get(scope="kvBelivDataProd", key="CLIENT-ID-APPLICATION-KV"),
    dbutils.secrets.get(scope="kvBelivDataProd", key="CLIENT-SECRET-APPLICATION-KV"),
    "extraer_fuentes_sap",
    SendAutomatedEmail.Event.FAILURE.value,
)

# COMMAND ----------

# Variables importantes
table_name = "beliv_dev.sap_ecc.tbl_fi_konp"
base_path = "/SAP/SAP_ECC/KONP/"
dl_connection = dbutils.secrets.get(scope="kvBelivDataProd", key="DLBELIVDATA-CONNECTION")
dl_name = dbutils.secrets.get(scope="kvBelivDataProd", key="DLBELIVDATA-NAME")
dl_key_connection = dbutils.secrets.get(scope="kvBelivDataProd", key="DLBELIVDATA-KEY-CONNECTION")
in_container = "zona-crudos"
log_container = "logs"
log_file = "log_"

# COMMAND ----------

# Log para el proceso
log = GlobalLog(table_name, "Extracción de la tabla KONP", dl_connection, log_container, log_file, table_name, "zona-crudos")

# COMMAND ----------

# Conexión a zona de crudos para cargar a procesados
try:
	azure_connection = AzureConnection(dl_connection)
	azure_connection.connect()
except Exception as e:
	log.error(msg=f"Error intentando conectar con Azure: {e}", optExcInfo=True)

# COMMAND ----------

# Archivos obtenidos del blob storage
files = azure_connection.blobs_from(
    dias=1,
    container=in_container,
    basePath=base_path,
    extension="parquet",
)

# COMMAND ----------

# Archivos filtrados que no sean incrementales
filtered_files = [file for file in files if (file.endswith("_inc.parquet"))]

# COMMAND ----------

# Archivo encontrado más reciente
file = filtered_files[-1]

# COMMAND ----------

# Descarga del archivo a dataframe de pandas
df = azure_connection.download_file_to_dataframe(container=in_container, path=file)

# COMMAND ----------

# Configuración de Spark
spark.conf.set(f"fs.azure.account.key.{dl_name}.dfs.core.windows.net", dl_key_connection)

# COMMAND ----------

# Conversión del dataframe a Spark
df = spark.createDataFrame(df)

# COMMAND ----------

# Dataframe a actualizar de forma incremental
current_df = spark.table(table_name)

# COMMAND ----------

# Valores de la columna KNUMH a excluir
knumhs_to_exclude = [row["KNUMH"] for row in df.select("KNUMH").collect()]

# COMMAND ----------

# Filtrado del dataframe para sólo obtener los registros que no se deben actualizar
filtered_df = current_df.filter(~current_df.KNUMH.isin(knumhs_to_exclude))

# COMMAND ----------

# Unión de los dataframes para obtener la tabla actualizada
df = filtered_df.union(df)

# COMMAND ----------

# Guardado de la tabla encontrada
df.write.format("delta").mode("overwrite").saveAsTable(table_name)
