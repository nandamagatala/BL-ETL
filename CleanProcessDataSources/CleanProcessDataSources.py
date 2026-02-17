# Databricks notebook source
# Modo de ambiente de ejecución del notebook
ENV_MODE = dbutils.widgets.get("ENV_MODE")

# COMMAND ----------

# Secrets necesarios para la instalación de librerías
token = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-TOKEN")
repo = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-REPO")
branch = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-BRANCH")

# COMMAND ----------

# Instalación de librerías necesarias
%pip install pandas
%pip install fsspec
%pip install openpyxl
%pip install azure-storage-blob
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

# Librerías necesarias para el procedimiento
import os
from datetime import datetime, timedelta

# COMMAND ----------

# Librerías de Azure necesarias para el procedimiento
from azure.storage.blob import BlobServiceClient

# COMMAND ----------

# Funciones de Spark necesarias para el procedimiento
from pyspark.sql.functions import to_date, lit, upper, col

# COMMAND ----------

# Módulos necesarios para el procedimiento
from azureconnection import AzureConnection
from librarytools import GlobalLog

# COMMAND ----------

# Información para la conexión al Data Lake
dl_name = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-NAME")
dl_key_connection = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-KEY-CONNECTION")
dl_connection = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-CONNECTION")

# COMMAND ----------

# Variables de entorno para la conexión al Data Lake
in_container = os.environ.get("CRUDOS_CONTAINER_NAME")
out_container = os.environ.get("PROCESADOS_CONTAINER_NAME")
log_container = os.environ.get("LOG_CONTAINER")
log_file = os.environ.get("LOG_FILE")

# COMMAND ----------

# Path a la información extraída por la Logic App
base_path = os.environ.get("BASE_PATH")

# COMMAND ----------

# Instancia del GlobalLog para los logs del procedimiento
global_log = GlobalLog(
    filename="Data_Sources",
    fuente="Data Sources",
    dl_connection=dl_connection,
    log_container=log_container,
    log_file=log_file,
    zona="zona-procesados",
    origen="zona-crudos",
)

# COMMAND ----------

# Log del inicio del procesamiento de la data de Data Sources
global_log.info("Inicio del procesamiento de Data Sources", ignore=False)

# COMMAND ----------

# Conexión a procesados para cargar a procesados
azure_connection = AzureConnection(dl_connection)
azure_connection.connect()

# COMMAND ----------

# Días y archivos obtenidos de la zona de crudos
days = 1

# COMMAND ----------

# Archivos a obtener
files = azure_connection.blobs_from(
    dias=days,
    container=in_container,
    basePath=base_path,
    extension="xlsx",
)

# COMMAND ----------

# Obtención del path a utilizar
dataset_path = files[-1]

# COMMAND ----------

# Cálculo de la fecha de reporte inicial
split_dataset_path = dataset_path.split("/")
report_date_listed = split_dataset_path[-4:-1]
report_date = "-".join(report_date_listed)

# COMMAND ----------

# Resta de un día para obtener la verdadera fecha de reporte
report_date = datetime.strptime(report_date, "%Y-%m-%d")
report_date = report_date - timedelta(days=1)
report_date = report_date.strftime("%Y-%m-%d")

# COMMAND ----------

# Nombre de la hoja a leer o escribir del listado de fuentes oficiales
sheet_name = os.environ.get("SHEET_NAME")

# COMMAND ----------

# Descarga del dataframe desde el blob
df = azure_connection.download_file_to_dataframe(in_container, dataset_path, sheet_name=sheet_name)

# COMMAND ----------

# Instancia del dataframe en Spark para su limpieza y procesamiento
df = df.astype({col: "string" for col in df.select_dtypes(include="object").columns})
df = spark.createDataFrame(df)

# COMMAND ----------

# Diccionario de renombramiento
rename_dict = {
    "DataArea": "data_area",
    "Area": "area",
    "Fuente Funcional": "functional_source",
    "Fuente Cruda": "raw_source",
    "TAB Cruda": "raw_tab",
    "Fuente transformación": "transformation_source",
    "Flag fuente bruta": "raw_source_flag",
    "Activa Beliv": "active_beliv",
    "Inactiva": "inactive",
    "Dependecia flujo Apex": "apex_flow_dependency",
    "Obsoleta": "obsolete",
    "Tipo de Fuente": "source_type",
    "Governance Quality": "governance_quality",
    "Contacto Técnico": "technical_contact",
    "Contacto Funcional": "functional_contact",
    "Comment": "comment",
    "USO Oficial": "official_use",
    "Consultas Databricks": "calculated_usage",
}

# COMMAND ----------

# Renombrar columnas
for old_name, new_name in rename_dict.items():
    df = df.withColumnRenamed(old_name, new_name)

# COMMAND ----------

# Columnas a pasar a mayúsculas
columns_to_upper = [
    "data_area",
    "area",
    "functional_source",
    "raw_tab",
    "source_type",
    "technical_contact",
    "functional_contact",
]

# COMMAND ----------

# Ciclo para pasar a mayúsculas
for column_to_upper in columns_to_upper:
    df = df.withColumn(column_to_upper, upper(col(column_to_upper)))

# COMMAND ----------

# Creación de la columna de fecha de reporte
df = df.withColumn("report_date", to_date(lit(report_date), "yyyy-MM-dd"))

# COMMAND ----------

# Transformación a pandas para subir el dataframe a zona de procesados
df = df.toPandas()

# COMMAND ----------

# Subida del archivo limpio y listo para la zona de procesados
azure_connection.upload_dataframe(df, dataset_path.split(".")[0], out_container)
