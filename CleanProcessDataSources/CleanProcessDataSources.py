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
%pip install openpyxl
%pip install azure-storage-blob
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

# Librerías necesarias para el procedimiento
import os
import warnings
import openpyxl
import pandas as pd
from io import BytesIO
from openpyxl import load_workbook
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

# Path a la información extraída por la Azure Function
base_path = "creado_interno/fuentes_de_datos_oficiales/lista_fuentes_oficiales/"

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
try:
    azure_connection = AzureConnection(dl_connection)
    azure_connection.connect()
except Exception as e:
    global_log.error(msg=f"Error intentando conectar con Azure: {e}", optExcInfo=True)

# COMMAND ----------

# Días y archivos obtenidos de la zona de crudos
days = 1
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

# Creación del cliente de servicio Blob
blob_service_client = BlobServiceClient.from_connection_string(dl_connection)
blob_client = blob_service_client.get_blob_client(container=in_container, blob=dataset_path)

# COMMAND ----------

# Descarga el archivo en memoria
stream_downloader = blob_client.download_blob()
file_content = stream_downloader.readall()

# COMMAND ----------

# Apertura del archivo Excel desde la memoria
workbook = openpyxl.load_workbook(filename=BytesIO(file_content))

# COMMAND ----------

# Selección de la hoja activa
sheet = workbook.active

# COMMAND ----------

# Recorre todas las filas y columnas para extraer valores y enlaces
data = []
for row in sheet.iter_rows(min_row=6, min_col=2, values_only=False):
    row_data = []
    for cell in row:
        # Si la celda tiene un hipervínculo
        if (cell.hyperlink):
            row_data.append(cell.hyperlink.target)  # Extrae solo el enlace
        else:
            row_data.append(cell.value)  # Extrae el valor de la celda si no tiene enlace
    data.append(row_data)

# COMMAND ----------

# Uso de la primera fila de datos como nombres de columnas
column_names = data[0]
data = data[1:]

# COMMAND ----------

# Conversión de la lista de listas en un DataFrame de pandas
df = pd.DataFrame(data, columns=column_names)

# COMMAND ----------

# Diccionario para renombrar las columnas obtenidas
column_rename_dict = {
    "Dueño": "owner",
    "Proyecto": "project",
    "Fuente": "source",
    "Contacto Técnico": "technical_contact",
    "Dueño Funcional": "functional_owner",
    "Responsable Visto Bueno": "approval_responsible",
    "Jerarquía Base de Datos": "database_hierarchy",
    "Tabla Catalog DB": "catalog_table_db",
    "Vista": "view",
    "Periodicidad Actualización": "update_frequency",
    "Tipo de Carga": "load_type",
    "Hora Ejecución": "execution_time",
    "Día Ejecución": "execution_day",
    "Fecha Disponibilizacion": "availability_date",
    "Documentación Cierre": "closing_documentation",
    "Comentario": "comment",
    "Fuentes Crudas": "raw_sources",
    "PMO 2022": "pmo_2022",
    "PMO 2023": "pmo_2023",
    "PMO 2024": "pmo_2024",
    "DataHome": "datahome",
    "Notas": "notes",
    "Descripción": "description",
}

# COMMAND ----------

# Renombrado de las columnas
df = df.rename(columns=column_rename_dict)

# COMMAND ----------

# Lista de columnas a conservar del dataframe original
columns_to_conserve = [
    "owner",
    "project",
    "source",
    "technical_contact",
    "functional_owner",
    "database_hierarchy",
    "catalog_table_db",
    "view",
    "update_frequency",
    "load_type",
    "execution_time",
    "execution_day",
    "closing_documentation",
    "raw_sources",
    "description"
]

# COMMAND ----------

# Selección de columnas a conservar
df = df[columns_to_conserve]

# COMMAND ----------

# Limpieza de valores nulos que puedan estar en formato de string
for null_value in ["nan", "null", "N/A", "None"]:
    df = df.replace("nan", None)

# COMMAND ----------

# Subida del archivo limpio y listo para la zona de procesados
azure_connection.upload_dataframe(df, dataset_path.split(".")[0], out_container)
