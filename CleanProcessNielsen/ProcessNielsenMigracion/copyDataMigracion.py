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


from azure.storage.blob import BlobServiceClient
# Librerías necesarias para el procedimiento
from datetime import datetime
import pandas as pd
import warnings
import io
import os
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
    # ENVIRONMENT
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
    DLBELIVDATA_CONNECTION      = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    # CONTAINER
    SHARE_CONTAINER_NAME  = "share"#os.environ.get('SHARE_CONTAINER_NAME')
    CRUDOS_CONTAINER_NAME = dbutils.secrets.get(scope=env_mode, key='CRUDOS-CONTAINER-NAME')
    # LOG
    LOG_CONTAINER = dbutils.secrets.get(scope=env_mode, key='LOG-CONTAINER')
    LOG_FILE      = dbutils.secrets.get(scope=env_mode, key='LOG-FILE')
    # BELIV PATH FILES
    BELIV_PATH_FILES = "/nielsen/nielsen_migracion/"

# Instancia de las configuraciones del procedimiento
settings = Settings()

# COMMAND ----------

# Instancia del GlobalLog para los logs del procedimiento
global_log = GlobalLog(
    filename="Copia Nielsen Migracion",
    fuente="Copia Nielsen Migracion",
    dl_connection=settings.DLBELIVDATA_CONNECTION,
    log_container=settings.LOG_CONTAINER,
    log_file=settings.LOG_FILE,
    zona="zona-procesados",
    origen="zona-crudos",
)

global_log.info('Inicio de copia de archivos de Nielsen Migracion', ignore=False)

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
    azConnection = AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azConnection.connect()
except Exception as e:
    global_log.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True)
# Conexión a Beliv
azConnectionBeliv = BlobServiceClient.from_connection_string(settings.DLBELIVDATA_CONNECTION)

# COMMAND ----------

bases = [ "CAM/AGUA/",
          "CAM/JNDS/",
          "EC/AGUA",
          "EC/ENERGIA",
          "EC/GASEOSAS",
        ]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Copiar los archivos comprimidos en el contenedor Beliv

# COMMAND ----------

files_gz = []
for base in bases:
    files_base_gz = azConnection.blobs_from(
        container=settings.SHARE_CONTAINER_NAME,
        basePath=base,
        extension="gz")
    files_gz += files_base_gz

# COMMAND ----------

dbutils.jobs.taskValues.set(key = 'status', value = 'stop')
for file in files_gz:
    dbutils.jobs.taskValues.set(key = 'status', value = 'continue')
    # Obtener la información del blob
    geo_base = "/".join(file.split("/")[:2])
    blob_client = azConnectionBeliv.get_blob_client(container=settings.SHARE_CONTAINER_NAME, blob=file)
    blob_properties = blob_client.get_blob_properties()
    # Obtener la fecha de carga
    fecha_de_carga = blob_properties['last_modified']
    fecha_de_carga = datetime.strptime(str(fecha_de_carga), "%Y-%m-%d %H:%M:%S%z").strftime("%Y/%m/%d")
    # Descargar la información cruda
    data = azConnection.download_in_memory(container=settings.SHARE_CONTAINER_NAME,path=file)
    # Cargarla a zona de crudos
    save_path=settings.BELIV_PATH_FILES+geo_base+"/"+fecha_de_carga+file.replace(geo_base,"")
    print(save_path)
    # Conectarse a Beliv
    blobClientBeliv = azConnectionBeliv.get_blob_client(container=settings.CRUDOS_CONTAINER_NAME,blob=save_path)
    blobClientBeliv.upload_blob(data,overwrite=True)
    # Eliminar la información cruda con BlobServiceClient
    blob_client.delete_blob()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Eliminar archivos vacios que tengan la extención "completed"

# COMMAND ----------

files_completed = []
for base in bases:
    files_base_completed = azConnection.blobs_from(
        container=settings.SHARE_CONTAINER_NAME,
        basePath=base,
        extension="completed",
    )
    files_completed += files_base_completed

print(files_completed)
for blob_name in files_completed:
    # Obtener la información del blob
    blob_client = azConnectionBeliv.get_blob_client(container=settings.SHARE_CONTAINER_NAME, blob=blob_name)
    # Eliminar la información cruda con BlobServiceClient
    blob_client.delete_blob()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Eliminar archivos vacios que tengan la extención "txt"

# COMMAND ----------

files_txt = []
for base in bases:
    files_base_txt = azConnection.blobs_from(
        container=settings.SHARE_CONTAINER_NAME,
        basePath=base,
        extension="txt",
    )
    files_txt += files_base_txt

print(files_txt)


for blob_name in files_txt:
    # Obtener la información del blob
    blob_client = azConnectionBeliv.get_blob_client(container=settings.SHARE_CONTAINER_NAME, blob=blob_name)
    # Eliminar la información cruda con BlobServiceClient
    blob_client.delete_blob()

# COMMAND ----------

global_log.info('Fin de copia de archivos de Nielsen Migracion', ignore=False)
