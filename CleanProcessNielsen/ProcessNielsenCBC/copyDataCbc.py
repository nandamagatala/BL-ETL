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
    # STORAGE CLOUD
    DLBELIVDATA_CONNECTION_SFTP = "DefaultEndpointsProtocol=https;AccountName=sftpcontaineraz;AccountKey=YGD8zAiYlxBejAWcoXtZMsu6Asvc7pm9s4JcunmPt4xYOec2OUDk5zGgyIPl4qNMuM+DT/uxjK54+AStB/3GMQ==;EndpointSuffix=core.windows.net"
    DLBELIVDATA_CONNECTION      = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME = os.environ.get('CRUDOS_CONTAINER_NAME')
    SFTP_CONTAINER_NAME   = "nielsencbc"#os.environ.get('SFTP_CONTAINER_NAME')

    # LOG
    LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
    LOG_FILE      = os.environ.get('LOG_FILE')
    # CBC PATH FILES
    NIELSEN_CBC_PATH = "/"
    # BELIV PATH FILES
    BELIV_PATH_FILES = "/nielsen/compra_cbc/"

# Instancia de las configuraciones del procedimiento
settings = Settings()

# COMMAND ----------

# Instancia del GlobalLog para los logs del procedimiento
global_log = GlobalLog(
    filename="Copia de archivos Nielsen CBC",
    fuente="Nielsen CBC",
    dl_connection=settings.DLBELIVDATA_CONNECTION,
    log_container=settings.LOG_CONTAINER,
    log_file=settings.LOG_FILE,
    zona="zona-procesados",
    origen="zona-crudos",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Conexión a los dos contenedores, CBC y Beliv

# COMMAND ----------

# Conexión a procesados para descargar del almacenamiento SFTP
try:
	azConnectionSftp = AzureConnection(settings.DLBELIVDATA_CONNECTION_SFTP)
	azConnectionSftp.connect()
except Exception as e:
	global_log.error(msg=f"Error intentando conectar con Azure: {e}", optExcInfo=True)
# Conexión a CBC
azConnectionSftpExtended = BlobServiceClient.from_connection_string(settings.DLBELIVDATA_CONNECTION_SFTP)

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

# MAGIC %md
# MAGIC ### Copiar los archivos comprimidos en el contenedor Beliv

# COMMAND ----------

files = azConnectionSftp.blobs_from(
    container=settings.SFTP_CONTAINER_NAME,
    basePath=settings.NIELSEN_CBC_PATH,
    extension="gz",
)

# COMMAND ----------

dbutils.jobs.taskValues.set(key = 'status', value = 'stop')
for blob_name in files:
    dbutils.jobs.taskValues.set(key = 'status', value = 'continue')
    # Obtener la información del blob
    blob_client = azConnectionSftpExtended.get_blob_client(container=settings.SFTP_CONTAINER_NAME, blob=blob_name)
    blob_properties = blob_client.get_blob_properties()
    # Obtener la fecha de carga
    fecha_de_carga = blob_properties['last_modified']
    fecha_de_carga = datetime.strptime(str(fecha_de_carga), "%Y-%m-%d %H:%M:%S%z").strftime("%Y/%m/%d")
    # Descargar la información cruda
    data = azConnectionSftp.download_in_memory(container=settings.SFTP_CONTAINER_NAME,path=blob_name)
    # Cargarla a zona de crudos
    save_path=settings.BELIV_PATH_FILES+fecha_de_carga+"/"+blob_name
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

files = azConnectionSftp.blobs_from(
    container=settings.SFTP_CONTAINER_NAME,
    basePath=settings.NIELSEN_CBC_PATH,
    extension="completed",
)

for blob_name in files:
    # Obtener la información del blob
    blob_client = azConnectionSftpExtended.get_blob_client(container=settings.SFTP_CONTAINER_NAME, blob=blob_name)
    # Eliminar la información cruda con BlobServiceClient
    blob_client.delete_blob()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Eliminar archivos vacios que tengan la extención "txt"

# COMMAND ----------

files = azConnectionSftp.blobs_from(
    container=settings.SFTP_CONTAINER_NAME,
    basePath=settings.NIELSEN_CBC_PATH,
    extension="txt",
)

for blob_name in files:
    # Obtener la información del blob
    blob_client = azConnectionSftpExtended.get_blob_client(container=settings.SFTP_CONTAINER_NAME, blob=blob_name)
    # Eliminar la información cruda con BlobServiceClient
    blob_client.delete_blob()
