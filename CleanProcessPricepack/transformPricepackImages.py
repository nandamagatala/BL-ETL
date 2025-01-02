# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install opencv-python
%pip install openpyxl
%pip install pandas
%pip install fsspec
%pip install xlrd
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from datetime import datetime
from PIL import Image
import pandas as pd
import warnings
import base64
import os
import io
# Módulos necesarios para el procedimiento
from azureconnection import AzureConnection
from librarytools import GlobalLog
warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # ENVIRONMENT
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
    # STORAGE CLOUD
    DLBELIVDATA_NAME           = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-NAME')
    DLBELIVDATA_KEY_CONNECTION = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-KEY-CONNECTION')
    DLBELIVDATA_CONNECTION     = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
    LOG_FILE      = os.environ.get('LOG_FILE')
    # RUTA IMAGENES
    images_path='creado_interno/base_pricepack_images/pricepack_images/'

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d')

GLOBALLOG = GlobalLog(filename='Procesamiento de Imágenes Pricepack',
                      fuente='Procesamiento de Imágenes Pricepack',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info(msg='Inicio de procesamiento de Imágenes Pricepack',ignore=False)

# COMMAND ----------

try:
    azConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

lista_png = azConnection.blobs_from(container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.images_path,extension='png')
lista_jpg = azConnection.blobs_from(container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.images_path,extension='jpg')
lista_jpeg= azConnection.blobs_from(container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.images_path,extension='jpeg')

lista = lista_png + lista_jpg + lista_jpeg

# COMMAND ----------

def newSizes(widht_height):
    return [int(60*(widht_height[0]/widht_height[1])),60]

# Función que lee la imagen la redimensiona y la convierte a base64
def rezise_image(file_memory):
    buffer = io.BytesIO()
    img = Image.open(io.BytesIO(file_memory))
    img_width, img_height = img.size
    newImg = img.resize(newSizes([img_width,img_height]), Image.ANTIALIAS)
    newImg.save(buffer, format="PNG")
    img_b64 = base64.b64encode(buffer.getvalue()).decode('utf-8')
    return img_b64

def get_img_base64(file,file_memory):
    name = (file.split("/")[-1]).split(".")[0]

    # Load imagen to rezise
    image_20_60 = rezise_image(file_memory)

    image_base64 = base64.b64encode(file_memory).decode('utf-8')

    image_format = f"data:image/png;base64,"+image_base64
    image_format_20_60 = f"data:image/png;base64,"+image_20_60
    return name,image_format,image_format_20_60

# COMMAND ----------

img_df = pd.DataFrame(columns=["name","base64_original","base64_resized"])
for file in lista:
    file_memory = azConnection.download_in_memory(settings.CRUDOS_CONTAINER_NAME,file)
    file_name,size_original,size_resized = get_img_base64(file,file_memory)
    # Create dataframe with name, original size and resized size
    img_df = img_df.append(pd.DataFrame([[file_name,size_original,size_resized]],columns=["name","base64_original","base64_resized"]))

# COMMAND ----------

azConnection.upload_dataframe(img_df,settings.images_path+"images_base_64",settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info(msg='Fin de procesamiento de Imágenes Pricepack',ignore=False)
