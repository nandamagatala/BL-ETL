# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install openpyxl
%pip install pandas
%pip install fsspec
%pip install xlrd
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
import pandas as pd
import numpy as np
import warnings
import binascii
import base64
import os
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
warnings.simplefilter("ignore")
# quitar limite de columnas
pd.set_option('display.max_columns', None)

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_NAME            =os.environ.get('DLBELIVDATA_NAME')
    DLBELIVDATA_KEY_CONNECTION  =os.environ.get('DLBELIVDATA_KEY_CONNECTION')
    DLBELIVDATA_CONNECTION      =os.environ.get('DLBELIVDATA_CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     =os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME =os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    # DICIONARIOS
    dic_images_path = "creado_interno/base_pricepack_images/diccionario_imagenes/"
    # RUTA IMAGENES
    images_path='creado_interno/base_pricepack_images/base_pruebas/'

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d')

GLOBALLOG = GlobalLog(filename='Pricepack',
                      fuente='Procesamiento de Imágenes Pricepack',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info(msg='Inicio de procesamiento Pricepack',ignore=False)

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

list_images_jpg = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.images_path,extension='jpg')
list_images_png = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.images_path,extension='png')

list_images = list_images_jpg + list_images_png
# usar la funcion de azure connection de descargar en memoria
array_images = []
images_names = []
tipo = []
# Lectura de las imágenes en memoria
print("Lectura de las imágenes en memoria")
for blob in list_images:
    # comprobar el tipo de imagen
    image_type=(blob.split('/')[-1]).split('.')[-1]
    if image_type == 'png':
        images_name=(blob.split('/')[-1]).replace('.png','')
        tipo.append("png")
    elif image_type == 'jpg':
        images_name=(blob.split('/')[-1]).replace('.jpg','')
        tipo.append("jpg")
    images_names.append(images_name)
    array_images.append(azureConnection.download_in_memory(settings.CRUDOS_CONTAINER_NAME,blob))
array_images_base64 = []
# convert bytes to base64
print("Convertir a base64")
for image in array_images:
    array_images_base64.append(base64.b64encode(image))
# convert bytes to hex with hexlify
print("Convertir a hex")
array_images_hex = []
for image in array_images_base64:
    # fisrt convert to bytes and then to hex
    image_bytes = bytearray(image)
    array_images_hex.append(binascii.hexlify(image_bytes))

# Crear un dataframe con los path de las imagenes, el nombre de las imagenes, el contenido de las imagenes en hex y el contenido de las imagenes en base64
print("Crear un dataframe con los datos de las imagenes")
df_images = pd.DataFrame()
df_images['name'] = images_names
df_images['image_meta_data_hex'] = array_images_hex
df_images['image_meta_data_base64'] = array_images_base64
df_images['image_meta_data_type'] = tipo

# COMMAND ----------

df_images

# COMMAND ----------

# Diccionario Imagenes Nielsen
lista_nielsen = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.dic_images_path,extension='xlsx')
# Diccionario Imagenes Pricepack
# lista_pricepack=azureConnection.blobs_from(dias=10,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.dic_pricepack_img_path,extension='xlsx')
df_dic_images_path=lista_nielsen[0]

# COMMAND ----------

# Descargar el diccionario de imágenes
df_dic_images = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=df_dic_images_path)
# Renombrar las columnas
df_dic_images.rename(columns={'PAIS':'country',
                              'MKT TAG':'mkt_tag',
                              'SEGMENTO':'segment',
                              'MARCA':'brand',
                              'SUBMARCA':'sub_brand',
                              'CONTENEDOR':'container',
                              'TAMAÑO':'size_in_ml',
                              'SABOR':'flavor',
                              'RETORNABILIDAD':'returnability',
                              'NOMBRE IMAGEN':'title_image'},inplace=True)
# Eliminar duplicados
df_dic_images.drop_duplicates(inplace=True)
# detele nulls in title_image
df_dic_images.dropna(subset=['title_image'],inplace=True)
# Pasar todas las columnas a mayusculas
df_dic_images = df_dic_images.apply(lambda x: x.astype(str).str.upper())

# COMMAND ----------

# Unir el dataframe de las imagenes con el dataframe de los productos
df_images_gt = df_dic_images.merge(df_images,how='left',left_on='title_image',right_on='name')
# Eliminar las columnas ['title_image','name']
df_images_gt.drop(['title_image'],axis=1,inplace=True)
# Cargar el dataframe a azure
df_images_gt["image_meta_data_hex"]=df_images_gt["image_meta_data_hex"].astype(str)
df_images_gt["image_meta_data_base64"]=df_images_gt["image_meta_data_base64"].astype(str)
df_images_gt["image_meta_data_hex"]=df_images_gt["image_meta_data_hex"].str[2:-1]
df_images_gt["image_meta_data_base64"]=df_images_gt["image_meta_data_base64"].str[2:-1]
df_images_gt["image_meta_data_hex"] = "data:image/"+df_images_gt["image_meta_data_type"]+";base64,"+df_images_gt["image_meta_data_hex"]
df_images_gt["image_meta_data_base64"] = "data:image/"+df_images_gt["image_meta_data_type"]+";base64,"+df_images_gt["image_meta_data_base64"]

# COMMAND ----------

display(df_images_gt)

# COMMAND ----------

azureConnection.upload_dataframe(df_images_gt,"creado_interno/base_pricepack_images/diccionario_imagenes/dic_imagenes",settings.PROCESADOS_CONTAINER_NAME)
