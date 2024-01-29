# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install openpyxl
%pip install pandas
%pip install xlrd
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
from datetime import time as dtime
from librarytools import GlobalLog
import pandas as pd
import numpy as np
import warnings
import binascii
import calendar
import logging
import base64
import time
import io
import os
# Variables
from generales import AzureConnection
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

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG = GlobalLog(filename='Nielsen',
                      fuente='Procesamiento de Imágenes Pricepack',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-resultados',
                      origen='zona-crudos')

GLOBALLOG.info(msg='Inicio de procesamiento No CBC',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

BLOB_BASE_FRACNHISE_IMAGES_BELIV='creado_interno/base_pricepack_images/base_pricepack_franchise_images/'
BLOB_BASE_NIELSEN_IMAGES_BELIV='creado_interno/base_pricepack_images/base_pricepack_nielsen_images/'
BLOB_BASE_NIELSEN_BASE_BELIV = 'creado_interno/base_pricepack/base_pricepack_nielsen'

lista_franchise = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=BLOB_BASE_FRACNHISE_IMAGES_BELIV,extension='jpg')
lista_nielsen = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=BLOB_BASE_NIELSEN_IMAGES_BELIV,extension='png')

lista = lista_franchise + lista_nielsen
# usar la funcion de azure connection de descargar en memoria
array_images = []
images_names = []
tipo = []
# Lectura de las imágenes en memoria
print("Lectura de las imágenes en memoria")
for blob in lista:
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
df_images['image_meta_data_hex_type'] = tipo

# COMMAND ----------

diccionario_imagenes="creado_interno/base_pricepack/base_pricepack_nielsen/"
lista_diccionario = azureConnection.blobs_from(dias=53,container=settings.CRUDOS_CONTAINER_NAME,basePath=diccionario_imagenes,extension='xlsx')
lista=lista_diccionario[0]

# COMMAND ----------

diccionario_imagenes="creado_interno/base_pricepack/base_pricepack_beliv/"
# Descargar el diccionario de imágenes
lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=lista)
# Eliminar las columnas ["Posición","'Share of Market', 'Share of Segment', 'PTC-Price to Consumer x U','Precio Promedio PTC x U','Precio Promedio PTC x U - DTT', 'PTR-Price to Retail x Cj','DP','DN'"]
lecture.drop(["Posición",'Share of Market', 'Share of Segment', 'PTC-Price to Consumer x U','Precio Promedio PTC x U','Precio Promedio PTC x U - DTT', 'PTR-Price to Retail x Cj','DP','DN'],axis=1,inplace=True)
# Renombrar las columnas
# 'País' a 'country, 'Canal' a ''channel, 'Categoría' a 'main_segment', 'Segmento' a ''occasion, 'Marca' a 'brand', 'ML x Unidad' a ''size_in_ml, 'Unidades x Caja' a 'units_per_case', 'Tipo Empaque' a 'container', 'Empresa' a 'producer', 'ID 2' a 'id_code', 'ID Imagen' a 'title_image, 'ID' a 'id'
lecture.rename(columns={'País':'country','Canal':'channel','Categoría':'main_segment','Segmento':'occasion','Marca':'brand','ML x Unidad':'size_in_ml','Unidades x Caja':'units_per_case','Tipo Empaque':'container','Empresa':'producer','ID 2':'id_code','ID Imagen':'title_image','ID':'id'},inplace=True)
# Eliminar duplicados
lecture.drop_duplicates(inplace=True)
# detele nulls in title_image
lecture.dropna(subset=['title_image'],inplace=True)
# Pasar a mayúsculas las columnas country,channel,brand,main_segment,container
lecture['country'] = lecture['country'].str.upper()
lecture['channel'] = lecture['channel'].str.upper()
lecture['brand'] = lecture['brand'].str.upper()
lecture['main_segment'] = lecture['main_segment'].str.upper()
lecture['container'] = lecture['container'].str.upper()
# Filtrar cuando country sea GUATEMALA
#lecture = lecture[lecture['country'] == 'GUATEMALA']
# Unir el dataframe de las imagenes con el dataframe de los productos
df_images_gt = lecture.merge(df_images,how='left',left_on='title_image',right_on='name')
# Eliminar las columnas ['title_image','name']
df_images_gt.drop(['title_image'],axis=1,inplace=True)
# Cargar el dataframe a azure
azureConnection.upload_dataframe(df_images_gt,diccionario_imagenes+"diccionario_imagenes",settings.PROCESADOS_CONTAINER_NAME)
