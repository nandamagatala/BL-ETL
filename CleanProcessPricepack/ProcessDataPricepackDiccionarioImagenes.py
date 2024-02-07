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
    dic_nielsen_img_path  = "creado_interno/base_pricepack/base_pricepack_nielsen/"
    dic_pricepack_img_path= "creado_interno/base_pricepack_beliv/"
    # RUTA IMAGENES
    imagenes_franchise='creado_interno/base_pricepack_images/base_pricepack_franchise_images/'
    imagenes_nielsen='creado_interno/base_pricepack_images/base_pricepack_nielsen_images/'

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

lista_franchise = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.imagenes_franchise,extension='jpg')
lista_nielsen = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.imagenes_nielsen,extension='png')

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
df_images['image_meta_data_type'] = tipo

# COMMAND ----------

# Diccionario Imagenes Nielsen
lista_nielsen = azureConnection.blobs_from(dias=75,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.dic_nielsen_img_path,extension='xlsx')
# Diccionario Imagenes Pricepack
lista_pricepack=azureConnection.blobs_from(dias=10,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.dic_pricepack_img_path,extension='xlsx')

dic_nielsen_path=lista_nielsen[0]
dic_pricepack_path=lista_pricepack[0]

# COMMAND ----------

# Descargar el diccionario de imágenes
df_nielsen_imagenes_dic = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=dic_nielsen_path)
# Eliminar las columnas
df_nielsen_imagenes_dic.drop(["Posición",'Share of Market', 'Share of Segment', 'PTC-Price to Consumer x U','Precio Promedio PTC x U','Precio Promedio PTC x U - DTT', 'PTR-Price to Retail x Cj','DP','DN','ID 2','ID'],axis=1,inplace=True)
# Renombrar las columnas
df_nielsen_imagenes_dic.rename(columns={'País':'country',
                                        'Canal':'channel',
                                        'Categoría':'main_segment',
                                        'Segmento':'occasion',
                                        'Marca':'brand',
                                        'ML x Unidad':'size_in_ml',
                                        'Unidades x Caja':'units_per_case',
                                        'Tipo Empaque':'container',
                                        'Empresa':'producer',
                                        'ID Imagen':'title_image'},inplace=True)
# Eliminar duplicados
df_nielsen_imagenes_dic.drop_duplicates(inplace=True)
# detele nulls in title_image
df_nielsen_imagenes_dic.dropna(subset=['title_image'],inplace=True)
# Pasar a mayúsculas las columnas country,channel,brand,main_segment,container
df_nielsen_imagenes_dic['brand'] = df_nielsen_imagenes_dic['brand'].str.upper()
df_nielsen_imagenes_dic['country'] = df_nielsen_imagenes_dic['country'].str.upper()
df_nielsen_imagenes_dic['channel'] = df_nielsen_imagenes_dic['channel'].str.upper()
df_nielsen_imagenes_dic['occasion'] = df_nielsen_imagenes_dic['occasion'].str.upper()
df_nielsen_imagenes_dic['container'] = df_nielsen_imagenes_dic['container'].str.upper()
df_nielsen_imagenes_dic['main_segment'] = df_nielsen_imagenes_dic['main_segment'].str.upper()

# COMMAND ----------

# Descargar el diccionario de imágenes
df_pricepack_imagenes_dic = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=dic_pricepack_path)
#df_pricepack_imagenes_dic
df_pricepack_imagenes_dic.drop(["Posición",'Share of Market', 'Share of Segment', 'PTC-Price to Consumer x U','Precio Promedio PTC x U','Precio Promedio PTC x U - DTT', 'PTR-Price to Retail x Cj','DP','DN','ID 2','ID', 'Censo Oferta','Nuevo Precio PTC','Nuevo Precio PTR'],axis=1,inplace=True)

df_pricepack_imagenes_dic.rename(columns={'País':'country',
                                          'Canal':'channel',
                                          'Categoría':'main_segment',
                                          'Segmento':'occasion',
                                          'Marca':'brand',
                                          'ML x Unidad':'size_in_ml',
                                          'Unidades x Caja':'units_per_case',
                                          'Tipo Empaque':'container',
                                          'Empresa':'producer',
                                          'ID Imagen':'title_image'},inplace=True)

df_pricepack_imagenes_dic.drop_duplicates(inplace=True)
df_pricepack_imagenes_dic.dropna(subset=['title_image'],inplace=True)
# Pasar a mayúsculas las columnas country,channel,brand,main_segment,container
df_pricepack_imagenes_dic['brand'] = df_pricepack_imagenes_dic['brand'].str.upper()
df_pricepack_imagenes_dic['country'] = df_pricepack_imagenes_dic['country'].str.upper()
df_pricepack_imagenes_dic['channel'] = "TRADICIONAL"
df_pricepack_imagenes_dic['occasion'] = df_pricepack_imagenes_dic['occasion'].str.upper()
df_pricepack_imagenes_dic['container'] = df_pricepack_imagenes_dic['container'].str.upper()
df_pricepack_imagenes_dic['main_segment'] = df_pricepack_imagenes_dic['main_segment'].str.upper()

# COMMAND ----------

df_dic_imagenes = pd.concat([df_nielsen_imagenes_dic,df_pricepack_imagenes_dic])
df_dic_imagenes.drop_duplicates(inplace=True)

# COMMAND ----------

df_dic_imagenes

# COMMAND ----------

# Unir el dataframe de las imagenes con el dataframe de los productos
df_images_gt = df_dic_imagenes.merge(df_images,how='left',left_on='title_image',right_on='name')
# Eliminar las columnas ['title_image','name']
df_images_gt.drop(['title_image'],axis=1,inplace=True)
# Cargar el dataframe a azure
df_images_gt["image_meta_data_hex"]=df_images_gt["image_meta_data_hex"].astype(str)
df_images_gt["image_meta_data_base64"]=df_images_gt["image_meta_data_base64"].astype(str)
df_images_gt["image_meta_data_hex"]=df_images_gt["image_meta_data_hex"].str[2:-1]
df_images_gt["image_meta_data_base64"]=df_images_gt["image_meta_data_base64"].str[2:-1]
df_images_gt["image_meta_data_hex"] = "data:image/"+df_images_gt["image_meta_data_type"]+";base64,"+df_images_gt["image_meta_data_hex"]
df_images_gt["image_meta_data_base64"] = "data:image/"+df_images_gt["image_meta_data_type"]+";base64,"+df_images_gt["image_meta_data_base64"]
azureConnection.upload_dataframe(df_images_gt,"creado_interno/pricepack/diccionario_imagenes/dic_imagenes",settings.PROCESADOS_CONTAINER_NAME)
