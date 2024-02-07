# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install Office365-REST-Python-Client
%pip install office365
%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
import pandas as pd
import numpy as np
import warnings
import binascii
import base64
import sys
import os
# Lista de Sharepoint
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.lists.list import List
from pyspark.sql.dataframe import DataFrame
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
    # RUTAS DISTRIBUIDORES
    url = "https://mariposacbc.sharepoint.com/sites/BelivData/" #os.environ.get('URL_SHAREPOINT_BELIV_DATA')
    client_id = "8d265b77-34ca-4eb8-aad2-d4ae6753abae"#os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
    client_secret = "go2J7CFE/r2ueWdY/qFBFmUIObIYXiTliOe5ej/nABw="#os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
    list_title = "Pricepack"#os.environ.get('PRICEPACK_LIST_TITLE')
    path = "pricepack/"#os.environ.get('BLOB_BASE_PRICEPACK_APP')

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d')

GLOBALLOG = GlobalLog(filename='Nielsen',
                      fuente='Procesamiento de Imágenes Pricepack',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-resultados',
                      origen='zona-crudos')

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

class SaveProcessToSharepointList():
    def __init__(self, url: str, client_id: str, client_secret: str, actual_date: str, globallog: GlobalLog):
        self.url = url
        self.client_id = client_id
        self.client_secret = client_secret
        self.actual_date = actual_date
        self.globallog = globallog
        self.ctx = None

    def configureClientContext(self):
        try:
            context_auth = AuthenticationContext(url=self.url)
            context_auth.acquire_token_for_app(client_id=self.client_id, client_secret=self.client_secret)
            self.ctx = ClientContext(self.url, context_auth)
            self.ctx.execute_query()
        except Exception as e:
            self.globallog.error(
                f'Error al configurar el cliente', optExcInfo=sys.exc_info())

    def getList(self, list_title: str) -> List:
        try:
            return self.ctx.web.lists.get_by_title(list_title)
        except Exception as e:
            self.globallog.error(
                f'Error al obtener la lista {list_title}', optExcInfo=sys.exc_info())

    def getAllItems(self, list_sharepoint: List) -> List:
        try:
            return list_sharepoint.items.get_all().execute_query()
        except Exception as e:
            self.globallog.error(
                f'Error al obtener todos los items', optExcInfo=sys.exc_info())

    def getItemsByFilter(self, list_sharepoint: List, filter_text: str) -> List:
        try:
            return list_sharepoint.items.filter(filter_text).get_all().execute_query()
        except Exception as e:
            self.globallog.error(
                f'Error al obtener items con el filtro {filter_text}', optExcInfo=sys.exc_info())

    def deleteFromList(self, list_sharepoint: List, filter_text: str):
        try:
            items = self.getItemsByFilter(list_sharepoint, filter_text)
            len_items = len(items)
            for item in items:
                item.delete_object()
            self.ctx.execute_batch()
            print(f'Items deleted count: {len_items}')
        except Exception as e:
            self.globallog.error(
                f'Error al hacer el delete en la lista', optExcInfo=sys.exc_info())    

    def insertIntoList(self, list_sharepoint: List, df: DataFrame, items_per_batch: int):
        try:
            items = df.rdd.map(lambda row: row.asDict()).collect()
            for i in range(0, len(items), items_per_batch):
                for item in items[i:i+items_per_batch]:
                    list_sharepoint.add_item(item)
                self.ctx.execute_batch()
            print(f'Items inserted count: {len(items)}')
        except Exception as e:
            self.globallog.error(
                f'Error al insertar en la lista', optExcInfo=sys.exc_info()) 

def get_items_properties(properties):
    properties['liters_000_volume'] = float(properties['liters_000_volume']) if properties['liters_000_volume'] else None
    properties['pd'] = float(properties['pd']) if properties['pd'] else None
    properties['nd'] = float(properties['nd']) if properties['nd'] else None
    properties['ptc_per_unit'] = float(properties['ptc_per_unit']) if properties['ptc_per_unit'] else None
    properties['sales_000_dolar'] = float(properties['sales_000_dolar']) if properties['sales_000_dolar'] else None
    properties['market_share'] = float(properties['market_share']) if properties['market_share'] else None
    properties['segment_share'] = float(properties['segment_share']) if properties['segment_share'] else None
    properties['units_per_case'] = float(properties['units_per_case']) if properties['units_per_case'] else None
    properties['suggested_ptc_per_unit'] = float(properties['suggested_ptc_per_unit']) if properties['suggested_ptc_per_unit'] else None
    properties['suggested_ptr_per_case'] = float(properties['suggested_ptr_per_case']) if properties['suggested_ptr_per_case'] else None
    properties['size_ad_hoc'] = float(properties['size_ad_hoc']) if properties['size_ad_hoc'] else None
    properties['elasticity'] = float(properties['elasticity']) if properties['elasticity'] else None
    properties['price_index'] = float(properties['price_index']) if properties['price_index'] else None
    return properties

# COMMAND ----------

save_process_to_sharepoint = SaveProcessToSharepointList(settings.url,
                                                         settings.client_id,
                                                         settings.client_secret,
                                                         actual_date,
                                                         GLOBALLOG)
#Se configura contexto del cliente
save_process_to_sharepoint.configureClientContext()

# Se obtiene la lista
list_sharepoint = save_process_to_sharepoint.getList(settings.list_title)

filter_text = f"EditorId ne 555409"
items = [
    get_items_properties(item.properties)
    for item in save_process_to_sharepoint.getItemsByFilter(list_sharepoint, filter_text)
]

sharepoint_list = pd.DataFrame(items)

sharepoint_list.drop(['FileSystemObjectType',
                      'Id',
                      'ServerRedirectedEmbedUri', 
                      'ServerRedirectedEmbedUrl', 
                      'ContentTypeId', 
                      'OData__ColorTag', 
                      'ComplianceAssetId', 
                      'image',
                      'ID',
                      'Created', 
                      'AuthorId',
                      'OData__UIVersionString', 
                      'Attachments',
                      'GUID'],axis=1,inplace=True)
sharepoint_list.rename(columns={'Title':'title','Packing2':'packing','Modified':'modified','EditorId':'editor_id'},inplace=True)
# Convertir las columnas period y modified a datetime
sharepoint_list['modified'] = pd.to_datetime(sharepoint_list['modified'].astype(str),errors='coerce')
sharepoint_list['period'] = pd.to_datetime(sharepoint_list['period'].astype(str),errors='coerce')
sharepoint_list['modified'] = sharepoint_list['modified'].dt.strftime('%Y-%m-%d')
sharepoint_list['period'] = sharepoint_list['period'].dt.strftime('%Y-%m-%d')

sharepoint_list['liters_000_volume'] = sharepoint_list['liters_000_volume'].astype(float)
sharepoint_list['pd'] = sharepoint_list['pd'].astype(float)
sharepoint_list['nd'] = sharepoint_list['nd'].astype(float)
sharepoint_list['ptc_per_unit'] = sharepoint_list['ptc_per_unit'].astype(float)

sharepoint_list['supply_chain'] = sharepoint_list['supply_chain'].astype(str)

sharepoint_list['size_in_ml'] = sharepoint_list['size_in_ml'].astype(float)
sharepoint_list['sales_000_dolar'] = sharepoint_list['sales_000_dolar'].astype(float)

sharepoint_list['market_share'] = sharepoint_list['market_share'].astype(float)
sharepoint_list['segment_share'] = sharepoint_list['segment_share'].astype(float)

sharepoint_list['units_per_case'] = sharepoint_list['units_per_case'].astype(float)
sharepoint_list['suggested_ptc_per_unit'] = sharepoint_list['suggested_ptc_per_unit'].astype(float)
sharepoint_list['suggested_ptr_per_case'] = sharepoint_list['suggested_ptr_per_case'].astype(float)
sharepoint_list['size_ad_hoc'] = sharepoint_list['size_ad_hoc'].astype(float)

sharepoint_list['editor_id'] = sharepoint_list['editor_id'].astype(int)
sharepoint_list['elasticity'] = sharepoint_list['elasticity'].astype(float)
sharepoint_list['price_index'] = sharepoint_list['price_index'].astype(float)

# COMMAND ----------

azureConnection.upload_dataframe(sharepoint_list,"creado_interno/pricepack/pricepack_app/pricepack_sharepoint",settings.PROCESADOS_CONTAINER_NAME)
