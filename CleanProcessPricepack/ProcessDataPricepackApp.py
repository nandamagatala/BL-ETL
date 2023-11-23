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

import os
import sys

from typing import Dict, Any, Optional
from datetime import datetime
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, regexp_replace, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, FloatType, DateType, LongType, IntegerType, DoubleType
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.lists.list import List

from librarytools import GlobalLog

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
    

# COMMAND ----------

class CleanProcess():
    def __init__(self, dl_connection: str, in_container: str, out_container: str, actual_date: str, globallog: GlobalLog):
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in dl_connection.split(';')) }
        self.storage_account_name = dl_connection_dict['AccountName']
        self.storage_account_access_key = dl_connection_dict['AccountKey']
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog

    def configureSpark(self):
        try:
            spark.conf.set(
                f'fs.azure.account.key.{self.storage_account_name}.dfs.core.windows.net',
                self.storage_account_access_key
            )
        except Exception as e:
            self.globallog.error(
                f'Error al configurar spark', optExcInfo=sys.exc_info())
            
    def extractFiles(self, path: str, file_type: str, schema: str = None, opts: Optional[Dict[str, Any]] = None) -> DataFrame:
        try:
            file_path = f'abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/{self.actual_date}'
            return spark.read.options(**opts).load(file_path, format=file_type, schema=schema)
        except Exception as e:
            self.globallog.error(
                f'Error al obtener los documentos del container {self.in_container}', optExcInfo=sys.exc_info())
    
    def dfAddRequiredColumns(self, df: DataFrame, year_column: str) -> DataFrame:
        try:
            df = df.select(
                *[c for c in df.columns],
                to_date(lit(self.actual_date), 'yyyy/MM/dd').alias('ingest_date'),
                lit(year(df[year_column])).cast(LongType()).alias('year')
            )
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al agregar los campos requeridos', optExcInfo=sys.exc_info()) 
    
    def dfChangeColumnNames(self, df: DataFrame, new_column_names: str) -> DataFrame:
        try:
            df = df.toDF(*new_column_names)
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al cambiar los nombres de las columnas', optExcInfo=sys.exc_info()) 
            
    def dfLowerColumnNames(self, df: DataFrame) -> DataFrame:
        try:
            df = df.toDF(*[c.lower() for c in df.columns])
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al cambiar los nombres de las columnas a minúscula', optExcInfo=sys.exc_info()) 
            
    def dfCastColumns(self, df: DataFrame, columns: Dict[str, Any]) -> DataFrame:
        try:
            for key, value in columns.items():
                df = df.withColumn(key, df[key].cast(value))
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al castear el dataframe', optExcInfo=sys.exc_info()) 
    
    def saveFile(self, df: DataFrame, path: str):
        try:
            file_path = f'abfss://{self.out_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/{self.actual_date}/'
            df.write.parquet(file_path, mode='overwrite')
        except Exception as e:
            self.globallog.error(
                f'Error al guardar {path}', optExcInfo=sys.exc_info())

# COMMAND ----------

new_column_names = [
    'title', 
    'liters_000_volume', 
    'pd', 
    'nd', 
    'ptc_per_unit', 
    'source_name', 
    'country', 
    'channel', 
    'supply_chain', 
    'category', 
    'producer', 
    'brand', 
    'size_in_ml', 
    'packaging', 
    'period',
    'sales_000_dolar',
    'market_share', 
    'segment_share', 
    'units_per_case', 
    'suggested_ptc_per_unit', 
    'suggested_ptr_per_case', 
    'size_ad_hoc',
    'image_meta_data', 
    'modified', 
    'editor_id',
    'elasticity',
    'price_index'
    
]

# COMMAND ----------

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

schema = StructType([
    StructField('FileSystemObjectType', IntegerType(), True),
    StructField('Id', IntegerType(), True),
    StructField('ServerRedirectedEmbedUri', StringType(), True), 
    StructField('ServerRedirectedEmbedUrl', StringType(), True), 
    StructField('ContentTypeId', StringType(), True), 
    StructField('Title', StringType(), True), 
    StructField('OData__ColorTag', StringType(), True), 
    StructField('ComplianceAssetId', StringType(), True), 
    StructField('liters_000_volume', DoubleType(), True), 
    StructField('pd', DoubleType(), True), 
    StructField('nd', DoubleType(), True), 
    StructField('ptc_per_unit', DoubleType(), True), 
    StructField('source_name', StringType(), True), 
    StructField('country', StringType(), True), 
    StructField('channel', StringType(), True), 
    StructField('supply_chain', StringType(), True), 
    StructField('category', StringType(), True), 
    StructField('producer', StringType(), True), 
    StructField('brand', StringType(), True), 
    StructField('size_in_ml', StringType(), True), 
    StructField('packaging', StringType(), True), 
    StructField('period', StringType(), True),
    StructField('sales_000_dolar', DoubleType(), True),
    StructField('market_share', DoubleType(), True), 
    StructField('segment_share', DoubleType(), True), 
    StructField('units_per_case', DoubleType(), True), 
    StructField('suggested_ptc_per_unit', DoubleType(), True), 
    StructField('suggested_ptr_per_case', DoubleType(), True), 
    StructField('size_ad_hoc', DoubleType(), True), 
    StructField('image', StringType(), True), 
    StructField('image_meta_data', StringType(), True),
    StructField('ID', IntegerType(), True),
    StructField('Modified', StringType(), True), 
    StructField('Created', StringType(), True), 
    StructField('AuthorId', IntegerType(), True),
    StructField('EditorId', IntegerType(), True),
    StructField('OData__UIVersionString', StringType(), True), 
    StructField('Attachments', StringType(), True),
    StructField('GUID', StringType(), True),
    StructField('elasticity', DoubleType(), True ),
    StructField('price_index', DoubleType(), True ),
])

# COMMAND ----------

def transformData():
    url = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
    client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
    client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
    list_title = os.environ.get('PRICEPACK_LIST_TITLE')
    path = os.environ.get('BLOB_BASE_PRICEPACK_APP')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog(None, 'Pricepack App', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    save_process_to_sharepoint = SaveProcessToSharepointList(url, client_id, client_secret, actual_date, log)

    log.info('Inicio de Procesamiento Pricepack App', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark()

    #Se configura contexto del cliente
    save_process_to_sharepoint.configureClientContext()

    # Se obtiene la lista
    list_sharepoint = save_process_to_sharepoint.getList(list_title)

    filter_text = f"EditorId ne 1073741822"
    items = [
        get_items_properties(item.properties) 
        for item in save_process_to_sharepoint.getItemsByFilter(list_sharepoint, filter_text)
    ]

    if len(items) > 0:

        df = spark.createDataFrame(items, schema=schema)

        # Se eliminan las columnas que no se utilizan
        df = df.drop(
            'FileSystemObjectType',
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
            'GUID'
        )

        df = clean_process.dfChangeColumnNames(df, new_column_names)

        df = df.select(
            *[c for c in df.columns if c not in ['period', 'modified']],
            to_timestamp(df['period'], "y-M-d'T'H:m:s'Z'").alias('period'),
            to_timestamp(df['modified'], "y-M-d'T'H:m:s'Z'").alias('modified')
        )

        df = clean_process.dfAddRequiredColumns(df, 'modified')

        clean_process.saveFile(df, path)

    else: 
        print(f'No hay nueva data para agregar a {out_container}')

    log.info('Fin de Procesamiento Pricepack App', ignore=False)

# COMMAND ----------

transformData()
