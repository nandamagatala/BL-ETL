# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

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
from pyspark.sql.functions import lit, year, to_date, regexp_replace
from pyspark.sql.types import StructType, StructField, StringType, FloatType, DateType, LongType
from librarytools import GlobalLog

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
    
    def dfAddRequiredColumns(self, df: DataFrame, year_column: Optional[str] = None) -> DataFrame:
        try:
            if year_column:
                df = df.select(
                    *[c for c in df.columns],
                    to_date(lit(self.actual_date), 'yyyy/MM/dd').alias('ingest_date'),
                    lit(year(df[year_column])).cast(LongType()).alias('year')
                )
            else:
                df = df.select(
                    *[c for c in df.columns],
                    to_date(lit(self.actual_date), 'yyyy/MM/dd').alias('ingest_date'),
                )
                df = df.select(
                    *[c for c in df.columns],
                    lit(year(df.ingest_date)).cast(LongType()).alias('year')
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
    'invoice_code', # Order
    'sku_code', # Code
    'cases', # Quantity
    'invoice_date', # Delivery Date
    'status', # Status
    'external_customer_description', # Distributor
    'address',
    'city',
    'zipcode'
]

# COMMAND ----------

schema = StructType([
    StructField('WH City', StringType(), True),
    StructField('Order', StringType(), True),
    StructField('Date', StringType(), True),
    StructField('Ship to', StringType(), True),
    StructField('Code', StringType(), True),
    StructField('Product', StringType(), True),
    StructField('Quantity', FloatType(), True),
    StructField('Delivery Date', DateType(), True),
    StructField('Status', StringType(), True),
    StructField('Cost', StringType(), True),
    StructField('Delivery Month ', StringType(), True),
    StructField('Tier', StringType(), True),
    StructField('Carrier', StringType(), True),
    StructField('LTL/FTL', StringType(), True),
    StructField('Act Deliv', StringType(), True),  # Agregado
    StructField('Lumper', StringType(), True),
    StructField('Detention', StringType(), True),
    StructField('QTY Delivered', StringType(), True),
    StructField('Total cost', StringType(), True),
    StructField('Freight Invoice number', StringType(), True),
    StructField('Número registro', StringType(), True),
    StructField('Estatus', StringType(), True),
    StructField('Beliv WH', StringType(), True),
    StructField('Distributor', StringType(), True),
    StructField('Address', StringType(), True),
    StructField('Week Count', StringType(), True),
    StructField('State Origin', StringType(), True),
    StructField('State Destin', StringType(), True),
    StructField('State Orig', StringType(), True),
    StructField('State Dest', StringType(), True),
    StructField('City', StringType(), True),
    StructField('Zipcode', StringType(), True),
    StructField('Pallets', StringType(), True),
    StructField('Pending out', StringType(), True),
    StructField('Status out 2', StringType(), True),
    StructField('Broker', StringType(), True),
    StructField('KM', StringType(), True),
    StructField('Master Client', StringType(), True),
    StructField('Buyer email', StringType(), True),
    StructField('Buyer 2', StringType(), True),
    StructField('Appts', StringType(), True),
    StructField('Validation 1', StringType(), True),
    StructField('_corrupt_record', StringType(), True)
])

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_MP_DISPATCH_SALES')    
    env_mode = dbutils.widgets.get('ENV_MODE')
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('MP_Orders_Mod_24.csv', 'Mighty Pop Dispatch Sales', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Mighty Pop Dispatch Sales', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark()

    #Se extrae, procesa y guardan las ordenes de compra de OCA
    df = clean_process.extractFiles(path, 'csv', schema, {
        'multiline': True,
        'header': True
    })

    df = df.filter((df._corrupt_record.isNull()) & (df.Date.isNotNull()) & (df.Tier == '3')) 

    # Se elimina la columna '_corrupt_record'
    df = df.drop('WH City', 'Date', 'Ship to', 'Product', 'Cost', 'Delivery Month ', 'Tier', 'Carrier', 'LTL/FTL', 'Act Deliv',
                 'Lumper', 'Detention', 'QTY Delivered', 'Total cost', 'Freight Invoice number', 'Número registro', 'Estatus', 
                 'Beliv WH', 'Week Count', 'State Origin', 'State Destin', 'State Orig', 
                 'State Dest', 'Pallets', 'Pending out', 'Status out 2', 'Broker', 'KM', 
                 'Master Client', 'Buyer email', 'Buyer 2', 'Appts', 'Validation 1', '_corrupt_record')

    df = clean_process.dfChangeColumnNames(df, new_column_names)   

    df = clean_process.dfAddRequiredColumns(df)

    display(df)
    
    clean_process.saveFile(df, path)

    log.info('Fin de Procesamiento MP Dispatch Sales', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------


