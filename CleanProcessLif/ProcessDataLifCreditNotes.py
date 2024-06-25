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
            #file_path = f'abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/2023/06/01'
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
    'facserie',
    'invoice_code',
    'invoice_date',
    'external_customer_code',
    'external_customer_description',
    'ship_to_code',
    'invoice_row_number',
    'external_sku_code',
    'external_sku_description',
    'quantity',
    'price',
    'total',
    'status',
    'business_name'
]

# COMMAND ----------

schema = StructType([
    StructField('DocEntry', StringType(), True),
    StructField('U_FacSerie', StringType(), True),
    StructField('DocNum', StringType(), True),
    StructField('DocDate', DateType(), True),
    StructField('CardCode', StringType(), True),
    StructField('CardName', StringType(), True),
    StructField('ShipToCode', StringType(), True),
    StructField('LineNum', StringType(), True),
    StructField('ItemCode', StringType(), True),
    StructField('Dscription', StringType(), True),
    StructField('Quantity', FloatType(), True),
    StructField('PriceAfVAT', FloatType(), True),
    StructField('Total', FloatType(), True),
    StructField('U_STATUS_NC', StringType(), True),
    StructField('U_FelSerie', StringType(), True),
    StructField('U_FelNumero', StringType(), True),
    StructField('Sociedad', StringType(), True),
    StructField('_corrupt_record', StringType(), True)
])

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_LIF_CREDIT_NOTES')
    env_mode = dbutils.widgets.get('ENV_MODE')
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('LIF.csv', 'Lif Credit Notes', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento lif credit notes', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark()

    #Se extrae, procesa y guarda lif
    df = clean_process.extractFiles(path, 'csv', schema, {
        'sep': '|',
        'encoding': 'UTF-16',
        'multiline': True,
        'header': True,
        'nullValue': 'NULL'
    })

    df = df.filter(df._corrupt_record.isNull())    

    # Se eliminan las columnas 'DocEntry', 'U_FelNumero', 'U_FelSerie' y '_corrupt_record'
    df = df.drop('DocEntry', 'U_FelNumero', 'U_FelSerie', '_corrupt_record')

    df = clean_process.dfChangeColumnNames(df, new_column_names)

    # Se filtra las columnas que no tengan business_name = 'Glad' o 'Naturalisimo'
    df = df.filter(df.business_name.isin(['Glad', 'Naturalisimo']))

    # Se cambia business_name 'Naturalisimo' -> 'Naturalísimo'
    df = df.withColumn('business_name', regexp_replace('business_name', 'Naturalisimo', 'Naturalísimo'))

    df = clean_process.dfAddRequiredColumns(df, 'invoice_date')
    clean_process.saveFile(df, path)

    log.info('Fin de Procesamiento lif credit notes', ignore=False)

# COMMAND ----------

transformData()
