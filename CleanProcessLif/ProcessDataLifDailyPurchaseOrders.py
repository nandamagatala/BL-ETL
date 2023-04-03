# Databricks notebook source
import os
token = os.environ.get('TOKEN')
repo = os.environ.get('REPO')
branch = os.environ.get('BRANCH')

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
from datetime import datetime, timedelta
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, DateType, LongType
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
            
    def extractFiles(self, path: str, file_type: str, opts: Optional[Dict[str, Any]] = None) -> DataFrame:
        try:
            file_path = f'abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/{self.actual_date}'
            return spark.read.options(**opts).load(file_path, format=file_type)
        except Exception as e:
            self.globallog.error(
                e, optExcInfo=sys.exc_info(), exit=False)
    
    def dfAddRequiredColumns(self, df: DataFrame, path: str, year_column: str) -> DataFrame:
        try:
            df = df.select(
                *[c for c in df.columns],
                lit(self.actual_date).cast(DateType()).alias('ingest_date'),
                lit(year(df[year_column])).cast(LongType()).alias('year')
            )
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al agregar los campos requeridos {path}', optExcInfo=sys.exc_info()) 
    
    def dfChangeColumnNames(self, df: DataFrame, path: str, new_column_names: str) -> DataFrame:
        try:
            df = df.toDF(*new_column_names)
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al cambiar los nombres de las columnas {path}', optExcInfo=sys.exc_info()) 
            
    def dfLowerColumnNames(self, df: DataFrame, path: str) -> DataFrame:
        try:
            df = df.toDF(*[c.lower() for c in df.columns])
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al cambiar los nombres de las columnas a minúscula {path}', optExcInfo=sys.exc_info()) 
    
    def saveFile(self, df: DataFrame, path: str):
        try:
            file_path = f'abfss://{self.out_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/{self.actual_date}/'
            df.write.parquet(file_path, mode='overwrite')
        except Exception as e:
            self.globallog.error(
                f'Error al guardar {path}', optExcInfo=sys.exc_info())

# COMMAND ----------

schema = StructType([
    StructField('ÿþOC', IntegerType(), True),
    StructField('CANCELED', StringType(), True),
    StructField('Status OC', StringType(), True),
    StructField('DocDate', DateType(), True),
    StructField('DocDueDate', DateType(), True),
    StructField('C?digo Proveedor', StringType(), True),
    StructField(' Nombre Proveedor', StringType(), True),
    StructField('SKU', StringType(), True),
    StructField('Description', StringType(), True),
    StructField('Cantidad Solicitada', IntegerType(), True),
    StructField('Cantidad Entregada', IntegerType(), True),
    StructField('InvntryUom', StringType(), True),
    StructField('Precio BT', FloatType(), True),
    StructField('Precio AT', FloatType(), True),
    StructField('OpenQty', IntegerType(), True),
    StructField('Comments', StringType(), True),
    StructField('Cuenta', StringType(), True),
    StructField('sociedad', StringType(), True),
    StructField('report_date', DateType(), True)	
])
new_column_names = [
    'purchase_order', 
    'canceled',
    'status',
    'doc_date',
    'doc_due_date',
    'code_provider',
    'name_provider',
    'sku',
    'description',
    'requested_qty',
    'delivered_qty',
    'uom',
    'before_taxes_cost',
    'after_taxes_cost',
    'open_qty',
    'comments',
    'account',
    'society',
    'report_date'
]

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_LIF_DAILY_PURCHASE_ORDERS')
    dl_connection = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('IN_CONTAINER')
    out_container = os.environ.get('OUT_CONTAINER')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')
    
    first_date = '2023/02/07'
    last_date = datetime.strptime(first_date, '%Y/%m/%d')

    log = GlobalLog('LIF.csv', 'Lif', dl_connection, log_container, log_file, out_container, 'Lif')

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento lif', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark()

    # while True:
        
    clean_process.actual_date = last_date.strftime('%Y/%m/%d')
        
    #Se extrae, procesa y guarda lif
    df = clean_process.extractFiles(path, 'csv', {
                'schema': schema,
                'sep': '|',
                'mode': 'DROPMALFORMED',
                'encoding': 'cp1252',
                'header': True
            })
    if df:
        df_pandas = df.toPandas()
        df_pandas = df_pandasdf.iloc[1:, :]
        print(df_pandas.head())
        df = spark.createDataFrame(df_pandas, schema=schema)
        df = clean_process.dfChangeColumnNames(df, path, new_column_names)
        
        print(df.printSchema())
        print(df.show(50))
        for column in df.columns: 
            print('Column:', column)
        #     df = clean_process.dfAddRequiredColumns(df, path, 'doc_date')
        #     clean_process.saveFile(df, path)

        # if last_date.strftime('%Y/%m/%d') == actual_date: 
        #     break
        # else:
        #     last_date = last_date + timedelta(days=1)

    # #Se configura spark
    # clean_process.configureSpark()
    
    # #Se extrae, procesa y guarda lif
    # df = clean_process.extractFiles(path, schema, 'csv')
    # df = clean_process.dfChangeColumnNames(df, path, new_column_names)
    # df = clean_process.dfAddRequiredColumns(df, path, 'doc_date')
    # clean_process.saveFile(df, path)

    log.info('Fin de Procesamiento lif', ignore=False)

# COMMAND ----------

transformData()
