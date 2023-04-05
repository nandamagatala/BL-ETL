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
from pyspark.sql.functions import lit, year, to_date, regexp_replace, when
from pyspark.sql.types import BooleanType, StringType, IntegerType, FloatType, DateType, LongType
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
                f'Error al obtener los documentos del container {self.in_container}', optExcInfo=sys.exc_info(), exit=False)
    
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

new_columns = {
    'purchase_order': StringType(),
    'canceled': BooleanType(),
    'status': StringType(),
    'po_date': DateType(),
    'expected_delivery_date': DateType(),
    'vendor_code': StringType(),
    'vendor': StringType(),
    'external_sku_code': StringType(),
    'quantity_ordered': FloatType(),
    'quantity_received': FloatType(),
    'total_cost': FloatType(),
    'comments': StringType(),
    'account_number': StringType(),
    'buisness_name': StringType(),
    'report_date': DateType()
}
new_column_names = new_columns.keys()

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_LIF_MONTHLY_PURCHASE_ORDERS')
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

    while True:
        
        clean_process.actual_date = last_date.strftime('%Y/%m/%d')

        #Se extrae, procesa y guarda lif
        df = clean_process.extractFiles(path, 'csv', opts={
            'sep': '|',
            'mode': 'DROPMALFORMED',
            'encoding': 'UTF-16',
            'multiline': True,
            'header': True
        })
        if df:
            # Se eliminan las columnas 'Precio BT' y 'OpenQty'
            df = df.drop('Description', 'InvntryUom', 'Precio BT', 'OpenQty')
            
            df = clean_process.dfChangeColumnNames(df, new_column_names)
            
            # Se elimina la primera fila 
            df = df.filter(df.status != df.collect()[0]['status'])
  
            # Se cambia status 'C' -> 'Closed' y 'O' -> 'Open'
            df = df.withColumn('status', regexp_replace('status', 'C', 'Closed'))
            df = df.withColumn('status', regexp_replace('status', 'O', 'Open'))
            
            # Se cambia status 'GLAD' -> 'Glad' y 'NATURALISIMO' -> 'Naturalísimo'
            df = df.withColumn('buisness_name', regexp_replace('buisness_name', 'GLAD', 'Glad'))
            df = df.withColumn('buisness_name', regexp_replace('buisness_name', 'NATURALISIMO', 'Naturalísimo'))
            
            # Se cambia status 'Y' -> True y 'N' -> False
            df = df.withColumn('canceled', when(df.canceled == 'Y', True).otherwise(False))      
            
            df = clean_process.dfCastColumns(df, new_columns)
            df = clean_process.dfAddRequiredColumns(df, 'po_date')
            clean_process.saveFile(df, path)

        if last_date.strftime('%Y/%m/%d') == actual_date: 
             break
        else:
             last_date = last_date + timedelta(days=1)

    # #Se configura spark
    # clean_process.configureSpark()
    
    # #Se extrae, procesa y guarda lif
    # df = clean_process.extractFiles(path, 'csv', opts={
    #     'sep': '|',
    #     'mode': 'DROPMALFORMED',
    #     'encoding': 'UTF-16',
    #     'multiline': True,
    #     'header': True
    # })
    # df = clean_process.dfChangeColumnNames(df, new_column_names)
    # df = df.filter(df.status != df.collect()[0]['status'])
    # df = clean_process.dfCastColumns(df, new_columns)
    # df = clean_process.dfAddRequiredColumns(df, 'doc_date')
    # clean_process.saveFile(df, path)

    log.info('Fin de Procesamiento lif', ignore=False)

# COMMAND ----------

transformData()
