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
from datetime import datetime
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, regexp_replace, when
from pyspark.sql.types import StructType, StructField, BooleanType, StringType, FloatType, DateType, LongType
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
    'is_canceled': BooleanType(),
    'status': StringType(),
    'po_date': DateType(),
    'po_due_date': DateType(),
    'external_vendor_code': StringType(),
    'external_vendor_description': StringType(),
    'external_sku_code': StringType(),
    'external_sku_description': StringType(),
    'quantity_ordered': FloatType(),
    'quantity_received': FloatType(),
    'cost_before_tax': FloatType(),
    'cost_after_tax': FloatType(),
    'comments': StringType(),
    'external_account_number': StringType(),
    'business_name': StringType(),
    'report_date': DateType()
}
new_column_names = new_columns.keys()

# COMMAND ----------

schema = StructType([
    StructField('OC', StringType(), True),
    StructField('CANCELED', StringType(), True),
    StructField('Status OC', StringType(), True),
    StructField('DocDate', DateType(), True),
    StructField('DocDueDate', DateType(), True),
    StructField('C?digo Proveedor', StringType(), True),
    StructField(' Nombre Proveedor', StringType(), True),
    StructField('SKU', StringType(), True),
    StructField('Description', StringType(), True),
    StructField('Cantidad Solicitada', FloatType(), True),
    StructField('Cantidad Entregada', FloatType(), True),
    StructField('InvntryUom', StringType(), True),
    StructField('Precio BT', FloatType(), True),
    StructField('Precio AT', FloatType(), True),
    StructField('OpenQty', StringType(), True),
    StructField('Comments', StringType(), True),
    StructField('Cuenta', StringType(), True),
    StructField('sociedad', StringType(), True),
    StructField('report_date', DateType(), True),
    StructField('_corrupt_record', StringType(), True)
])

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_LIF_PURCHASE_ORDERS')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('LIF.csv', 'Lif Purchase Orders', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento lif', ignore=False)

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
    
    #Se obtiene la data corrupta para limpiarla y agregarla de nuevo al dataframe
    df_corrupt = df.filter(df._corrupt_record.isNotNull() & ~df['Status OC'].contains('-'))

    df = df.filter(df._corrupt_record.isNull())

    data_restored = []
    for row in df_corrupt.rdd.map(lambda x: x[19]).collect():
        row_data = row.split('|')

        while not (row_data[17] in ['GLAD', 'NATURALISIMO'] or len(row_data) == 19):
            row_data[15] = row_data[15] + '|' + row_data[16]
            del row_data[16]

        if row_data[17] in ['GLAD', 'NATURALISIMO'] and len(row_data) == 19:
            row_data[3] = datetime.strptime(row_data[3],'%Y-%m-%d %H:%M:%S.%f')
            row_data[4] = datetime.strptime(row_data[4],'%Y-%m-%d %H:%M:%S.%f')
            row_data[9] = float(row_data[9])
            row_data[10] = float(row_data[10])
            row_data[12] = float(row_data[12])
            row_data[13] = float(row_data[13])
            row_data[18] = datetime.strptime(row_data[18],'%Y-%m-%d %H:%M:%S.%f')
            row_data.append(None)
            data_restored.append(row_data)

    if len(data_restored) > 0:
        df_restored = spark.createDataFrame(data=data_restored, schema=schema)
        df = df.union(df_restored)      

    # Se eliminan las columnas 'InvntryUom', 'OpenQty' y '_corrupt_record'
    df = df.drop('InvntryUom', 'OpenQty', '_corrupt_record')

    df = clean_process.dfChangeColumnNames(df, new_column_names)

    # Se cambia status 'C' -> 'Closed' y 'O' -> 'Open'
    df = df.withColumn('status', regexp_replace('status', 'C', 'Closed'))
    df = df.withColumn('status', regexp_replace('status', 'O', 'Open'))

    # Se filtra las columnas que no tengan business_name = 'GLAD' o 'NATURALISIMO'
    df = df.filter(df.business_name.isin(['GLAD', 'NATURALISIMO']))

    # Se cambia business_name 'GLAD' -> 'Glad' y 'NATURALISIMO' -> 'Naturalísimo'
    df = df.withColumn('business_name', regexp_replace('business_name', 'GLAD', 'Glad'))
    df = df.withColumn('business_name', regexp_replace('business_name', 'NATURALISIMO', 'Naturalísimo'))

    # Se cambia is_canceled 'Y' -> True y 'N' -> False
    df = df.withColumn('is_canceled', when(df.is_canceled == 'Y', True).otherwise(False))      

    df = clean_process.dfCastColumns(df, new_columns)
    df = clean_process.dfAddRequiredColumns(df, 'po_date')
    
    clean_process.saveFile(df, path)

    log.info('Fin de Procesamiento lif', ignore=False)

# COMMAND ----------

transformData()
