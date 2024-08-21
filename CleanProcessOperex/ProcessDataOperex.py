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

from typing import Dict, Any, Optional, List
from datetime import datetime
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, when
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, DateType, LongType, ByteType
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
    
    def dfAddRequiredColumns(self, df: DataFrame, year_column: Optional[str] = None, last_updated: bool = False) -> DataFrame:
        try:
            calculatedColumns = [
                # ingest_date
                to_date(lit(self.actual_date), 'y/M/d').alias('ingest_date'),
                # year
                lit(year(df[year_column])).cast(LongType()).alias('year') 
                if year_column else 
                year(to_date(lit(self.actual_date), 'y/M/d')).cast(LongType()).alias('year'),
                # last_updated                
                lit(1).cast(ByteType()).alias('last_updated') 
                if last_updated else 
                None,
            ]
            df = df.select(
                *[c for c in df.columns],
                *[c for c in calculatedColumns if c is not None],
            )
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al agregar los campos requeridos', optExcInfo=sys.exc_info()) 
    
    def dfChangeColumnNames(self, df: DataFrame, new_column_names: List[str]) -> DataFrame:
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
    'id',
    'business_unit',
    'line_1',
    'line_2',
    'line_3',
    'administrator',
    'region',
    'country',
    'client_sap_code',
    'operation',
    'sku',
    'society',
    'co_ce_order_number',
    'co_ce_order_name',
    'intercompany',
    'so_gl',
    'account_number',
    'account_name',
    'id_taxes',
    'code_to_pay',
    'id_model'
]

# COMMAND ----------

schema = StructType([
    StructField('ID', StringType(), True),
    StructField('B. Unit', StringType(), True),
    StructField('Línea_1', StringType(), True),
    StructField('Línea_2', StringType(), True),
    StructField('Línea_3', StringType(), True),
    StructField('Administrador', StringType(), True),
    StructField('Región', StringType(), True),
    StructField('País', StringType(), True),
    StructField('Código_Sap', StringType(), True),
    StructField('Operación', StringType(), True),
    StructField('SKU', StringType(), True),
    StructField('Sociedad', StringType(), True),
    StructField('Ceco_Orden_Número', StringType(), True),
    StructField('Ceco_Orden_Nombre', StringType(), True),
    StructField('Intercompany', StringType(), True),
    StructField('So.GL', StringType(), True),
    StructField('Cuenta_Número', StringType(), True),
    StructField('Cuenta_Nombre', StringType(), True),
    StructField('ID Impuestos', StringType(), True),
    StructField('Código por pagar', StringType(), True),
    StructField('ID MODELO', StringType(), True)
])

# COMMAND ----------

def transformData():
    env_mode = dbutils.widgets.get('ENV_MODE') if dbutils.widgets.get('ENV_MODE') else "kvBelivDataProd"
    path = os.environ.get('BLOB_BASE_OPEREX_BELIV')
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = '{dt.year}/{dt.month}/{dt.day}'.format(dt = datetime.now())

    log = GlobalLog('OPEREX.xlsx', 'Operex Finanzas', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Operex Finanzas', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark()

    #Se extrae, procesa y guarda Operex Finanzas
    df = clean_process.extractFiles(path, 'excel', schema, {
        'header': True,
        'dataAddress': "'DATA'!A1"
    })

    # Se cambian los nombres de todas las columnas
    df = clean_process.dfChangeColumnNames(df, new_column_names)

    df = clean_process.dfAddRequiredColumns(df, last_updated=True)
    
    clean_process.saveFile(df, path)

    log.info('Fin de Procesamiento Operex Finanzas', ignore=False)

# COMMAND ----------

transformData()
