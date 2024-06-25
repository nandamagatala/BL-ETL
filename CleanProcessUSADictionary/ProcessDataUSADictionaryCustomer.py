# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas==2.1.0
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
            
    def extractFiles(self, path: str,source: str,  file_type: str, schema: str = None, opts: Optional[Dict[str, Any]] = None) -> DataFrame:
        try:
            file_path = f'abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/{self.actual_date}/{source}.csv'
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


new_column_names_customers = [
    'external_customer_description',
    'division',
    'channel',
    'national_group',
    'group_to'
]

# COMMAND ----------


schema_customers = StructType([
    StructField('Code', StringType(), True),
    StructField('Name', StringType(), True),
    StructField('Division', StringType(), True),
    StructField('Channel', StringType(), True),
    StructField('National Group', StringType(), True),
    StructField('Group To', StringType(), True),
    StructField('_corrupt_record', StringType(), True)
])

schema_hb = StructType([
    StructField('Business Unit', StringType(), True),
    StructField('Business Segment', StringType(), True),
    StructField('Brand', StringType(), True),
    StructField('Product Brand', StringType(), True),
    StructField('Sales Sheet Description', StringType(), True),
    StructField('Product Family', StringType(), True),
    StructField('AOP Pack Group', StringType(), True),
    StructField('Division', StringType(), True),
    StructField('Channel', StringType(), True),
    StructField('UPC', StringType(), True),
    StructField('GTIN', StringType(), True),
    StructField('SKU #', StringType(), True),
    StructField('Sales Sheet Sku#', StringType(), True),
    StructField('No', StringType(), True),
    StructField('Customer', StringType(), True),
    StructField('National Group', StringType(), True),
    StructField('Group To', StringType(), True),
    StructField('_corrupt_record', StringType(), True)
])

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_USA_DICTIONARY_CUSTOMER')
    bigeasy_dir = os.environ.get('DIRECTORY_BIGEASY')
    mp_dir = os.environ.get('DIRECTORY_MP')
    oca_dir = os.environ.get('DIRECTORY_OCA')
    hb_dir = os.environ.get('DIRECTORY_HB')
    env_mode = dbutils.widgets.get('ENV_MODE')
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('dic_bigeasy.xlsx', 'Daily Sales USA Dictionary Customer', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Daily Sales USA Dictionary Customer', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark()

    #BIG EASY  
    #Se extrae, procesa y guardan los Customers de Big Easy
    df = clean_process.extractFiles(path,'dic_bigeasy', 'csv', schema_customers, {
        'header': True
    })

    df = df.filter(df._corrupt_record.isNull() | df.Name.isNotNull()) 

    # Se elimina la columna '_corrupt_record'
    df = df.drop('Code', '_corrupt_record')

    df = clean_process.dfChangeColumnNames(df, new_column_names_customers)   

    df = clean_process.dfAddRequiredColumns(df)

    df = df.select(
        *[c for c in df.columns],
        lit('dic_bigeasy').alias('source_name')
    )

    clean_process.saveFile(df, path + bigeasy_dir)

    #OCA
    #Se extrae, procesa y guardan los Customers de OCA
    df = clean_process.extractFiles(path,'dic_oca', 'csv', schema_customers, {
        'header': True
    })

    df = df.filter(df._corrupt_record.isNull() | df.Name.isNotNull()) 

    # Se elimina la columna '_corrupt_record'
    df = df.drop('Code', '_corrupt_record')

    df = clean_process.dfChangeColumnNames(df, new_column_names_customers)   

    df = clean_process.dfAddRequiredColumns(df)

    df = df.select(
        *[c for c in df.columns],
        lit('dic_oca').alias('source_name')
    )

    clean_process.saveFile(df, path + oca_dir)

    #Mighty Pop
    #Se extrae, procesa y guardan los Customers de Mighty Pop
    df = clean_process.extractFiles(path,'dic_mp', 'csv', schema_customers, {
        'header': True
    })

    df = df.filter(df._corrupt_record.isNull() | df.Name.isNotNull()) 

    # Se elimina la columna '_corrupt_record'
    df = df.drop('Code', '_corrupt_record')

    df = clean_process.dfChangeColumnNames(df, new_column_names_customers)   

    df = clean_process.dfAddRequiredColumns(df)

    df = df.select(
        *[c for c in df.columns],
        lit('dic_mp').alias('source_name')
    )

    clean_process.saveFile(df, path + mp_dir)

    #High Brew
    #Se extrae, procesa y guardan los Customers de High Brew
    df = clean_process.extractFiles(path,'dic_hb', 'csv', schema_hb, {
        'header': True
    })
    
    df = df.filter(df._corrupt_record.isNull() | df.Customer.isNotNull()) 
    
    # Se elimina la columna '_corrupt_record'
    df = df.drop('Business Unit', 'Business Segment', 'Brand', 'Product Brand', 'Sales Sheet Description', 'Product Family', 
                 'AOP Pack Group','UPC', 'GTIN', 'SKU #', 'Sales Sheet Sku#','No','_corrupt_record')
    column_order = ['Customer', 'Division', 'Channel', 'National Group', 'Group To']
    df = df.select(column_order + [col for col in df.columns if col not in column_order])

    df = clean_process.dfChangeColumnNames(df, new_column_names_customers)   

    df = clean_process.dfAddRequiredColumns(df)

    df = df.select(
        *[c for c in df.columns],
        lit('dic_hb').alias('source_name')
    )

    clean_process.saveFile(df, path + hb_dir)

    log.info('Fin de Procesamiento Daily Sales USA Dictionary Customer', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


