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
import pandas as pd


from typing import Dict, Any, Optional
from datetime import datetime
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, regexp_replace,col,when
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

schema_sku = StructType([
    StructField('Active/Inactive', StringType(), True),
    StructField('Item EKOS', StringType(), True),
    StructField('Material Number', StringType(), True),
    StructField('Vendor', StringType(), True),
    StructField('Category', StringType(), True),
    StructField('Product Segment Group', StringType(), True),
    StructField('FORMAT', StringType(), True),
    StructField('Product Group', StringType(), True),
    StructField('UNIT', StringType(), True),
    StructField('Packaging', StringType(), True),
    StructField('Individual Selling Unit Size', StringType(), True),
    StructField('Unit of Measure', StringType(), True),
    StructField('# of Selling Units per Case', StringType(), True),
    StructField('Description', StringType(), True),
    StructField('Item/ Flavor', StringType(), True),
    StructField('UPC 12', StringType(), True),
    StructField('GTIN', StringType(), True)
])

# COMMAND ----------

new_column_names_sku = [
    'status',
    'external_sku_description',
    'sku_code',
    'vendor',
    'category',
    'business_segment',
    'format',
    'product_group',
    'unit',
    'packaging',
    'individual_selling_unit',
    'unit_measure',
    'selling_units_per_case',
    'description',
    'item_flavor',
    'upc',
    'gtin'
]

# COMMAND ----------

def transformData():
    path = 'creado_interno/daily_sales_usa_dictionary_sku/'#os.environ.get('BLOB_BASE_DAILY_SALES_USA_DICTIONARY') + os.environ.get('DIRECTORY_MP')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('dic_usa_sku.csv', 'Daily Sales USA Dictionary SKUs', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Daily Sales USA Dictionary SKUs', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark()
    
    #Se extrae, procesa y guardan los SKU de OCA
    df = clean_process.extractFiles(path, 'csv', schema_sku, {
        'header': True
    })

    df = clean_process.dfChangeColumnNames(df, new_column_names_sku)   

    df = df.filter(df["status"].isin(["Active", "Inactive"]))

    df = df.filter(col('sku_code').isNotNull() & (col('sku_code') != 'Pending'))

    df = df.withColumn('brand', when(col('vendor') == 'Global Flavors', 'OCA')
                                .when(col('vendor') == 'Beliv LLC', 'Mighty Pop')
                                .when(col('vendor') == 'Big Easy Bucha', 'Big Easy')
                                .when(col('vendor') == 'High Brew', 'High Brew')
                                .otherwise(None))
    
    df = df.withColumn('source_name', when(col('vendor') == 'Global Flavors', 'dic_oca')
                                .when(col('vendor') == 'Beliv LLC', 'dic_mp')
                                .when(col('vendor') == 'Big Easy Bucha', 'dic_bigeasy')
                                .when(col('vendor') == 'High Brew', 'dic_hb')
                                .otherwise(None))

    
    
    df = df.filter(df['brand'].isNotNull()) 
    df = clean_process.dfAddRequiredColumns(df)

    

    display(df)   

    
    clean_process.saveFile(df, path)

    log.info('Fin de Procesamiento Daily Sales USA Dictionary SKUs', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


