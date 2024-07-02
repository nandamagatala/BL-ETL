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

schema_region = StructType([
    StructField('country', StringType(), True),
    StructField('mkt_tag', StringType(), True),
    StructField('mkt_tag_dict', StringType(), True)
])

# COMMAND ----------

schema_brand = StructType([
    StructField('key', StringType(), True),
    StructField('brand', StringType(), True),
    StructField('sub_brand', StringType(), True),
    StructField('brand_dict', StringType(), True),
])

# COMMAND ----------

schema_segment = StructType([
    StructField('base', StringType(), True),
    StructField('country', StringType(), True),
    StructField('segment', StringType(), True),
    StructField('brand', StringType(), True),
    StructField('sub_brand', StringType(), True),
    StructField('container', StringType(), True),
    StructField('size', StringType(), True),
    StructField('flavor', StringType(), True),
    StructField('brand_dict', StringType(), True),
    StructField('container_dict', StringType(), True),
    StructField('size_dict', StringType(), True),
    StructField('flavor_dict', StringType(), True),
    StructField('segment_dict', StringType(), True),
    StructField('main_segment_dict', StringType(), True)
])

# COMMAND ----------

schema_producer = StructType([
    StructField('producer', StringType(), True),
    StructField('brand', StringType(), True),
    StructField('producer_dict', StringType(), True)
])

# COMMAND ----------

schema_container = StructType([
    StructField('container', StringType(), True),
    StructField('brand', StringType(), True),
    StructField('size', StringType(), True),
    StructField('container_dict', StringType(), True),
    StructField('returnability_dict', StringType(), True)
])

# COMMAND ----------

schema_size = StructType([
    StructField('size', StringType(), True),
    # Size dict al ser int OTROS pasa a ser null
    StructField('size_dict', IntegerType(), True),
    StructField('unit_measurement_dict', StringType(), True),
    StructField('occasion_dict', StringType(), True)
])

# COMMAND ----------

schema_size_range = StructType([
    StructField('key', StringType(), True),
    StructField('country', StringType(), True),
    StructField('brand', StringType(), True),
    StructField('sub_brand', StringType(), True),
    StructField('size', StringType(), True),
    StructField('size_dict', IntegerType(), True),
    StructField('unit_measurement_dict', StringType(), True),
    StructField('occasion_dict', StringType(), True)
])

# COMMAND ----------

schema_flavor = StructType([
    StructField('flavor', StringType(), True),
    StructField('flavor_dict', StringType(), True)
])

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_NIELSEN_DICTIONARY_BELIV')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    print(path)
    print(dl_connection)
    print(in_container)
    print(out_container)
    print(log_container)
    print(log_container)

    actual_date = datetime.today().strftime('%Y/%m/%d')
    print(actual_date)
    print('******************')
    log = GlobalLog('Nielsen.xlsx', 'Nielsen Commercial 2021 Dictionary', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Nielsen Commercial 2021 Dictionary', ignore=False)

    #Se configura spark
    clean_process.configureSpark()
    print("+-"*50)
    #Se extrae, procesa y guarda region
    df_region = clean_process.extractFiles(path, 'excel', schema_region, {
        'header': True,
        'nullValue': 'null',
        'dataAddress': "'region'!A1"
    })

    df_region = clean_process.dfAddRequiredColumns(df_region, last_updated=True)
    df_region = df_region.replace("\xa0", " ")
    clean_process.saveFile(df_region, path + 'region/')

    #Se extrae, procesa y guarda brand
    df_brand = clean_process.extractFiles(path, 'excel', schema_brand, {
        'header': True,
        'nullValue': 'null',
        'dataAddress': "'brand'!A1"
    })

    df_brand = clean_process.dfAddRequiredColumns(df_brand, last_updated=True)
    df_brand = df_brand.replace("\xa0", " ")
    clean_process.saveFile(df_brand, path + 'brand/')

    #Se extrae, procesa y guarda segment
    df_segment = clean_process.extractFiles(path, 'excel', schema_segment, {
        'header': True,
        'nullValue': 'null',
        'dataAddress': "'segment'!A1"
    })
    print(list(df_segment.columns))
    df_segment = df_segment.drop('base','country','brand', 'sub_brand', 'container','size' , 'flavor')

    df_segment = clean_process.dfAddRequiredColumns(df_segment, last_updated=True)
    df_segment = df_segment.replace("\xa0", " ")
    clean_process.saveFile(df_segment, path + 'segment/')

    #Se extrae, procesa y guarda producer
    df_producer = clean_process.extractFiles(path, 'excel', schema_producer, {
        'header': True,
        'nullValue': 'null',
        'dataAddress': "'producer'!A1"
    })
    df_producer = clean_process.dfAddRequiredColumns(df_producer, last_updated=True)
    df_producer = df_producer.replace("\xa0", " ")
    clean_process.saveFile(df_producer, path + 'producer/')

    #Se extrae, procesa y guarda container
    df_container = clean_process.extractFiles(path, 'excel', schema_container, {
        'header': True,
        'nullValue': 'null',
        'dataAddress': "'container'!A1"
    })

    df_container = clean_process.dfAddRequiredColumns(df_container, last_updated=True)
    df_container = df_container.replace("\xa0", " ")
    clean_process.saveFile(df_container, path + 'container/')

    #Se extrae, procesa y guarda size
    df_size = clean_process.extractFiles(path, 'excel', schema_size, {
        'header': True,
        'nullValue': 'null',
        'dataAddress': "'size'!A1"
    })

    df_size = clean_process.dfAddRequiredColumns(df_size, last_updated=True)
    df_size = df_size.replace("\xa0", " ")
    clean_process.saveFile(df_size, path + 'size/')

    #Se extrae, procesa y guarda size_range
    df_size_range = clean_process.extractFiles(path, 'excel', schema_size_range, {
        'header': True,
        'nullValue': 'null',
        'dataAddress': "'size_range'!A1"
    })
    df_segment = df_segment.replace("\xa0", " ")
    #df_size_range = df_size_range.drop('key')

    df_size_range = clean_process.dfAddRequiredColumns(df_size_range, last_updated=True)
    df_size_range = df_size_range.replace(u"\xa0",u" ")
    clean_process.saveFile(df_size_range, path + 'size_range/')

    #Se extrae, procesa y guarda flavor
    df_flavor = clean_process.extractFiles(path, 'excel', schema_flavor, {
        'header': True,
        'nullValue': 'null',
        'dataAddress': "'flavor'!A1"
    })

    df_flavor = clean_process.dfAddRequiredColumns(df_flavor, last_updated=True)
    df_flavor = df_flavor.replace("\xa0", " ")
    clean_process.saveFile(df_flavor, path + 'flavor/')

    log.info('Fin de Procesamiento Nielsen Commercial 2021 Dictionary', ignore=False)

# COMMAND ----------

transformData()
