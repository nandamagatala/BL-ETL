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
from pyspark.sql.functions import lit, year, to_date, regexp_replace, split
from pyspark.sql.types import StructType, StructField, StringType, FloatType, DateType, LongType, IntegerType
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
    
    def dfAddRequiredColumns(self, df: DataFrame, year_column: Optional[str] = None) -> DataFrame:
        try:
            if year_column:
                df = df.select(
                    *[c for c in df.columns],
                    to_date(lit(self.actual_date), 'y/M/d').alias('ingest_date'),
                    lit(year(df[year_column])).cast(LongType()).alias('year')
                )
            else:
                df = df.select(
                    *[c for c in df.columns],
                    to_date(lit(self.actual_date), 'y/M/d').alias('ingest_date'),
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
    'time_type',
    'time_period',
    'corporate_retail_name',
    'state',
    'city',
    'county',
    'store_name',
    'store_address',
    'zip_code',
    'brand',
    'dollars',
    'yago_dollars',
    'pct_chg_yago_dollars',
    'units',
    'yago_units',
    'pct_chg_yago_units',
    'arp',
    'arp_promo_any',
    'pct_dollars_promo_any',
    'pct_units_promo_any',
    'dollars_per_store_selling',
    'units_per_store_selling',
    'avg_items_selling',
    'size',
    'pack_count'
]

# COMMAND ----------

schema = StructType([
    StructField('TIME TYPE', StringType(), True),
    StructField('TIME PERIOD', StringType(), True),
    StructField('CORPORATE RETAIL NAME', StringType(), True),
    StructField('STATE', StringType(), True),
    StructField('CITY', StringType(), True),
    StructField('COUNTY', StringType(), True),
    StructField('STORE NAME', StringType(), True),
    StructField('STORE ADDRESS', StringType(), True),
    StructField('ZIP CODE', StringType(), True),
    StructField('BRAND', StringType(), True),
    StructField('Dollars', FloatType(), True),
    StructField('Dollars, Yago', FloatType(), True),
    StructField('Dollars, % Chg, Yago', FloatType(), True),
    StructField('Units', FloatType(), True),
    StructField('Units, Yago', FloatType(), True),
    StructField('Units, % Chg, Yago', FloatType(), True),
    StructField('ARP', FloatType(), True),
    StructField('ARP, Any Promo', FloatType(), True),
    StructField('% Dols, Any Promo', FloatType(), True),
    StructField('% Units, Any Promo', FloatType(), True),
    StructField('Dollars/Store Selling', FloatType(), True),
    StructField('Units/Store Selling', FloatType(), True),
    StructField('Avg Items Selling', FloatType(), True),
    StructField('SIZE', FloatType(), True),
    StructField('PACK COUNT', IntegerType(), True),
    StructField('_corrupt_record', StringType(), True)
])

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_SPINS_ZIP_CODES')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('SPINS_ZIPCODES.xlsx', 'Spins Zip Codes', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Spins Zip Codes', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark()

    #Se extrae, procesa y guarda Spins Zip Codes
    df = clean_process.extractFiles(path, 'csv', schema, {
        'header': True
    })

    if df:
        # Se elimina la columna '_corrupt_record'
        df = df.drop('_corrupt_record')

        df = clean_process.dfChangeColumnNames(df, new_column_names)   

        # Se divide la columna de time_period en time_frame y latest_week
        split_col = split(df.time_period, ' End ')
        df = df.withColumn('time_frame', split_col.getItem(0))
        df = df.withColumn('latest_week', to_date(split_col.getItem(1), 'M/d/y'))

        # Se elimina la columna 'time_period'
        df = df.drop('time_period')

        #Se multiplica por 100 las columnas que son porcentaje
        df = df.withColumn('pct_chg_yago_dollars', df.pct_chg_yago_dollars * lit(100))
        df = df.withColumn('pct_chg_yago_units', df.pct_chg_yago_units * lit(100))
        df = df.withColumn('pct_dollars_promo_any', df.pct_dollars_promo_any * lit(100))
        df = df.withColumn('pct_units_promo_any', df.pct_units_promo_any * lit(100))

        df = clean_process.dfAddRequiredColumns(df, 'latest_week')
        
        clean_process.saveFile(df, path)
        
    else:
        msg = f'No hay ningún archivo en {in_container} para guardar en {out_container}'
        print(msg)
        log.info(msg, ignore=False)

    log.info('Fin de Procesamiento Spins Zip Codes', ignore=False)

# COMMAND ----------

transformData()
