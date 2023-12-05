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
from pyspark.sql.functions import lit, year, to_date, when, col, lower, regexp_replace, translate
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
            
    def extractFiles(self, path: str, file_type: str, selected_columns: List[str], opts: Optional[Dict[str, Any]] = None) -> DataFrame:
        try:
            file_path = f'abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/{self.actual_date}'
            df = spark.read.options(**opts).load(file_path, format=file_type)
            # Obtener los nombres de las columnas del DataFrame resultante
            original_columns = df.columns

            # Transformar los nombres de las columnas
            transformed_columns = [
                col.lower().replace(" ", "").replace(".", "").replace("%", "")
                for col in original_columns
            ]

            # Transformar los nombres de las columnas de selected
            transformed_columns_selected = [
                col.lower().replace(" ", "").replace(".", "").replace("%", "")
                for col in selected_columns
            ]
         

            # Renombrar las columnas en el DataFrame
            df_transformed = df.toDF(*transformed_columns).select(transformed_columns_selected)

            # Puedes devolver el DataFrame con las columnas transformadas
            return df_transformed

            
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

selected_columns = [
    'IDMODELO',
    'IDMODELO2',
    'SOC_BELIV',
    'Soc_GL_VENTA',
    'Soc_GL_COSTO',
    'CTA_VOL',
    'CTA_VOL8',
    'CTA_VENTA',
    'CTA_COSTO',
    'REGRESA',
    'TIPOPRODUCTO',
    'MODELO',
    'M. Operativo',
    'M. Negocio',
    'Kit?',
    'IDBPC',
    'Días Piso',
    '% Costo',
    '% Precio',
    'Código por cobrar',
    'Código por pagar',
    'Código Sap',
    'SKU',
    'Cobro Model',
    'Sourcing',
    'Cliente',
    'Models',
    'Tipo',
    'Frente',
    'Categoría',
    'Marca',
    'Descripción',
    'Empaque'
]

# COMMAND ----------

new_column_names = [
    'id_model',
    'id_model_2',
    'soc_beliv',
    'soc_gl_sale',
    'soc_gl_cost',
    'acc_vol_cjf',
    'acc_vol_8onz',
    'acc_sale',
    'acc_cost',
    'return',
    'sku_type',
    'model',
    'operating_model',
    'business_model',
    'is_kit',
    'id_bpc',
    'floor_days',
    'percentage_cost',
    'percentage_price',
    'client_code',
    'vendor_code',
    'client_code_custom',
    'sku_code',
    'payment_model',
    'sourcing',
    'client_description',
    'models',
    'client_type',
    'sku_front',
    'sku_category',
    'sku_brand',
    'sku_description',
    'sku_packaging'
]

# COMMAND ----------

schema = StructType([
    StructField('IDMODELO', StringType(), True),
    StructField('IDMODELO2', StringType(), True),
    StructField('SOC_BELIV', StringType(), True),
    StructField('Soc_GL_VENTA', StringType(), True),
    StructField('Soc_GL_COSTO', StringType(), True),
    StructField('CTA_VOL', StringType(), True),
    StructField('CTA_VOL8', StringType(), True),
    StructField('CTA_VENTA', StringType(), True),
    StructField('CTA_COSTO', StringType(), True),
    StructField('REGRESA', StringType(), True),
    StructField('TIPOPRODUCTO', StringType(), True),
    StructField('MODELO', StringType(), True),
    StructField('M. Operativo', StringType(), True),
    StructField('M. Negocio', StringType(), True),
    StructField('Kit?', StringType(), True),
    StructField('IDBPC', StringType(), True),
    StructField('Días Piso', StringType(), True),
    StructField('% Costo', StringType(), True),
    StructField('% Precio', StringType(), True),
    StructField('Código por cobrar', StringType(), True),
    StructField('Código por pagar', StringType(), True),
    StructField('Código Sap', StringType(), True),
    StructField('SKU', StringType(), True),
    StructField('Cobro Model', StringType(), True),
    StructField('Sourcing', StringType(), True),
    StructField('Cliente', StringType(), True),
    StructField('Models', StringType(), True),
    StructField('Tipo', StringType(), True),
    StructField('Frente', StringType(), True),
    StructField('Categoría', StringType(), True),
    StructField('Marca', StringType(), True),
    StructField('Descripción', StringType(), True),
    StructField('Empaque', StringType(), True)
])

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_MODELOS_BELIV')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = '{dt.year}/{dt.month}/{dt.day}'.format(dt = datetime.now())
    
    log = GlobalLog('MODELOS.xlsx', 'Modelos Finanzas', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Modelos Finanzas', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark()

    #Se extrae, procesa y guarda Modelos Finanzas
    df = clean_process.extractFiles(path, 'excel', selected_columns, {
        'header': True,
        'dataAddress': "'DATA'!A1"
    })

    # Se cambian los nombres de todas las columnas
    df = clean_process.dfChangeColumnNames(df, new_column_names)

    df = clean_process.dfAddRequiredColumns(df, last_updated=True)
    
    clean_process.saveFile(df, path)

    #display(df)

    log.info('Fin de Procesamiento Modelos Finanzas', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


