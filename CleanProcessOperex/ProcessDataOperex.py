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
from clean_process import CleanProcess

# COMMAND ----------

class CleanClass(CleanProcess):
    #__init__(self, dl_connection, in_container, out_container, actual_date, global_log):
    def __init__(self, dl_connection: str, in_container: str, out_container: str, actual_date: str, globallog: GlobalLog):
        super().__init__(dl_connection,in_container, out_container, actual_date, globallog)
            
    def extractExcel(self, path: str, schema=None, opts: Optional[Dict[str, Any]] = None) -> DataFrame:
        try:
            file_path = f'abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{path}{self.actual_date}/OPEREX.xlsx'
            return spark.read.format('com.crealytics.spark.excel').options(**opts).load(file_path)
        except Exception as e:
            self.globallog.error(
                f'Error al obtener los documentos del container {self.in_container}', optExcInfo=sys.exc_info())

# COMMAND ----------

new_column_names = [
    'id',
    'business_unit',
    'line_1',
    'line_2',
    'line_3',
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
    'administrator',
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
])

# COMMAND ----------

def transformData():
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    
    path = os.environ.get('BLOB_BASE_OPEREX_BELIV')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = '{dt.year}/{dt.month}/{dt.day}'.format(dt = datetime.now())

    log = GlobalLog('OPEREX.xlsx', 'Operex Finanzas', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanClass(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Operex Finanzas', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark(spark)
    
    df = clean_process.extractExcel(path, schema, {
        'header': True,
        'dataAddress': "'DATA'!A1"
    })

    df = df.withColumn("Administrador", lit("#N/A"))
    df = df.withColumn("ID Impuestos", lit(None).cast("string"))
    df = df.withColumn("Código por pagar", lit(None).cast("string"))
    df = df.withColumn("ID MODELO", lit(None).cast("string"))

    # Se cambian los nombres de todas las columnas
    df = clean_process.dfChangeColumnNames(df, new_column_names)

    df = df.withColumn('ingest_date', to_date(lit(actual_date), 'y/M/d'))
    df = df.withColumn('year',year(to_date(lit(actual_date), 'y/M/d')).cast(LongType()))
    df = df.withColumn('last_updated', lit(1).cast(ByteType()))

    print(df.columns)
    print(path)
    clean_process.saveFile(df, path)

    log.info('Fin de Procesamiento Operex Finanzas', ignore=False)

# COMMAND ----------

transformData()
