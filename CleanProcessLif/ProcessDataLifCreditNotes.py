# Databricks notebook source
# Modo de ambiente de ejecución del flujo
ENV_MODE = dbutils.widgets.get("ENV_MODE")

# COMMAND ----------

# Credenciales para instalar Library Tools
token = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-TOKEN")
repo = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-REPO")
branch = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-BRANCH")

# COMMAND ----------

# Instalación de librerías necesarias para la ejecución del flujo
%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

# Proceso para importar librerías de Python
import os
import sys
from datetime import datetime
from typing import Dict, Any, Optional

# COMMAND ----------

# Proceso para importar funciones de Spark
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, regexp_replace
from pyspark.sql.types import StructType, StructField, StringType, FloatType, DateType, LongType

# COMMAND ----------

# Proceso para importar librerías personales
from librarytools import GlobalLog
from clean_process import CleanProcess

# COMMAND ----------

new_column_names = [
    'facserie',
    'invoice_code',
    'invoice_date',
    'external_customer_code',
    'external_customer_description',
    'ship_to_code',
    'invoice_row_number',
    'external_sku_code',
    'external_sku_description',
    'quantity',
    'price',
    'total',
    'status',
    'business_name'
]

# COMMAND ----------

schema = StructType([
    StructField('DocEntry', StringType(), True),
    StructField('U_FacSerie', StringType(), True),
    StructField('DocNum', StringType(), True),
    StructField('DocDate', DateType(), True),
    StructField('CardCode', StringType(), True),
    StructField('CardName', StringType(), True),
    StructField('ShipToCode', StringType(), True),
    StructField('LineNum', StringType(), True),
    StructField('ItemCode', StringType(), True),
    StructField('Dscription', StringType(), True),
    StructField('Quantity', FloatType(), True),
    StructField('PriceAfVAT', FloatType(), True),
    StructField('Total', FloatType(), True),
    StructField('U_STATUS_NC', StringType(), True),
    StructField('U_FelSerie', StringType(), True),
    StructField('U_FelNumero', StringType(), True),
    StructField('Sociedad', StringType(), True),
    StructField('_corrupt_record', StringType(), True)
])

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_LIF_CREDIT_NOTES')
    dl_connection = dbutils.secrets.get(scope=ENV_MODE, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('LIF.csv', 'Lif Credit Notes', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento lif credit notes', ignore=False)

    #Se configura spark
    clean_process.configureSpark(spark)

    #Se extrae, procesa y guarda lif
    df = clean_process.extractFiles(path, 'csv', spark, schema, {
        'sep': '|',
        'encoding': 'UTF-16',
        'multiline': True,
        'header': True,
        'nullValue': 'NULL'
    })

    df = df.filter(df._corrupt_record.isNull())

    # Se eliminan las columnas 'DocEntry', 'U_FelNumero', 'U_FelSerie' y '_corrupt_record'
    df = df.drop('DocEntry', 'U_FelNumero', 'U_FelSerie', '_corrupt_record')

    df = clean_process.dfChangeColumnNames(df, new_column_names)

    # Se filtra las columnas que no tengan business_name = 'Glad' o 'Naturalisimo'
    df = df.filter(df.business_name.isin(['Glad', 'Naturalisimo']))

    # Se cambia business_name 'Naturalisimo' -> 'Naturalísimo'
    df = df.withColumn('business_name', regexp_replace('business_name', 'Naturalisimo', 'Naturalísimo'))

    df = clean_process.dfAddRequiredColumns(df, 'invoice_date')
    clean_process.saveFile(df, path)

    log.info('Fin de Procesamiento lif credit notes', ignore=False)

# COMMAND ----------

transformData()
