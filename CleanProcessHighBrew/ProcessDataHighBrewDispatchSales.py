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
from pyspark.sql.functions import lit, year, to_date, regexp_replace,col,concat
from pyspark.sql.types import StructType, StructField, StringType, FloatType, DateType, LongType
from librarytools import GlobalLog
from clean_process import CleanProcess

# COMMAND ----------

new_column_names = [
    'invoice_date', # Delivery Date
    'external_customer_description', # Distributor
    'sku_code', # Code  
    'cases', # Quantity    
    'status', # Status
    'shipped_order',
]

# COMMAND ----------

schema = StructType([
    StructField('Date', StringType(), True),
    StructField('Customer', StringType(), True),
    StructField('Sales Sheet Description', StringType(), True),
    StructField('SKU #', StringType(), True),
    StructField('QTY', FloatType(), True),
    StructField('Draft / Posted', StringType(), True),
    StructField('Shipped Order', StringType(), True),
    StructField('_corrupt_record', StringType(), True)
])

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_HB_DISPATCH_SALES')    
    env_mode = dbutils.widgets.get('ENV_MODE')
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('HB_Orders.csv', 'High Brew Dispatch Sales', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento High Brew Dispatch Sales', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark(spark)

    #Se extrae, procesa y guardan las ordenes de compra de HB
    df = clean_process.extractFiles(path, 'csv', spark, schema, {
        'multiline': True,
        'header': True
    })

    df = df.filter((df._corrupt_record.isNull()) & (df.Date.isNotNull())) 

    # Se elimina la columna '_corrupt_record'
    df = df.drop('Sales Sheet Description', '_corrupt_record')

    df = clean_process.dfChangeColumnNames(df, new_column_names)   

    df = clean_process.dfAddRequiredColumns(df)
    df = df.withColumn('sku_code', concat(lit('HBC'), col('sku_code')))

    display(df)
    
    clean_process.saveFile(df, path)

    log.info('Fin de Procesamiento High Brew Dispatch Sales', ignore=False)

# COMMAND ----------

transformData()
