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
from pyspark.sql.functions import lit, year, to_date, regexp_replace
from pyspark.sql.types import StructType, StructField, StringType, FloatType, DateType, LongType
from librarytools import GlobalLog
from clean_process import CleanProcess

# COMMAND ----------

new_column_names = [
    'invoice_code', # Order
    'sku_code', # Code
    'cases', # Quantity
    'invoice_date', # Delivery Date
    'status', # Status
    'external_customer_description', # Distributor
    'address',
    'city',
    'zipcode'
]

# COMMAND ----------

schema = StructType([
    StructField('WH City', StringType(), True),
    StructField('Order', StringType(), True),
    StructField('Date', StringType(), True),
    StructField('Ship to', StringType(), True),
    StructField('Code', StringType(), True),
    StructField('Product', StringType(), True),
    StructField('Quantity', FloatType(), True),
    StructField('Delivery Date', DateType(), True),
    StructField('Status', StringType(), True),
    StructField('Cost', StringType(), True),
    StructField('Delivery Month ', StringType(), True),
    StructField('Tier', StringType(), True),
    StructField('Carrier', StringType(), True),
    StructField('LTL/FTL', StringType(), True),
    StructField('Act Deliv', StringType(), True),  # Agregado
    StructField('Lumper', StringType(), True),
    StructField('Detention', StringType(), True),
    StructField('QTY Delivered', StringType(), True),
    StructField('Total cost', StringType(), True),
    StructField('Freight Invoice number', StringType(), True),
    StructField('Número registro', StringType(), True),
    StructField('Estatus', StringType(), True),
    StructField('Beliv WH', StringType(), True),
    StructField('Distributor', StringType(), True),
    StructField('Address', StringType(), True),
    StructField('Week Count', StringType(), True),
    StructField('State Origin', StringType(), True),
    StructField('State Destin', StringType(), True),
    StructField('State Orig', StringType(), True),
    StructField('State Dest', StringType(), True),
    StructField('City', StringType(), True),
    StructField('Zipcode', StringType(), True),
    StructField('Pallets', StringType(), True),
    StructField('Pending out', StringType(), True),
    StructField('Status out 2', StringType(), True),
    StructField('Broker', StringType(), True),
    StructField('KM', StringType(), True),
    StructField('Master Client', StringType(), True),
    StructField('Buyer email', StringType(), True),
    StructField('Buyer 2', StringType(), True),
    StructField('Appts', StringType(), True),
    StructField('Validation 1', StringType(), True),
    StructField('_corrupt_record', StringType(), True)
])

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_MP_DISPATCH_SALES')    
    env_mode = dbutils.widgets.get('ENV_MODE')
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('MP_Orders_Mod_24.csv', 'Mighty Pop Dispatch Sales', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Mighty Pop Dispatch Sales', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark(spark)

    #Se extrae, procesa y guardan las ordenes de compra de OCA
    df = clean_process.extractFiles(path, 'csv', spark, schema, {
        'multiline': True,
        'header': True
    })

    df = df.filter((df._corrupt_record.isNull()) & (df.Date.isNotNull()) & (df.Tier == '3')) 

    # Se elimina la columna '_corrupt_record'
    df = df.drop('WH City', 'Date', 'Ship to', 'Product', 'Cost', 'Delivery Month ', 'Tier', 'Carrier', 'LTL/FTL', 'Act Deliv',
                 'Lumper', 'Detention', 'QTY Delivered', 'Total cost', 'Freight Invoice number', 'Número registro', 'Estatus', 
                 'Beliv WH', 'Week Count', 'State Origin', 'State Destin', 'State Orig', 
                 'State Dest', 'Pallets', 'Pending out', 'Status out 2', 'Broker', 'KM', 
                 'Master Client', 'Buyer email', 'Buyer 2', 'Appts', 'Validation 1', '_corrupt_record')

    df = clean_process.dfChangeColumnNames(df, new_column_names)   

    df = clean_process.dfAddRequiredColumns(df)

    display(df)
    
    clean_process.saveFile(df, path)

    log.info('Fin de Procesamiento MP Dispatch Sales', ignore=False)

# COMMAND ----------

transformData()
