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
%pip install pandas==2.1.0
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
from pyspark.sql.functions import lit, year, to_date, regexp_replace, when
from pyspark.sql.types import StructType, StructField, BooleanType, StringType, FloatType, DateType, LongType

# COMMAND ----------

# Proceso para importar librerías personales
from librarytools import GlobalLog
from clean_process import CleanProcess

# COMMAND ----------

new_columns = {
    'purchase_order': StringType(),
    'is_canceled': BooleanType(),
    'status': StringType(),
    'po_date': DateType(),
    'po_due_date': DateType(),
    'external_vendor_code': StringType(),
    'external_vendor_description': StringType(),
    'po_row_number': StringType(),
    'external_sku_code': StringType(),
    'external_sku_description': StringType(),
    'quantity_ordered': FloatType(),
    'quantity_received': FloatType(),
    'cost_before_tax': FloatType(),
    'cost_after_tax': FloatType(),
    'comments': StringType(),
    'external_account_number': StringType(),
    'business_name': StringType(),
    'report_date': DateType()
}
new_column_names = new_columns.keys()

# COMMAND ----------

schema = StructType([
    StructField('OC', StringType(), True),
    StructField('CANCELED', StringType(), True),
    StructField('Status OC', StringType(), True),
    StructField('DocDate', DateType(), True),
    StructField('DocDueDate', DateType(), True),
    StructField('C?digo Proveedor', StringType(), True),
    StructField(' Nombre Proveedor', StringType(), True),
    StructField('LineNum', StringType(), True),
    StructField('SKU', StringType(), True),
    StructField('Description', StringType(), True),
    StructField('Cantidad Solicitada', FloatType(), True),
    StructField('Cantidad Entregada', FloatType(), True),
    StructField('InvntryUom', StringType(), True),
    StructField('Precio BT', FloatType(), True),
    StructField('Precio AT', FloatType(), True),
    StructField('OpenQty', StringType(), True),
    StructField('Comments', StringType(), True),
    StructField('Cuenta', StringType(), True),
    StructField('sociedad', StringType(), True),
    StructField('report_date', DateType(), True),
    StructField('_corrupt_record', StringType(), True)
])

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_LIF_PURCHASE_ORDERS')
    dl_connection = dbutils.secrets.get(scope=ENV_MODE, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('LIF.csv', 'Lif Purchase Orders', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento lif', ignore=False)

    #Se configura spark
    clean_process.configureSpark(spark,)

    #Se extrae, procesa y guarda lif
    df = clean_process.extractFiles(path, 'csv', spark, schema, {
        'sep': '|',
        'encoding': 'UTF-16',
        'multiline': True,
        'header': True,
        'nullValue': 'NULL'
    })

    df = df.filter(df._corrupt_record.isNull())     

    # Se eliminan las columnas 'InvntryUom', 'OpenQty' y '_corrupt_record'
    df = df.drop('InvntryUom', 'OpenQty', '_corrupt_record')

    df = clean_process.dfChangeColumnNames(df, new_column_names)

    # Se cambia status 'C' -> 'Closed' y 'O' -> 'Open'
    df = df.withColumn('status', regexp_replace('status', 'C', 'Closed'))
    df = df.withColumn('status', regexp_replace('status', 'O', 'Open'))

    # Se filtra las columnas que no tengan business_name = 'GLAD' o 'NATURALISIMO'
    df = df.filter(df.business_name.isin(['GLAD', 'NATURALISIMO']))

    # Se cambia business_name 'GLAD' -> 'Glad' y 'NATURALISIMO' -> 'Naturalísimo'
    df = df.withColumn('business_name', regexp_replace('business_name', 'GLAD', 'Glad'))
    df = df.withColumn('business_name', regexp_replace('business_name', 'NATURALISIMO', 'Naturalísimo'))

    # Se cambia is_canceled 'Y' -> True y 'N' -> False
    df = df.withColumn('is_canceled', when(df.is_canceled == 'Y', True).otherwise(False))      

    df = clean_process.dfCastColumns(df, new_columns)
    df = clean_process.dfAddRequiredColumns(df, 'po_date')
    
    clean_process.saveFile(df, path)

    log.info('Fin de Procesamiento lif', ignore=False)

# COMMAND ----------

transformData()
