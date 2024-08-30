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

import pandas as pd
import fsspec
import io
import os
import sys
import time
import logging

from datetime import date
from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog
from pandas_methods import rename_dataframe_columns
from azureconnection import AzureConnection
from pyspark.sql.functions import col,when,row_number
from pyspark.sql import Window

# COMMAND ----------

# List of columns to read from the Excel file
selected_columns = [
    'IDMODELO', 'SOC_BELIV', 'Soc_GL_VENTA', 'Soc_GL_COSTO', 'CTA_VOL', 
    'CTA_VOL8', 'CTA_VENTA', 'CTA_COSTO', 'REGRESA', 'TIPOPRODUCTO', 
    'MODELO', 'M. Operativo', 'M. Negocio', 'Kit?', 'IDBPC', 'Días Piso', 
    '% Costo', '% Precio', 'Código por cobrar', 'Código por pagar', 
    'Código Sap', 'SKU', 'Cobro Model', 'Sourcing'
]

# COMMAND ----------

# Dictionary to rename the columns
columns_to_rename = {
    'IDMODELO': ['id_model',str],
    'SOC_BELIV': ['soc_beliv', str],
    'Soc_GL_VENTA': ['soc_gl_sale',str],
    'Soc_GL_COSTO': ['soc_gl_cost',str],
    'CTA_VOL': ['acc_vol_cjf',str],
    'CTA_VOL8': ['acc_vol_8onz',str],
    'CTA_VENTA': ['acc_sale',str],
    'CTA_COSTO': ['acc_cost', str],
    'REGRESA': ['return',str],
    'TIPOPRODUCTO': ['sku_type',str],
    'MODELO': ['model',str],
    'M. Operativo': ['operating_model',str],
    'M. Negocio': ['business_model',str],
    'Kit?': ['is_kit', str],
    'IDBPC': ['id_bpc',str],
    'Días Piso': ['stock_days', str],
    '% Costo': ['percentage_cost', str],
    '% Precio': ['percentage_price', str],
    'Código por cobrar': ['unique_code_financial',str],
    'Código por pagar': ['vendor_code', str],
    'Código Sap': ['client_code_custom',str],
    'SKU': ['sku_code', str],
    'Cobro Model': ['payment_model', str],
    'Sourcing': ['sourcing',str]
}

# COMMAND ----------

class CleanProcess():
    def __init__(self, path, dl_connection, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection = dl_connection      
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog

    def extractFileSharepoint(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            azureConnect = AzureConnection(self.dl_connection)
            # Read the Excel file and select only the specified columns
            df = pd.read_excel(self.file, sheet_name="DATA", keep_default_na=False, usecols=selected_columns, engine='openpyxl')

            # Rename and cast the columns in the DataFrame
            df = rename_dataframe_columns(df, columns_to_rename)

            full_path = f'{self.paht}{self.actual_date}/MODELOS'            
            azureConnect.upload_dataframe(df, self.out_container, full_path)            
        except Exception as e:
            print(sys.exc_info())
            self.globallog.error(
                f'Error al procesar Modelos Finanzas', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
    path_data = os.environ.get('BLOB_BASE_MODELOS_BELIV')
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = '{dt.year}/{dt.month}/{dt.day}'.format(dt = datetime.now())    
    path_file = in_container + '/' + path_data + actual_date + '/MODELOS.xlsx'
    log = GlobalLog('MODELOS.xlsx', 'Modelos Finanzas', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(path_data, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Modelos Finanzas', ignore=False)
    clean_process.extractFileSharepoint(path_file)
    clean_process.processData()
    log.info('Fin de Modelos Finanzas', ignore=False)

# COMMAND ----------

transformData()
