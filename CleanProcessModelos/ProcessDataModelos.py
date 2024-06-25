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
from pyspark.sql.functions import col,when,row_number
from pyspark.sql import Window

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
             # List of columns to read from the Excel file
            selected_columns = [
                'IDMODELO', 'SOC_BELIV', 'Soc_GL_VENTA', 'Soc_GL_COSTO', 'CTA_VOL', 
                'CTA_VOL8', 'CTA_VENTA', 'CTA_COSTO', 'REGRESA', 'TIPOPRODUCTO', 
                'MODELO', 'M. Operativo', 'M. Negocio', 'Kit?', 'IDBPC', 'Días Piso', 
                '% Costo', '% Precio', 'Código por cobrar', 'Código por pagar', 
                'Código Sap', 'SKU', 'Cobro Model', 'Sourcing'
            ]

            # Read the Excel file and select only the specified columns
            df = pd.read_excel(self.file, sheet_name="DATA", keep_default_na=False, usecols=selected_columns, engine='openpyxl')
            
            # Dictionary to rename the columns
            columns_to_rename = {
                'IDMODELO': 'id_model',
                'SOC_BELIV': 'soc_beliv',
                'Soc_GL_VENTA': 'soc_gl_sale',
                'Soc_GL_COSTO': 'soc_gl_cost',
                'CTA_VOL': 'acc_vol_cjf',
                'CTA_VOL8': 'acc_vol_8onz',
                'CTA_VENTA': 'acc_sale',
                'CTA_COSTO': 'acc_cost',
                'REGRESA': 'return',
                'TIPOPRODUCTO': 'sku_type',
                'MODELO': 'model',
                'M. Operativo': 'operating_model',
                'M. Negocio': 'business_model',
                'Kit?': 'is_kit',
                'IDBPC': 'id_bpc',
                'Días Piso': 'stock_days',
                '% Costo': 'percentage_cost',
                '% Precio': 'percentage_price',
                'Código por cobrar': 'unique_code_financial',
                'Código por pagar': 'vendor_code',
                'Código Sap': 'client_code_custom',
                'SKU': 'sku_code',
                'Cobro Model': 'payment_model',
                'Sourcing': 'sourcing'
            }

            # Rename the columns in the DataFrame
            df = df.rename(columns=columns_to_rename)
            df["id_model"] = df["id_model"].astype(str)
            df["acc_vol_cjf"] = df["acc_vol_cjf"].astype(str)
            df["acc_vol_8onz"] = df["acc_vol_8onz"].astype(str)
            df["acc_sale"] = df["acc_sale"].astype(str)
            df["acc_cost"] = df["acc_cost"].astype(str)
            df["is_kit"] = df["is_kit"].astype(str)
            df["stock_days"] = df["stock_days"].astype(str)
            df["percentage_cost"] = df["percentage_cost"].astype(str)
            df["percentage_price"] = df["percentage_price"].astype(str)
            df["vendor_code"] = df["vendor_code"].astype(str)
            df["sku_code"] = df["sku_code"].astype(str)
            df["payment_model"] = df["payment_model"].astype(str)
            
        

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)         
            df.to_parquet("memory://temp.parquet", engine='pyarrow', index=False)

            with fsspec.open("memory://temp.parquet", 'rb') as file:
                    df_parquet = file.read()
                    #blob_client.upload_blob(df_parquet, overwrite=True)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + self.actual_date + '/MODELOS.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            print(sys.exc_info())
            self.globallog.error(
                f'Error al procesar Modelos Finanzas', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path_data = os.environ.get('BLOB_BASE_MODELOS_BELIV')
    env_mode = dbutils.widgets.get('ENV_MODE')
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

# COMMAND ----------


