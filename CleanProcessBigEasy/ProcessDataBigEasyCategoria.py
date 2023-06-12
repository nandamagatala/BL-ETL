# Databricks notebook source
import os
token = os.environ.get('TOKEN')
repo = os.environ.get('REPO')
branch = os.environ.get('BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from datetime import date
from pandas.tseries.offsets import DateOffset
import pandas as pd
import numpy as np
import io
import os
import sys
import time
import logging
import re
import json

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog

# COMMAND ----------

class CleanProcess():
    def __init__(self, path, connection_string, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog

    def extractFileSharepoint(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(
                conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            df = pd.read_excel(self.file, sheet_name="sku", keep_default_na=False)

#             columns = {
#                 "Vendor":"vendor_description",
#                 "Item":"sku_description",
#                 "Artículo":"item_description",
#                 "CATEGORÍA":"category_description",
#                 "SUBCATEGORÍA":"sub_category_description",
#                 "FAMILIA":"family_description",
#             }

#             df_raw = df_raw.rename(columns=columns)
#             df = df_raw[["vendor_description","sku_description","item_description","category_description","sub_category_description","family_description"]]
            
            df['sku_description'].replace('',np.nan, inplace=True)
#             df['vendor_description'].replace('',np.nan, inplace=True)
            
            df.dropna(subset=['sku_description'],inplace=True)
#             df.dropna(subset=['vendor_description'],inplace=True)
            
#             df = df.drop_duplicates(subset=['vendor_description', 'sku_description'])
            df = df.drop_duplicates(subset=['sku_description'])

            # hacer casteos a str
            df['category_description'] = df['category_description'].astype(str)
            df['sub_category_description'] = df['sub_category_description'].astype(str)
            df['family_description'] = df['family_description'].astype(str)
            df['subfamily_description'] = df['subfamily_description'].astype(str)
            
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(
                self.dl_connection)

            # Process to save data in zona-procesados
            df_parquet = df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(
                container=self.out_container, blob=(self.path + self.actual_date + '/BIG_EASY.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Big Easy', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_BIG_EASY_BELIV')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file = in_container + '/' + path + actual_date + '/BIG_EASY.xlsx'
    log = GlobalLog('BIG_EASY.xlsx', 'Big Easy', dl_connection, log_container, log_file, 'zona-procesados', 'Sharepoint')

    clean_process = CleanProcess(
        path, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Sharepoint', ignore=False)
    clean_process.extractFileSharepoint(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Sharepoint', ignore=False)

# COMMAND ----------

transformData()
