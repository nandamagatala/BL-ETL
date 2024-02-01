# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install fsspec
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import pandas as pd
import io
import os
import sys
import time
import logging
import fsspec

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog

# COMMAND ----------

class CleanProcess():
    def __init__(self, path_data, connection_string_data, in_container, out_container, actual_date, globallog):
        self.path_data = path_data
        self.dl_connection_data = connection_string_data
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog

    def extractFile(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection_data, container_name=self.in_container,  blob_name=path_file)
            print(path_file,self.dl_connection_data,self.in_container)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            df_raw = pd.read_parquet(self.file)
            df_all = df_raw[["SPRAS","MMSTA","MTSTB"]]
            
            df_all['prioridad'] = [2 if i == 'S' else (1 if i == 'E' else 0) for i in df_all['SPRAS']]
            
            df_all = df_all.sort_values(by=['prioridad'], ascending=False)
            
            df = df_all.drop_duplicates(subset=["MMSTA"])
            
            del df['prioridad']
            
            df.reset_index(drop=True)

            df = df[["MMSTA", "MTSTB"]]

            columns = {
                "MMSTA":"lock_status_code",
                "MTSTB":"lock_status_description",
            }
            
            df = df.rename(columns=columns)

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            # Process to save data in zona-procesados
            #df_parquet = df.to_parquet(index=False)
            df.to_parquet("memory://temp.parquet",index=False)
            with fsspec.open("memory://temp.parquet", 'rb') as file:
                df_parquet = file.read()

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_DESCRIPTION_OF_SKU_STATUS.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo de descripción de estado de material', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path_data_in = os.environ.get('BLOB_BASE_CATALOGO_DESCRIPTION_OF_MATERIAL_STATUS_IN_BELIV')
    path_data_out = os.environ.get('BLOB_BASE_CATALOGO_DESCRIPTION_OF_MATERIAL_STATUS_OUT_BELIV')
    dl_connection_data = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file_in = in_container + '/' + path_data_in + str(date.today().year) + "/" + date.today().strftime("%m") + "/" + date.today().strftime("%d") + '/T141T.parquet'
    log = GlobalLog('t141t.parquet', 'Catálogo de descripción de estado de material', dl_connection_data, log_container, log_file,'zona-procesados', 'Catálogo de descripción de estado de material')

    clean_process = CleanProcess(path_data_out, dl_connection_data, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento catálogo de descripción de estado de material', ignore=False)
    clean_process.extractFile(path_file_in)
    clean_process.processData()
    log.info('Fin de Procesamiento catálogo de descripción de estado de material', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


