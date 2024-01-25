# Databricks notebook source
import os
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas==2.1.0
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
    def __init__(self, path_apex, path_data, connection_string_apex, connection_string_data, in_container, out_container, actual_date, globallog):
        self.path_apex = path_apex
        self.path_data = path_data
        self.dl_connection_apex = connection_string_apex
        self.dl_connection_data = connection_string_data
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog

    def extractFile(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection_apex, container_name=self.in_container,  blob_name=path_file)
            print(path_file,self.dl_connection_apex,self.in_container)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            df = pd.read_parquet(self.file)
            df = df[[
                "VKORG"
                ,"WAERS"
                ,"BUKRS"
                ,"VKOAU"
                ,"KUNNR"
                ,"VKOKL"
                ,"EKORG"
                ,"EKGRP"
                ,"LIFNR"
                ,"WERKS"
                ,"BSART"
                ,"BSTYP"
                ,"BWART"
                ,"LGORT"
                ,"MWSKZ"
            ]]          
            
            columns = {
                "VKORG":"sales_organization_code"
                ,"WAERS":"currency"
                ,"BUKRS":"sales_organization_partnership"
                ,"VKOAU":"sales_organization_or_sales_document_type_or_sales_area"
                ,"KUNNR":"client_code"
                ,"VKOKL":"sales_organization_calendar"
                ,"EKORG":"purchasing_organization"
                ,"EKGRP":"shopping_group"
                ,"LIFNR":"vendor_or_creditor_account_number"
                ,"WERKS":"center"
                ,"BSART":"order_class"
                ,"BSTYP":"purchasing_document_type"
                ,"BWART":"movement_type"
                ,"LGORT":"store"
                ,"MWSKZ":"tax_code_for_business_documents"
            }
            
            df = df.rename(columns=columns)

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            # Process to save data in zona-procesados
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/ORGANIZACIONES_VENTAS.parquet'))

            df.to_parquet("memory://temp.parquet",index=False)
            with fsspec.open("memory://temp.parquet", 'rb') as file:
                df_parquet = file.read()
                blob_client.upload_blob(df_parquet, overwrite=True)

        except Exception as e:
            self.globallog.error(
                f'Error al procesar organizaciones ventas', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path_apex = os.environ.get('BLOB_BASE_ORGANIZACIONES_VENTAS_APEX')
    path_data = os.environ.get('BLOB_BASE_ORGANIZACIONES_VENTAS_BELIV')
    dl_connection_apex = os.environ.get('DLBELIVAPEX_CONNECTION')
    dl_connection_data = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file_apex = in_container + '/' + path_apex + 'bf_tvko.parquet'
    log = GlobalLog('bf_tvko.parquet', 'organizaciones ventas', dl_connection_data, log_container, log_file, 'zona-procesados', 'organizaciones ventas')

    clean_process = CleanProcess(path_apex, path_data, dl_connection_apex, dl_connection_data, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento organizaciones ventas', ignore=False)
    clean_process.extractFile(path_file_apex)
    clean_process.processData()
    log.info('Fin de Procesamiento organizaciones ventas', ignore=False)

# COMMAND ----------

transformData()
