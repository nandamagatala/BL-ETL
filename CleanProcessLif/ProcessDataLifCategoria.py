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
            df = pd.read_excel(self.file, sheet_name="Hoja1")

#             columns = {
#                 "Sociedad":"society",
#                 "OC":"oc",
#                 "Cancelado":"cancelled",
#                 "Status OC":"status_oc",
#                 "Fecha de contabilización":"posting_date",
#                 "Año":"year",
#                 "Mes":"month",
#                 "Fecha de vencimiento":"due_date",
#                 "Código Proveedor":"vendor_code",
#                 "Nombre Proveedor":"vendor_name",
#                 "Letra":"letter",
#                 "Moneda":"currency",
#                 "Local corp":"local_copr",
#                 "Categoría":"category_1",
#                 "SKU":"sku",
#                 "Categoría SKU":"sku_category",
#                 "Descripción artículo/serv.":"item_service_description",
#                 "Categorización proveedor":"vendor_categorization",
#                 "Categoría":"category",
#                 "Subcategoría":"sub_category",
#                 "Familia":"family",
#                 "COMENTARIO":"comment",
#                 "Subfamilia":"sub_family",
#                 "Cantidad Solicitada":"requested_amount",
#                 "Cantidad Entregada":"delivered_quantity",
#                 "Unidad de medida de inventario":"inventory_unit_of_measure",
#                 "Precio BT":"bt_price",
#                 "Precio AT":"at_price",
#                 "Precio USD":"usd_price",
#                 "Cantidad abierta restante":"remaining open quantity",
#                 "Comentarios":"comments",
#                 "Concat":"concat",
#                 "Cat inicial":"initial_cat",
#                 "Subcat inicial":"inital_sub_cat",
#                 "Fam inicial":"initial_fam",
#                 "Subfam inicial":"initial_sub_fam",
#             }

#             df_raw = df_raw.rename(columns=columns)
#             df = df_raw[["sku","society","item_service_description","category","sub_category","family"]]
            
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(
                self.dl_connection)
            
            # Process to save data in zona-procesados
            df_parquet = df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(
                container=self.out_container, blob=(self.path + self.actual_date + '/LIF.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Lif', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_LIF_BELIV')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file = in_container + '/' + path + actual_date + '/LIF.xlsx'
    log = GlobalLog('LIF.xlsx', 'Lif', dl_connection, log_container, log_file, 'zona-procesados', 'Sharepoint')

    clean_process = CleanProcess(
        path, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Sharepoint', ignore=False)
    clean_process.extractFileSharepoint(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Sharepoint', ignore=False)

# COMMAND ----------

transformData()
