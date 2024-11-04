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
    def __init__(self, path, connection_prod_string, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection_prod = connection_prod_string        
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog

    def extractFileSharepoint(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection_prod, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            columns = {
                "Material":"sku",
                "Descripción_B":"description",
                "Categoría":"category",
                "Abr. Categoría":"abr_category",
                "Sub-Categoría":"sub_category",
                "SKU_SCAT":"sku_scat",
                "Cluster 3X":"cluster_3x",
                "Frentes":"fronts",
                "Marca":"brand",
                "Sabor":"flavor",
                "Material BPC":"sku_bpc",
                "Clas":"class",
                "Contenido":"content",
                "UM":"um",
                "Tamaño":"size",
                "Envase":"packaging",
                "Composición":"composition",
                "Modelo POT":"pot_model",
                "Factor":"factor",
                "Unidades_B":"units_per_case",
                "Franquiciador":"franchisor",
                "Owner":"owner",
                "Planta":"manufactures",
                "Segmento":"segment",
                "Cluster Cat":"category_cluster",
                "TIPO":"type",
            }
            df = pd.read_excel(self.file, sheet_name="DATA", keep_default_na=False, usecols=list(columns.keys()), engine='openpyxl')       
                        
            df = df.rename(columns=columns)
            
            # remove row where condition is sku == 'Material'
            print(len(df))
            df = df[df.sku != 'Material'].copy()
            
            df["sku"] = df["sku"].astype(str)
            df["description"] = df["description"].astype(str)
            df["category"] = df["category"].astype(str).apply(lambda x: x.upper())
            df["abr_category"] = df["abr_category"].astype(str).apply(lambda x: x.upper())
            df["sub_category"] = df["sub_category"].astype(str).apply(lambda x: x.upper())
            df["sku_scat"] = df["sku_scat"].astype(str).apply(lambda x: x.upper())
            df["cluster_3x"] = df["cluster_3x"].astype(str).apply(lambda x: x.upper())
            df["fronts"] = df["fronts"].astype(str).apply(lambda x: x.upper())
            df["brand"] = df["brand"].astype(str).apply(lambda x: x.upper())

            df["flavor"] = df["flavor"].astype(str).apply(lambda x: x.upper())
            df["sku_bpc"] = df["sku_bpc"].astype(str)
            df["class"] = df["class"].astype(str).apply(lambda x: x.upper())
            df["content"] = df["content"].astype(str)
            df["um"] = df["um"].astype(str)
            df["size"] = df["size"].astype(str).apply(lambda x: x.upper())
            df["packaging"] = df["packaging"].astype(str).apply(lambda x: x.upper())
            df["composition"] = df["composition"].astype(str)
            df["pot_model"] = df["pot_model"].astype(str).apply(lambda x: x.upper())
            df["factor"] = df["factor"].astype(str).apply(lambda x: x.upper())
            df["units_per_case"] = df["units_per_case"].astype(str).apply(lambda x: x.upper())
            df["franchisor"] = df["franchisor"].astype(str).apply(lambda x: x.upper())
            df["owner"] = df["owner"].astype(str).apply(lambda x: x.upper())
            df["manufactures"] = df["manufactures"].astype(str).apply(lambda x: x.upper())
            df["segment"] = df["segment"].astype(str).apply(lambda x: x.upper())
            df["category_cluster"] = df["category_cluster"].astype(str).apply(lambda x: x.upper())
            df["type"] = df["type"].astype(str).apply(lambda x: x.upper())
            
            # remove empty rows
            df_empty_rows = df[(df['sku'] == '') | (df['description'] == '')].copy()
            count = len(df_empty_rows)
            print(count)
            if count > 0:
                df = df[(df['sku'] != '') & (df['description'] != '')].copy()
                self.globallog.info(f'Se removieron {count} filas', ignore=False)
                print(df_empty_rows)
                
            print(len(df))

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_prod)         
            df.to_parquet("memory://temp.parquet", engine='pyarrow', index=False)

            with fsspec.open("memory://temp.parquet", 'rb') as file:
                    df_parquet = file.read()

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + self.actual_date + '/SKU_FINANZAS.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            print(sys.exc_info())
            self.globallog.error(
                f'Error al procesar SKU Finanzas', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"

    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    path_data = os.environ.get('BLOB_BASE_SKU_BELIV')   
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file = f'{in_container}/{path_data}{actual_date}/SKU.xlsx'
    print(path_file)
    log = GlobalLog('SKU.xlsx', 'SKU Finanzas', dl_connection, log_container, log_file, 'zona-procesados', 'zona-crudos')

    clean_process = CleanProcess(path_data, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Sharepoint', ignore=False)
    clean_process.extractFileSharepoint(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Sharepoint', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


