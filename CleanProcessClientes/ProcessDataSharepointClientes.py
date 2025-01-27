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
import io
import os
import sys
import time
import logging

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog
from azureconnection import AzureConnection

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
            columns = {
                "Código_SAP":"client_code",
                "Nombre SAP":"client_name",
                "Cliente":"client",
                "C. Unico":"unique_code",
                "Company":"company",
                "C. Unico P":"unique_code_p",
                "FM":"fm",
                "Región":"region",
                "Continente":"continent",
                "Cluster":"cluster",
                "Tipo":"type",
                "CEBE":"cebe",
                "País":"country",
                "Abr. País":"abr_country",
                "País WEB":"web_country",
                "Orden":"orden"
            }
            df = pd.read_excel(self.file, sheet_name="DATA", usecols=list(columns.keys()))

            df['ingest_date'] = pd.to_datetime(self.actual_date).date().strftime('%Y-%m-%d')
            df['year'] = pd.to_datetime(self.actual_date).year
            df = df.rename(columns=columns)
            df = df.drop_duplicates()
            
            df['unique_code'] = df['unique_code'].astype(str)
            df["client_code"]=df["client_code"].astype(str)
            df["unique_code_p"]=df["unique_code_p"].astype(str)
            df["orden"]=df["orden"].astype(float)

            
            azureConnect = AzureConnection(self.dl_connection)
            azureConnect.connect()
            full_path = f'{self.path}{self.actual_date}/CLIENTES'            
            azureConnect.upload_dataframe(df, full_path, self.out_container)
            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Clientes', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"

    path = os.environ.get('BLOB_BASE_CLIENTES_BELIV')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')


    path = "creado_interno/base_clientes_beliv/"
    in_container = "zona-crudos"
    out_container = "zona-procesados"
    log_container = "logs"
    log_file = "log_"


    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    actual_date = date.today().strftime('%Y/%m/%d')
    path_file = in_container + '/' + path + actual_date + '/CLIENTES.xlsx'
    log = GlobalLog('CLIENTES.xlsx', 'CLIENTES', dl_connection, log_container, log_file, 'zona-procesados', 'CLIENTES')

    clean_process = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Sharepoint', ignore=False)
    clean_process.extractFileSharepoint(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Sharepoint', ignore=False)

# COMMAND ----------

transformData()
