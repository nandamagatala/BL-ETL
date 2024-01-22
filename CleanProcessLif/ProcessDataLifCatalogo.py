# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas==2.1.0
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install beautifulsoup4
%pip install lxml
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from bs4 import BeautifulSoup as bs
import pandas as pd
import io
import os
import sys
import time
import logging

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

    def extractFile(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            self.file.seek(0)
            df = pd.read_csv(self.file,sep='|',dtype=str,encoding='utf-16')
            columns = {
                "ItemCode":"item_code",
                "ItemName":"item_name",
                "ItmsGrpCod":"itms_grp_cod",
                "itmsgrpnam":"itms_grp_nam",
                "SellItem":"sell_item",
                "InvntItem":"invnt_item",
                "Canceled":"canceld",
                "SalUnitMsr":"sal_unit_msr",
                "FREE":"free",
                "LastPurPrc":"last_pur_prc",
                "LastPurCur":"last_pur_cur",
                "LastPurDat":"last_pur_dat",
                "SVolume":"s_volume",
                "SVolUnit":"s_vol_unit",
                "CreateDate":"create_date",
                "UpdateDate":"update_date",
                "Sociedad":"society",
            }
            df = df.rename(columns=columns)
            df = df.iloc[:-1 , :]
            df = df.iloc[1: , :]
            
            df['last_pur_dat'] = pd.to_datetime(df['last_pur_dat'])
            df['create_date'] = pd.to_datetime(df['create_date'])
            df['update_date'] = pd.to_datetime(df['update_date'])
            
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = [pd.to_datetime(date).year for date in list(df['create_date'])]
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)

            # Process to save data in zona-procesados
            df_parquet = df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + self.actual_date + '/LIF_CATALOGO.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar lif catálogo', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_LIF_CATALOGO_BELIV')
    dl_connection = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = f'{str(date.today().year)}/{str(date.today().month):0>2}/{str(date.today().day):0>2}'
    path_file = in_container + '/' + path + actual_date + '/LIF.csv'
    print('path', path_file)
    log = GlobalLog('Lif catálogo', 'Lif', dl_connection, log_container, log_file, 'zona-procesados', 'Lif')
    
    log.info('Inicio de Procesamiento', ignore=False)
    clean_process = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Lif', ignore=False)
    clean_process.extractFile(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Lif', ignore=False)

# COMMAND ----------

transformData()
