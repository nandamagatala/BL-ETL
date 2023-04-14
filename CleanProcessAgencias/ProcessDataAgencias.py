# Databricks notebook source
import os
token = os.environ.get('TOKEN')
repo = os.environ.get('REPO')
branch = os.environ.get('BRANCH')

%pip install -U pandas==1.5.3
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
import difflib

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog

# COMMAND ----------

MESES = {
    "enero": "1",
    "febrero": "2",
    "marzo": "3",
    "abril": "4",
    "mayo": "5",
    "junio": "6",
    "julio": "7",
    "agosto": "8",
    "septiembre": "9",
    "octubre": "10",
    "noviembre": "11",
    "diciembre": "12"
}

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
            df = pd.read_excel(self.file)

            columns = {
                "Categoría":"category",
                "País":"country_code",
                "Marca":"brand",
                "Nombre de campaña":"campaign_name",
                "Inversión":"investment",
                "Tipo de Media":"media_type",
                "Impresiones":"impressions",
                "Reach":"reach",
                "Frecuencia":"frequency",
                "Periodicidad":"periodicity",
#                 "Audiencia":"audience",                
                "Free press":"free_press",
                "Sampling contacts":"sampling_contacts",
                "Fecha":"date",
                "Real o Proyección":"real_proyection"
            }

            df = df.rename(columns=columns)
            
            # obtener el catálogo de paises
            df_spark = spark.sql("select country_code, country_name from beliv_prd.catalogs.vw_country_beliv_latest")
            df_pandas = df_spark.toPandas()
            # por cada país se debe de obtener el match de 100%
            for country in list(pd.unique(df['country_code'])):
                df_pandas['accuracy'] = [difflib.SequenceMatcher(None,country,country_name).ratio() for country_name in list(df_pandas['country_name'])]
                df_result = df_pandas.sort_values(by=['accuracy'], ascending=False)
                print(country)
                print(df_result.head())
                country_code = df_result['country_code'][0]
                df.loc[df.country_code == country, 'country_code'] = country_code
                        
            df['date'] = [pd.to_datetime(x.split(" ")[1] + "/" + MESES[x.split(" ")[0].lower()] + "/1") if not pd.isnull(x) else "" for x in list(df['date'])]
            df['media_type'] = df['media_type'].astype(str)
            df['real_proyection'] = df['real_proyection'].astype(str)
            
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = [pd.to_datetime(x if not pd.isnull(x) else self.actual_date).year for x in list(df['date'])]

            blob_service_client = BlobServiceClient.from_connection_string(
                self.dl_connection)

            # Process to save data in zona-procesados
            df_parquet = df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(
                container=self.out_container, blob=(self.path + self.actual_date + '/AGENCIES.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Agencias', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_AGENCIES_BELIV')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file = in_container + '/' + path + actual_date + '/AGENCIES.xlsx'
    log = GlobalLog('AGENCIES.xlsx', 'Agencias', dl_connection, log_container, log_file, 'zona-procesados', 'Sharepoint')

    clean_process = CleanProcess(
        path, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Sharepoint', ignore=False)
    clean_process.extractFileSharepoint(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Sharepoint', ignore=False)

# COMMAND ----------

transformData()
