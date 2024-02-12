# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas==2.1.0
%pip install azure-storage-blob
%pip install fastparquet
%pip install openpyxl
%pip install pyarrow
%pip install fsspec
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from datetime import date
import pandas as pd
import logging
import fsspec
import time
import sys
import io
import os
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog

# COMMAND ----------

class CleanProcess():
    def __init__(self, path_data, connection_string_data, out_container, actual_date, globallog):
        self.path_data = path_data
        self.dl_connection_data = connection_string_data
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog

    def extractFile(self, table_name):
        try:
            df_spark = spark.read.table(table_name)
            df = df_spark.toPandas()
            self.dataframe = df
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            df_raw = self.dataframe
            df_all = df_raw[["BUKRS", "BUTXT", "ORT01", "LAND1", "WAERS", "SPRAS", "RCOMP", "ADRNR", "FIKRS", "KTOPL", "WAABW", "PERIV", "KOKFI", "OPVAR"]]

            df_all['prioridad'] = [2 if i == 'S' else (1 if i == 'E' else 0) for i in df_all['SPRAS']]

            df_all = df_all.sort_values(by=['prioridad'], ascending=False)

            df = df_all.drop_duplicates(subset=['BUKRS'])

            del df['prioridad']

            df.reset_index(drop=True)

            columns = {
                "BUKRS":"organization_code",
                "BUTXT":"organization_name",
                "ORT01":"city",
                "LAND1":"country_code",
                "WAERS":"currency_code",
                "SPRAS":"language_code",
                "RCOMP":"gl_society_code",
                "ADRNR":"addresss",
                "FIKRS":"cp_entity_code",
                "KTOPL":"chart_account",
                "WAABW":"maximum_deviation",
                "PERIV":"exercise_variant",
                "KOKFI":"asignation_indicator",
                "OPVAR":"posting_period_variant",
            }

            df = df.rename(columns=columns)

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_SOCIEDADES.parquet'))
            # Process to save data in zona-procesados
            df.to_parquet('memory://temp.parquet',index=False)

            with fsspec.open('memory://temp.parquet', 'rb') as file:
                df_parquet = file.read()
                blob_client.upload_blob(df_parquet, overwrite=True)
                
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo de sociedades', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    table_name = os.environ.get('DATABRICKS_SAP_TABLE_NAME')
    path_data = os.environ.get('BLOB_BASE_CATALOGO_SOCIEDADES_BELIV')
    dl_connection_data = os.environ.get('DLBELIVDATA_CONNECTION')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)

    log = GlobalLog(filename=f'table -> {table_name}',
                    fuente='Catálogo de sociedades',
                    dl_connection=dl_connection_data,
                    log_container=log_container,
                    log_file=log_file,
                    zona='zona-resultados',
                    origen='zona-procesados')

    clean_process = CleanProcess(path_data, dl_connection_data, out_container, actual_date, log)

    log.info('Inicio de Procesamiento catálogo de sociedades', ignore=False)
    clean_process.extractFile(table_name)
    clean_process.processData()
    log.info('Fin de Procesamiento catálogo de sociedades', ignore=False)

# COMMAND ----------

transformData()
