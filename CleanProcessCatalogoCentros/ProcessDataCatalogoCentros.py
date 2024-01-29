# Databricks notebook source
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

from librarytools import GlobalLog
from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient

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
            df_all = df_raw[["WERKS", "NAME1", "NAME2", "BWKEY", "ORT01", "LAND1", "REGIO", "COUNC", "CITYC", "ADRNR", "SPRAS", "KUNNR", "LIFNR", "FABKL", "STRAS", "PSTLZ", "EKORG", "VKORG", "VTWEG", "SPART", "LET01", "LET02", "LET03", "TXNAM_MA1", "TXNAM_MA2", "TXNAM_MA3", "BETOL", "VSTEL"]]
            
            df_all['prioridad'] = [2 if i == 'S' else (1 if i == 'E' else 0) for i in df_all['SPRAS']]
            
            df_all = df_all.sort_values(by=['prioridad'], ascending=False)
            
            df = df_all.drop_duplicates(subset=['WERKS'])
            
            del df['prioridad']
            
            df.reset_index(drop=True)
            
            
            columns = {
                "WERKS":"location_code",
                "NAME1":"location_name",
                "NAME2":"location_name2",
                "BWKEY":"valuation_area",
                "ORT01":"city",
                "LAND1":"country_code",
                "REGIO":"region_code",
                "COUNC":"county_code",
                "CITYC":"municipal_code",
                "ADRNR":"address",
                "SPRAS":"language_code",
                "KUNNR":"location_customer_code",
                "LIFNR":"location_vendor_code",
                "FABKL":"factory_calendar_code",
                "STRAS":"number_street",
                "PSTLZ":"postal_code",
                "EKORG":"purchasing_organization",
                "VKORG":"sales_organization_intercompany",
                "VTWEG":"distribution_channel_intercompany",
                "SPART":"sector_intercompany",
                "LET01":"days_first_reminder",
                "LET02":"days_second_reminder",
                "LET03":"days_third_reminder",
                "TXNAM_MA1":"name_first_vendor_declaration",
                "TXNAM_MA2":"name_second_vendor_declaration",
                "TXNAM_MA3":"name_third_vendor_declaration",
                "BETOL":"days_po_tolerance",
                "VSTEL":"shipping_point_receiving_point",
            }
            
            df = df.rename(columns=columns)

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_CENTROS.parquet'))
            # Process to save data in zona-procesados
            df.to_parquet("memory://temp.parquet",index=False)
            with fsspec.open("memory://temp.parquet", 'rb') as file:
                df_parquet = file.read()
                blob_client.upload_blob(df_parquet, overwrite=True)
                
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo de centros', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    table_name = os.environ.get('APEX_SAP_TABLE_NAME')
    path_data = os.environ.get('BLOB_BASE_CATALOGO_CENTROS_BELIV')
    dl_connection_data = os.environ.get('DLBELIVDATA_CONNECTION')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    log = GlobalLog(table_name, 'Catálogo de centros', dl_connection_data, log_container, log_file, out_container, table_name)

    clean_process = CleanProcess(path_data, dl_connection_data, out_container, actual_date, log)

    log.info('Inicio de Procesamiento catálogo de centros', ignore=False)
    clean_process.extractFile(table_name)
    clean_process.processData()
    log.info('Fin de Procesamiento catálogo de centros', ignore=False)

# COMMAND ----------

transformData()
