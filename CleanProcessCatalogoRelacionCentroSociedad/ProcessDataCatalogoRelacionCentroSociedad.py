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
import fsspec

from librarytools import GlobalLog
from datetime import date
from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient

# COMMAND ----------

class CleanProcess():
    def __init__(self, path_data, connection_string_data, in_container, out_container, actual_date, globallog):
        self.path_data = path_data
        self.dl_connection_data = connection_string_data
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog

    def extractFile(self, table_name):
        try:
            df_spark = spark.read.table(table_name)
            df = df_spark.select("BWKEY", "BUKRS", "BWMOD", "XVKBW", "WBPRO", "MLAST", "BDIFP", "X2FDO", "PRSFR", "XEFRE", "EFREJ").toPandas()
            self.dataframe = df
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento de la tabla {table_name}', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            df_raw = self.dataframe
            df = df_raw[["BWKEY", "BUKRS", "BWMOD", "XVKBW", "WBPRO", "MLAST", "BDIFP", "X2FDO", "PRSFR", "XEFRE", "EFREJ"]]
            
            columns = {
                "BWKEY":"valuation_area",
                "BUKRS":"organization_code",
                "BWMOD":"valuation_grouping_code",
                "XVKBW":"sales_price_valuation_active",
                "WBPRO":"profile_for_value_based_inventory_management",
                "MLAST":"material_price_determination",
                "BDIFP":"stock_correction_tolerance",
                "X2FDO":"two_fi_documents_with_purchase_account",
                "PRSFR":"price_release",
                "XEFRE":"del_costs_to_price_diff",
                "EFREJ":"start_of_validity_period",
            }
            
            df = df.rename(columns=columns)

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_RELACIONCS.parquet'))

            df.to_parquet('memory://temp.parquet',index=False)
            with fsspec.open('memory://temp.parquet', 'rb') as file:
                df_parquet = file.read()
                blob_client.upload_blob(df_parquet, overwrite=True)
                
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo de relación centro - sociedad', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    table_name = os.environ.get('TABLE_T001K')
    path_data = os.environ.get('BLOB_BASE_CATALOGO_RELACION_CENTRO_SOCIEDAD_BELIV')
    dl_connection = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = datetime.today().strftime('%Y/%m/%d')
    log = GlobalLog('CATALOGO_RELACIONCS.parquet', 'Catálogo de relación centro - sociedad', dl_connection, log_container, log_file, in_container, table_name)

    clean_process = CleanProcess(path_data, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento catálogo de relación centro - sociedad', ignore=False)
    clean_process.extractFile(table_name)
    clean_process.processData()
    log.info('Fin de Procesamiento catálogo de relación centro - sociedad', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


