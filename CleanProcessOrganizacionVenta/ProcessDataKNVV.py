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

from pyspark.sql.functions import col
from datetime import date, datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog

# COMMAND ----------

class CleanProcess():
    def __init__(self, path_data, connection_string_data, out_container, actual_date, globallog):
        self.path_data = path_data
        self.dl_connection_data = connection_string_data
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog

    def extractFile(self, table_name):
        try:
            df_spark = spark.table(table_name).where(col("fecha_ejecucion") == self.actual_date.replace("/","-"))
            print("registros -> ",df_spark.count())
            df = df_spark.toPandas()
            self.dataframe = df
            
        except Exception as e:
            self.globallog.error(
                f'Error al obtener data de la tabla {table_name}', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            df = self.dataframe
            df = df[[
                "KUNNR"
                ,"VKORG"
                ,"VTWEG"
                ,"SPART"
                ,"BEGRU"
                ,"LOEVM"
                ,"AUFSD"
                ,"KDGRP"
                ,"BZIRK"
                ,"KONDA"
                ,"PLTYP"
                ,"LIFSD"
                ,"AUTLF"
                ,"ANTLF"
                ,"KZTLF"
                ,"KZAZU"
                ,"LPRIO"
                ,"EIKTO"
                ,"WAERS"
                ,"KLABC"
                ,"ZTERM"
                ,"VKGRP"
                ,"VKBUR"
                ,"KVGR2"
                ,"KVGR4"
                ,"UEBTO"
                ,"UNTTO"
                ,"UEBTK"
            ]]          
            
            columns = {
                "KUNNR":"client_code"
                ,"VKORG":"sales_organization_code"
                ,"VTWEG":"distribution_channel_code"
                ,"SPART":"sector_code"
                ,"BEGRU":"authorization_group"
                ,"LOEVM":"deletion_request_for_client"
                ,"AUFSD":"order_block_for_client"
                ,"KDGRP":"client_group"
                ,"BZIRK":"sales_area"
                ,"KONDA":"price_group_client"
                ,"PLTYP":"price_list_type"
                ,"LIFSD":"delivery_block_for_client"
                ,"AUTLF":"full_delivery_per_order"
                ,"ANTLF":"maximum_number_of_partial_deliveries_allowed_per_item"
                ,"KZTLF":"partial_delivery_at_item_level"
                ,"KZAZU":"order_grouping_indicator"
                ,"LPRIO":"delivery_priority"
                ,"EIKTO":"our_account_with_the_client_or_supplier"
                ,"WAERS":"currency"
                ,"KLABC":"client_classification"
                ,"ZTERM":"payment_terms_key"
                ,"VKGRP":"group_of_sellers"
                ,"VKBUR":"sales_office"
                ,"KVGR2":"client_group_2"
                ,"KVGR4":"client_group_4"
                ,"UEBTO":"tolerance_limit_for_oversupply"
                ,"UNTTO":"tolerance_limit_for_incomplete_delivery"
                ,"UEBTK":"unlimited_oversupply_allowed"
            }
            
            df = df.rename(columns=columns)
            
            # realizar actualización de códigos para oficinas de ventas
            df.loc[df["client_code"] == '0007000296', "sales_office"] = "PS17"
            df.loc[df["client_code"] == '0007000874', "sales_office"] = "PS17"
            df.loc[df["client_code"] == '0007001920', "sales_office"] = "PS17"
            df.loc[df["client_code"] == '0007002358', "sales_office"] = "PS17"
            df.loc[df["client_code"] == '0007008313', "sales_office"] = "PS17"
            df.loc[df["client_code"] == '0007004634', "sales_office"] = "PS17"

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/DATOS_MAESTROS_VENTAS_CLIENTES.parquet'))

            # Process to save data in zona-procesados
            df.to_parquet("memory://temp.parquet",index=False)
            with fsspec.open("memory://temp.parquet", 'rb') as file:
                df_parquet = file.read()
                blob_client.upload_blob(df_parquet, overwrite=True)

        except Exception as e:
            self.globallog.error(
                f'Error al procesar datos maestros ventas clientes', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    # table_name = os.environ.get('APEX_SAP_TABLE_NAME')
    # path_data = os.environ.get('BLOB_BASE_ORGANIZACIONES_VENTAS_BELIV')
    # dl_connection_data = os.environ.get('DLBELIVDATA_CONNECTION')
    # out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    # log_container = os.environ.get('LOG_CONTAINER')
    # log_file = os.environ.get('LOG_FILE')

    table_name = 'bronze_prd.sap_ecc.knvv'
    path_data = 'sap/organizaciones_ventas/'
    dl_connection_data = 'DefaultEndpointsProtocol=https;AccountName=dlbelivdataprod;AccountKey=RvATTFM6WOKosdVRYx6750rySSj/zbsCKnyPULftDECHzO+WLofKo8Dez8tN0BOXLlzqliSEUBhR+AStIW7Rwg==;EndpointSuffix=core.windows.net'
    out_container = 'zona-procesados'
    log_container = 'logs'
    log_file = 'log_'

    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    log = GlobalLog(table_name, 'datos maestros ventas clientes', dl_connection_data, log_container, log_file, out_container, 'datos maestros ventas clientes')

    clean_process = CleanProcess(path_data, dl_connection_data, out_container, actual_date, log)

    log.info('Inicio de Procesamiento datos maestros ventas clientes', ignore=False)
    clean_process.extractFile(table_name)
    clean_process.processData()
    log.info('Fin de Procesamiento datos maestros ventas clientes', ignore=False)

# COMMAND ----------

transformData()
