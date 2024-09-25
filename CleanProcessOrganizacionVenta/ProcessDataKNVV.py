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

from pyspark.sql.functions import col
from datetime import date, datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog
from pandas_methods import rename_dataframe_columns
from azureconnection import AzureConnection

# COMMAND ----------

column_names ={
  "kunnr": ["client_code",str],
  "vkorg": ["sales_organization_code",str],
  "vtweg": ["distribution_channel_code",str],
  "spart": ["sector_code",str],
  "begru": ["authorization_group",str],
  "loevm": ["deletion_request_for_client",str],
  "aufsd": ["order_block_for_client",str],
  "kdgrp": ["client_group",str],
  "bzirk": ["sales_area",str],
  "konda": ["price_group_client",str],
  "pltyp": ["price_list_type",str],
  "lifsd": ["delivery_block_for_client",str],
  "autlf": ["full_delivery_per_order",str],
  "antlf": ["maximum_number_of_partial_deliveries_allowed_per_item","double"],
  "kztlf": ["partial_delivery_at_item_level",str],
  "kzazu": ["order_grouping_indicator",str],
  "lprio": ["delivery_priority",str],
  "eikto": ["our_account_with_the_client_or_supplier",str],
  "waers": ["currency",str],
  "klabc": ["client_classification",str],
  "zterm": ["payment_terms_key",str],
  "vkgrp": ["group_of_sellers",str],
  "vkbur": ["sales_office",str],
  "kvgr2": ["client_group_2",str],
  "kvgr4": ["client_group_4",str],
  "uebto": ["tolerance_limit_for_oversupply","double"],
  "untto": ["tolerance_limit_for_incomplete_delivery","double"],
  "uebtk": ["unlimited_oversupply_allowed",str]
}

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
            today = datetime.today().strftime('%Y-%m-%d')
            df_spark = spark.table(table_name).select("KUNNR","VKORG","VTWEG","SPART","BEGRU","LOEVM","AUFSD","KDGRP","BZIRK","KONDA","PLTYP","LIFSD","AUTLF","ANTLF","KZTLF","KZAZU","LPRIO","EIKTO","WAERS","KLABC","ZTERM","VKGRP","VKBUR","KVGR2","KVGR4","UEBTO","UNTTO","UEBTK").where(col("fecha_ejecucion") == today)
            print("registros -> ",df_spark.count())
            df = df_spark.toPandas()
            self.dataframe = df
            
        except Exception as e:
            self.globallog.error(
                f'Error al obtener data de la tabla {table_name}', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            df = self.dataframe            
            df=rename_dataframe_columns(df, column_names)
            
            # realizar actualización de códigos para oficinas de ventas
            df.loc[df["client_code"] == '0007000296', "sales_office"] = "PS17"
            df.loc[df["client_code"] == '0007000874', "sales_office"] = "PS17"
            df.loc[df["client_code"] == '0007001920', "sales_office"] = "PS17"
            df.loc[df["client_code"] == '0007002358', "sales_office"] = "PS17"
            df.loc[df["client_code"] == '0007008313', "sales_office"] = "PS17"
            df.loc[df["client_code"] == '0007004634', "sales_office"] = "PS17"

            print(df.dtypes)
            full_path = f'{self.path_data}{self.actual_date}/DATOS_MAESTROS_VENTAS_CLIENTES'

            azureConn = AzureConnection(self.dl_connection_data)
            azureConn.connect()
            azureConn.upload_dataframe(df,full_path,self.out_container)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar datos maestros ventas clientes', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
    
    dl_connection_data = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')

    table_name = os.environ.get('APEX_SAP_TABLE_NAME')
    path_data = os.environ.get('BLOB_BASE_ORGANIZACIONES_VENTAS_BELIV')    
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    log = GlobalLog(table_name, 'datos maestros ventas clientes', dl_connection_data, log_container, log_file, out_container, 'datos maestros ventas clientes')

    clean_process = CleanProcess(path_data, dl_connection_data, out_container, actual_date, log)

    log.info('Inicio de Procesamiento datos maestros ventas clientes', ignore=False)
    clean_process.extractFile(table_name)
    clean_process.processData()
    log.info('Fin de Procesamiento datos maestros ventas clientes', ignore=False)

# COMMAND ----------

transformData()
