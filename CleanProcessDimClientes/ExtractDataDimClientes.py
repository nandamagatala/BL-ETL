# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import os
import sys
import logging

from librarytools import GlobalLog
from datetime import date

# COMMAND ----------

class SaveData():
    def __init__(self, path_data, path, connection_string_data, in_container, actual_date, globallog):
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in connection_string_data.split(';')) }
        self.storage_account_name = dl_connection_dict['AccountName']
        self.storage_account_access_key = dl_connection_dict['AccountKey']
        self.path_data = path_data
        self.path = path
        self.dl_connection_data = connection_string_data
        self.in_container = in_container
        self.actual_date = actual_date
        self.globallog = globallog
    
    def extractAndSaveInfo(self, table_name):
        try:
            df_spark = spark.read.table(table_name)
            file_path = f'abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{self.path_data}/{self.actual_date}'
            df_spark.write.parquet(file_path, mode='overwrite')
        except Exception as e:
            self.globallog.error(
                f'Error al guardar {self.path_data}', optExcInfo=sys.exc_info())
        

# COMMAND ----------

def extractFromTable():
    table_name = os.environ.get('APEX_SAP_TABLE_NAME')
    path_data = os.environ.get('BLOB_BASE_DIM_CLIENTES_BELIV')
    path = os.environ.get('BLOB_BASE_CLIENTES_USA_BELIV')
    dl_connection_data = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    print(actual_date)

    log = GlobalLog(table_name, 'clientes SAP', dl_connection_data, log_container, log_file, in_container, table_name)

    save_process = SaveData(path_data, path, dl_connection_data, in_container, actual_date, log)

    log.info('Inicio de Procesamiento clientes sap', ignore=False)
    save_process.extractAndSaveInfo(table_name)
    log.info('Fin de Procesamiento clientes sap', ignore=False)

# COMMAND ----------

extractFromTable()
