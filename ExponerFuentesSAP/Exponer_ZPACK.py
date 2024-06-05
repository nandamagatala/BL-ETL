# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install git+https://{token}@dev.azure.com/{repo}@{branch}
%pip install azure-identity azure-keyvault-secrets
%pip install azure-storage-blob
%pip install Office365-REST-Python-Client
%pip install openpyxl

# COMMAND ----------

import os
import io
import sys

from datetime import datetime
from librarytools import GlobalLog
from sendautomatedemail import SendAutomatedEmail
from azure.storage.blob import BlobServiceClient, BlobClient

# COMMAND ----------

send_email = SendAutomatedEmail(
    dbutils.secrets.get(scope='kvBelivDataProd', key='TENANT-ID-APPLICATION-KV'),
    dbutils.secrets.get(scope='kvBelivDataProd', key='CLIENT-ID-APPLICATION-KV'),
    dbutils.secrets.get(scope='kvBelivDataProd', key='CLIENT-SECRET-APPLICATION-KV'),
    "extraer_fuentes_sap",
    SendAutomatedEmail.Event.FAILURE.value)

# COMMAND ----------

class ExposeSAP:
    def __init__(self, connection_string, connection_string_apex, in_container, table_name, globallog):
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in connection_string.split(';')) }
        self.storage_account_access_key = dl_connection_dict['AccountKey']
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in connection_string_apex.split(';')) }
        self.storage_account_name_apex = dl_connection_dict['AccountName']
        self.storage_account_access_key_apex = dl_connection_dict['AccountKey']
        self.table_name = table_name
        self.in_container = in_container
        self.globallog = globallog

    def setConnApex(self):
        spark.conf.set(f"fs.azure.account.key.datalakecentralprd.dfs.core.windows.net",self.storage_account_access_key_apex)

    def setConnBeliv(self):
        spark.conf.set(f"fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net", self.storage_account_access_key)

    def extractFile(self, file_path):
        self.setConnApex()
        path = f"abfss://{self.in_container}@{self.storage_account_name_apex}.dfs.core.windows.net/{file_path}"
        print(path)
        self.df = spark.read.load(path, format='parquet', header=True)
        self.df.printSchema()
    
    def exposeTable(self):
        self.setConnBeliv()
        self.df.write.format("delta").mode("overwrite").saveAsTable(self.table_name)

# COMMAND ----------

def extractAndExpose():
    table_name = os.environ.get('TABLE_NAME_ZPACK')
    file_path = os.environ.get('FILE_PATH_ZPACK')
    dl_connection = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-CONNECTION')
    dl_connection_apex = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVAPEX-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    log = GlobalLog(table_name, 'Extraccion de ZPACK', dl_connection, log_container, log_file, table_name, in_container)

    expose_sap = ExposeSAP(dl_connection, dl_connection_apex, in_container, table_name, log)

    log.info('Inicio de extraccion ZPACK', ignore=False)
    try:
        expose_sap.extractFile(file_path)
        expose_sap.exposeTable()
    except Exception as e:
        body = f"<h3>Error al extraer la fuente SAP ZPACK</h3>"
        send_email.addHTML(SendAutomatedEmail.Section.ERRORS.value,body)
        send_email.sendEmail()
        log.error(f'Error al exponer la fuente SAP ZPACK', optExcInfo = sys.exc_info())
        
    log.info('Fin de extraccion ZPACK', ignore=False)
    


# COMMAND ----------

extractAndExpose()

# COMMAND ----------


