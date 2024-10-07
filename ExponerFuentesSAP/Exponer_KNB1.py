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
import sys

from datetime import datetime
from librarytools import GlobalLog
from sendautomatedemail import SendAutomatedEmail

# COMMAND ----------

send_email = SendAutomatedEmail(
    dbutils.secrets.get(scope='kvBelivDataProd', key='TENANT-ID-APPLICATION-KV'),
    dbutils.secrets.get(scope='kvBelivDataProd', key='CLIENT-ID-APPLICATION-KV'),
    dbutils.secrets.get(scope='kvBelivDataProd', key='CLIENT-SECRET-APPLICATION-KV'),
    "extraer_fuentes_sap",
    SendAutomatedEmail.Event.FAILURE.value)

# COMMAND ----------

class ExposeSAP:
    def __init__(self, connection_string, in_container, table_name, actual_date, globallog):
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in connection_string.split(';')) }
        self.storage_account_name = dl_connection_dict['AccountName']
        self.dl_connection = connection_string
        self.table_name = table_name
        self.in_container = in_container
        self.actual_date = actual_date
        self.globallog = globallog

    def extractFile(self, file_path):
        path = f"abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{file_path}{self.actual_date}/01/"
        print(path)
        self.df = spark.read.load(path, format='parquet', header=True)
        self.df.printSchema()
    
    def exposeTable(self):
        print("inicio de escritura en tabla")
        self.df.write.format("delta").mode("overwrite").saveAsTable(self.table_name)

# COMMAND ----------

def extractAndExpose():
    dl_connection = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-CONNECTION')
    # table_name = os.environ.get('TABLE_NAME_KNB1')
    # file_path = os.environ.get('FILE_PATH_KNB1')    
    # in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    # log_container = os.environ.get('LOG_CONTAINER')
    # log_file = os.environ.get('LOG_FILE')
    table_name = "beliv_prd.sap_ecc.tbl_mm_knb1"
    file_path = "SAP/SAP_ECC/KNB1/"
    in_container = "zona-crudos"
    log_container = "logs"
    log_file = "log_"

    actual_date = datetime.today().strftime('%Y/%m')

    log = GlobalLog(table_name, 'Extraccion de KNB1', dl_connection, log_container, log_file, table_name, in_container)

    expose_sap = ExposeSAP(dl_connection, in_container, table_name, actual_date, log)

    log.info('Inicio de extraccion KNB1', ignore=False)
    try:
        expose_sap.extractFile(file_path)
        expose_sap.exposeTable()
    except Exception as e:
        print(e)
        body = f"<h3>Error al extraer la fuente SAP KNB1</h3>"
        send_email.addHTML(SendAutomatedEmail.Section.ERRORS.value,body)
        send_email.sendEmail()
        log.error(f'Error al exponer la fuente SAP KNB1', optExcInfo = sys.exc_info())
        
    log.info('Fin de extraccion KNB1', ignore=False)
    


# COMMAND ----------

extractAndExpose()
