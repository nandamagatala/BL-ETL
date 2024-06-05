# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install git+https://{token}@dev.azure.com/{repo}@{branch}
%pip install azure-identity azure-keyvault-secrets
%pip install azure-storage-blob
%pip install Office365-REST-Python-Client
%pip install openpyxl
%pip install pandas

# COMMAND ----------

import os
import io
import sys
import pandas as pd

from datetime import datetime
from librarytools import GlobalLog
from sendautomatedemail import SendAutomatedEmail
from azure.storage.blob import BlobServiceClient, BlobClient
from pyspark.sql.functions import to_date, lit

# COMMAND ----------

send_email = SendAutomatedEmail(
    dbutils.secrets.get(scope='kvBelivDataProd', key='TENANT-ID-APPLICATION-KV'),
    dbutils.secrets.get(scope='kvBelivDataProd', key='CLIENT-ID-APPLICATION-KV'),
    dbutils.secrets.get(scope='kvBelivDataProd', key='CLIENT-SECRET-APPLICATION-KV'),
    "extraer_fuentes_sap",
    SendAutomatedEmail.Event.FAILURE.value)

# COMMAND ----------

class ExposeSAP:
    def __init__(self, connection_string_apex, bronze_container, table_name, actual_date):
        self.dl_connection_apex = connection_string_apex
        self.table_name = table_name
        self.bronze_container = bronze_container
        self.actual_date = actual_date

    def extractFile(self, file_path):
        path = f"{file_path}{self.actual_date}/MKOL.parquet"
        blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection_apex, container_name=self.bronze_container,  blob_name=path)
        blob_data = blob_client.download_blob()
        bytes_data = io.BytesIO()
        blob_data.download_to_stream(bytes_data)
        
        df_spark = spark.createDataFrame(pd.read_parquet(bytes_data)) 
        df_spark = df_spark.withColumn("ingest_date", to_date(lit(self.actual_date), "yyyy/MM/dd"))
        self.df = df_spark
        self.df.printSchema()
    
    def exposeTable(self):
        self.df.write.format("delta").mode("append").saveAsTable(self.table_name)

# COMMAND ----------

def extractAndExpose():
    table_name = os.environ.get('TABLE_NAME_MKOL')
    file_path = os.environ.get('FILE_PATH_MKOL')
    dl_connection = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-CONNECTION')
    dl_connection_apex = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVAPEX-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    bronze_container = os.environ.get('BRONZE_CONTAINER')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')
    
    log = GlobalLog(table_name, 'Extraccion de MKOL', dl_connection, log_container, log_file, table_name, bronze_container)

    expose_sap = ExposeSAP(dl_connection_apex, bronze_container, table_name, actual_date)

    log.info('Inicio de extraccion MKOL', ignore=False)
    try:
        expose_sap.extractFile(file_path)
        expose_sap.exposeTable()
    except Exception as e:
        body = f"<h3>Error al extraer la fuente SAP MKOL</h3>"
        send_email.addHTML(SendAutomatedEmail.Section.ERRORS.value,body)
        send_email.sendEmail()
        log.error(f'Error al exponer la fuente SAP MKOL', optExcInfo = sys.exc_info())
        
    log.info('Fin de extraccion MKOL', ignore=False)
    


# COMMAND ----------

extractAndExpose()

