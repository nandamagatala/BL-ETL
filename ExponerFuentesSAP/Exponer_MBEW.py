# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from datetime import datetime
from librarytools import GlobalLog

# COMMAND ----------

class ExposeSAP:
    def __init__(self, connection_string, in_container, table_name, actual_date, globallog):
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in dl_connection.split(';')) }
        self.storage_account_name = dl_connection_dict['AccountName']
        self.dl_connection = connection_string
        self.table_name = table_name
        self.in_container = in_container
        self.actual_date = actual_date
        self.globallog = globallog
    
    def extractFile(self, file_path):
        path = f"abfss://{self.in_container}@{self.storage_account_name}/{file_path}{actual_date}"
        self.df = spark.read.load(path, format='parquet', header=True)
    
    def ExposeTable(self):
        self.df.write.format("delta").mode("append").saveAsTable(self.table_name)
        # write.format("delta").mode("append").saveAsTable(settings.NO_CBC_TABLE)

# COMMAND ----------

def extractAndExpose():
    
    table_name = "beliv_dev.sap_ecc.mbew"

    actual_date = datetime.today().strftime('%Y/%m/%d')

    MBEWTableOrigin = f"abfss://{self.in_container}@{self.storage_account_name}/SAP/SAP_ECC/MBEW_Valoracion_Materiales/" + actual_date
    file_path = 'SAP/SAP_ECC/MBEW_Valoracion_Materiales/'

