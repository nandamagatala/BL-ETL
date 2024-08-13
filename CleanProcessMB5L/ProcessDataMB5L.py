# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import io
import sys
import time
import logging
import pandas as pd
import os

from azure.storage.blob import BlobServiceClient, BlobClient
from librarytools import GlobalLog
from datetime import date, datetime
from pyspark.sql.functions import *
from pyspark.sql.types import StringType

# COMMAND ----------

class CleanProcess():
    def __init__(self, connection_string, connection_string_apex, in_container, actual_date, globallog):
        self.dl_connection = connection_string
        self.dl_connection_apex = connection_string_apex
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in connection_string.split(';')) }
        self.storage_account_name = dl_connection_dict['AccountName']
        self.storage_account_access_key = dl_connection_dict['AccountKey']
        
        self.in_container = in_container
        self.actual_date = actual_date
        self.globallog = globallog
        self.df_mb5l = ""
    
    def process_sap_tables(self, sap_tables):
        try:
            #Extract information from SAP Table
            ## MBEW
            mbew_table = sap_tables["mbew"]
            df_mbew = spark.read.table(mbew_table).select("BWKEY","MATNR","LBKUM","VERPR","STPRS","SALK3","BKLAS","TIMESTAMP")
            df_mbew = df_mbew.dropDuplicates(["MATNR","BWKEY", "LBKUM"])
            
            df_mbew = df_mbew.withColumn("TIMESTAMP",df_mbew.TIMESTAMP.cast(StringType()))

            conditions = when(col("TIMESTAMP") != '0E-18', concat(col('TIMESTAMP')[0:4], lit('/'), col('TIMESTAMP')[4:6], lit('/'), col('TIMESTAMP')[6:8])).otherwise("0")
            df_mbew = df_mbew.withColumn("date", conditions)

            df_mbew = df_mbew.withColumn("registry_date",to_date(col("date"), "yyyy/MM/dd"))

            ## T030
            t030_table = sap_tables["t030"]
            df_t030 = spark.sql(f"select KTOPL,BWMOD,BKLAS,KONTS from {t030_table} where KTOSL = 'BSX'")

            ## T001
            t001_table = sap_tables["t001"]
            df_t001 = spark.sql(f'select BUKRS as organization_code_, WAERS as currency_code, KTOPL as chart_account from {t001_table}')

            ## T001K
            t001k_table = sap_tables["t001k"]
            df_t001k = spark.sql(f'select BWKEY as valuation_area, BUKRS as organization_code, BWMOD as valuation_grouping_code from {t001k_table}')
        except Exception as e:
            self.globallog.error(f'Error al leer la de las tablas SAP', optExcInfo = sys.exc_info())
        
        try:
            # Making joins between SAP tables
            self.df_mb5l = df_mbew.join(df_t001k, df_mbew.BWKEY == df_t001k.valuation_area, how="left")
            self.df_mb5l = self.df_mb5l.join(df_t001, self.df_mb5l.organization_code == df_t001.organization_code_, how="left")
            
            self.df_mb5l = self.df_mb5l.join(df_t030, (self.df_mb5l["chart_account"] == df_t030["KTOPL"]) & ( self.df_mb5l["valuation_grouping_code"] == df_t030["BWMOD"]) & ( self.df_mb5l["BKLAS"] == df_t030["BKLAS"]), how='left')
        except Exception as e:
            self.globallog.error(f'Error al realizar los joins entre las tablas que conforman MB5L', optExcInfo = sys.exc_info())
    
    def realing_sap_tables(self):
        try:
            self.df_mb5l = self.df_mb5l.withColumnRenamed("BWKEY", "location_code").withColumnRenamed("MATNR", "sku_code").withColumnRenamed("LBKUM", "total_stock").withColumnRenamed("VERPR", "variable_price").withColumnRenamed("STPRS", "standard_price").withColumnRenamed("SALK3", "total_value").withColumnRenamed("KONTS", "general_ledger_account")
            self.df_mb5l = self.df_mb5l.withColumn("year", lit(date.today().year))
            self.df_mb5l = self.df_mb5l.withColumn("stock_date", lit(self.actual_date))
            self.df_mb5l = self.df_mb5l.withColumn("stock_date",to_date(col("stock_date"), "yyyy/MM/dd"))
            self.df_mb5l = self.df_mb5l.withColumn("ingest_date", lit(self.actual_date))
            self.df_mb5l = self.df_mb5l.withColumn("ingest_date",to_date(col("ingest_date"), "yyyy/MM/dd"))
            
            self.df_mb5l = self.df_mb5l.select(['general_ledger_account','location_code', 'sku_code', 'organization_code', 'total_stock', 'total_value', 'variable_price', 'standard_price', 'currency_code', 'registry_date', 'stock_date', 'ingest_date', 'year'])
        except Exception as e:
            self.globallog.error(f'Error al renombrar y reordenas las columnas de MB5L', optExcInfo = sys.exc_info()) 
    
    def save_delta_table(self):
        try:
            path = f"abfss://zona-procesados@{self.storage_account_name}.dfs.core.windows.net/sap/MB5L_Theoretical_Inventory/{self.actual_date}"
            self.df_mb5l.write.mode('overwrite').parquet(path)
        except Exception as e:
            self.globallog.error(f'Error al guardar la tabla MB5L', optExcInfo = sys.exc_info())

# COMMAND ----------

def transformData():
    env_mode = dbutils.widgets.get('ENV_MODE') if dbutils.widgets.get('ENV_MODE') else "kvBelivDataProd"
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    dl_connection_apex = os.environ.get('STORAGE_DLBELIVAPEX_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file =  os.environ.get('LOG_FILE')

    actual_date = datetime.today().strftime('%Y/%m/%d')

    sap_tables = {
        "mbew": os.environ.get('TABLE_NAME_MBEW'),
        "t030" : os.environ.get('TABLE_NAME_T030'),
        "t001" : os.environ.get('TABLE_NAME_T001'),
        "t001k" : os.environ.get('TABLE_NAME_T001K')
    }

    log = GlobalLog('MB5L.parquet', 'MB5L', dl_connection, log_container, log_file, 'zona-procesados', 'SAP')

    log.info('Inicio del procesamiento en zona procesados de MB5L', ignore=False)

    process_data = CleanProcess(dl_connection, dl_connection_apex, in_container, actual_date, log)
    
    process_data.process_sap_tables(sap_tables)
    process_data.realing_sap_tables()
    process_data.save_delta_table()

    log.info('Fin del procesamiento en zona procesados de MB5L', ignore=False)
    

# COMMAND ----------

transformData()
