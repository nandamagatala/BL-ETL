# Databricks notebook source
import os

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
from datetime import date
from pyspark.sql.functions import *
from pyspark.sql.types import StringType

# COMMAND ----------

class CleanProcess():
    def __init__(self, connection_string, connection_string_apex, in_container, actual_date, globallog):
        self.dl_connection = connection_string
        self.dl_connection_apex = connection_string_apex
        self.in_container = in_container
        self.actual_date = actual_date
        self.globallog = globallog
        self.df_mb5l = ""
    
    def extractFile(self, path_file_in, path_file_out, filename):
        try:
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection_apex, container_name=self.in_container,  blob_name=path_file_in)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            sap_file = bytes_data
            df_sap = pd.read_parquet(sap_file)
            df_sap = df_sap.to_parquet(index=False)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.in_container, blob=(path_file_out + filename))
            blob_client.upload_blob(df_sap, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al obtener el documento del container zona-crudos', optExcInfo = sys.exc_info())
    
    def process_sap_tables(self):
        try:
            #Extract information from SAP Table
            df_mbew = spark.read.load(MBEWTableOrigin, format='parquet', header=True)
            df_t030 = spark.read.load(T030TableOrigin, format='parquet', header=True)
            df_t001 = spark.sql('select organization_code as organization_code_, currency_code,chart_account from beliv_prd.catalogs.vw_organization_beliv_latest;')
            df_t001k = spark.sql('select valuation_area, organization_code, valuation_grouping_code from beliv_prd.catalogs.relation_location_organization_beliv where ingest_date = (select max(ingest_date) from beliv_prd.catalogs.relation_location_organization_beliv);')
        except Exception as e:
            self.globallog.error(f'Error al leer la información de Zona Crudos', optExcInfo = sys.exc_info())
        
        try:
            #Select the necessary columns
            df_mbew = df_mbew.select(col("BWKEY"), col("MATNR"), col("LBKUM"), col("VERPR"), col("STPRS"), col("SALK3"), col("BKLAS"), col("TIMESTAMP"))
            df_mbew = df_mbew.dropDuplicates(["MATNR","BWKEY", "LBKUM"])
            
            df_mbew = df_mbew.withColumn("TIMESTAMP",df_mbew.TIMESTAMP.cast(StringType()))

            conditions = when(col("TIMESTAMP") != '0E-18', concat(col('TIMESTAMP')[0:4], lit('/'), col('TIMESTAMP')[5:2], lit('/'), col('TIMESTAMP')[7:2])).otherwise("0")
            df_mbew = df_mbew.withColumn("date", conditions)

            df_mbew = df_mbew.withColumn("registry_date",to_date(col("date"), "yyyy/MM/dd"))
            
            df_t030 = df_t030.filter(df_t030.KTOSL == "BSX")
            df_t030 = df_t030.select(col("KTOPL"), col("BWMOD"), col("BKLAS"), col("KONTS"))
        except Exception as e:
            self.globallog.error(f'Error al realizar un select sobre las columnas necesitadas', optExcInfo = sys.exc_info())
        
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
            self.df_mb5l.write.mode('overwrite').parquet(MB5LTable)
        except Exception as e:
            self.globallog.error(f'Error al guardar la tabla MB5L', optExcInfo = sys.exc_info())

# COMMAND ----------

key_connection_datalake = os.environ.get('DLBELIVDATA_KEY_CONNECTION')
key_connection_datalake_apex = os.environ.get('DLBELIVAPEX_KEY_CONNECTION')
actual_date = str(date.today().year) + "/" + date.today().strftime("%m") + "/" + date.today().strftime("%d")
mbew_path_beliv = "SAP/SAP_ECC/MBEW_Valoracion_Materiales/" + actual_date + "/"
mbew_path_apex = "/maestros/materiales/bf_mbew.parquet"
dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
dl_connection_apex = os.environ.get('STORAGE_DLBELIVAPEX_CONNECTION')
in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
log_container = os.environ.get('LOG_CONTAINER')
log_file =  os.environ.get('LOG_FILE')
log = GlobalLog('MB5L.parquet', 'MB5L', dl_connection, log_container, log_file, 'zona-procesados', 'SAP')

# COMMAND ----------

log.info('Inicio del procesamiento en zona procesados de MB5L', ignore=False)
spark.conf.set("fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net", key_connection_datalake)

# COMMAND ----------

MAKTTableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/MAKT_Descripcion_Materiales/" + str(date.today().year) + "/" + date.today().strftime("%m") + "/01/"
MBEWTableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/MBEW_Valoracion_Materiales/" + str(date.today().year) + "/" + date.today().strftime("%m") + "/" + date.today().strftime("%d")
T030TableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/T030_Tabla_de_cuentas_estandar_agrupadas/" + str(date.today().year) + "/" + date.today().strftime("%m") + "/01/"

MB5LTable = "abfss://zona-procesados@dlbelivdataprod.dfs.core.windows.net/sap/MB5L_Theoretical_Inventory/" + str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day) + "/"

# COMMAND ----------

def transformData():
    process_data = CleanProcess(dl_connection, dl_connection_apex, in_container, actual_date, log)
    process_data.extractFile(mbew_path_apex, mbew_path_beliv, 'MBEW.parquet')
    process_data.process_sap_tables()
    #process_data.get_sku_type()
    process_data.realing_sap_tables()
    process_data.save_delta_table()
    

# COMMAND ----------

transformData()
log.info('Fin del procesamiento en zona procesados de MB5L', ignore=False)

# COMMAND ----------


