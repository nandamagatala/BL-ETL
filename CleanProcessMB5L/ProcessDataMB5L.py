# Databricks notebook source
# MAGIC %pip install pandas
# MAGIC %pip install azure-storage-blob

# COMMAND ----------

from datetime import date
from pyspark.sql.functions import col, lit, when

import io
import os
import sys
import time
import logging
import pandas as pd

from azure.storage.blob import BlobServiceClient, BlobClient

# COMMAND ----------

class GlobalLog:

    def __init__(self, filename, actual_date, fuente, dl_connection, log_container, log_file):
        self.filename = filename
        self.log = self.get_logger_debug(f'Inicio de Función CleanProcess {filename}')
        self.dl_connection = dl_connection
        self.log_container = log_container
        self.log_file = log_file + str(int(time.time())) + ".csv"
        self.path = actual_date + "/" + self.log_file
        blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
        self.blob_client = blob_service_client.get_blob_client(container=self.log_container, blob=self.path)
        self.df = pd.DataFrame(columns=['timestamp', 'zona', 'origen', 'fuente', 'tipo', 'archivo', 'codigo_fuente', 'linea', 'excepcion', 'mensaje', 'contenido'])
        self.fuente = fuente

    def get_logger_debug(self, msg):
        logger = logging.getLogger(msg)
        
        logger.setLevel(logging.INFO)
        
        return logger

    def add_log(self, msg, exit, tipo, optExcInfo = None):
        filename = None
        line_number = None
        exception_type = None
        exception_object = None
        exception_traceback = None
        if optExcInfo:
            exception_type, exception_object, exception_traceback = sys.exc_info()
            filename = exception_traceback.tb_frame.f_code.co_filename
            line_number = exception_traceback.tb_lineno
        self.df = pd.concat([self.df, pd.DataFrame({
                "timestamp":[str(int(time.time()))],
                "zona": ["zona-procesados"],
                "origen": ["SAP"],
                "fuente":[self.fuente],
                "tipo":[tipo],
                "archivo":[self.filename if self.filename else "N/A"],
                "codigo_fuente": [filename if filename else "N/A"],
                "linea":[line_number if line_number else "N/A"],
                "excepcion": [exception_type.__name__ if exception_type else "N/A"],
                "mensaje": [msg],
                "contenido":[str(exception_object)[:200] if exception_object else "N/A"],
            })], ignore_index=True)
        self.blob_client.upload_blob(self.df.to_csv(sep="|", header=True, index=False, encoding = 'utf-8'), overwrite=True)
        if exit:
            sys.exit()

    def error(self, msg, ignore=False, exit=True, optExcInfo=None):
        self.log.error(msg)
        if ignore:
            return
        self.add_log(msg, exit, "error", optExcInfo)
    
    def info(self, msg, ignore=True, optExcInfo=None):
        self.log.info(msg)
        if ignore:
            return
        self.add_log(msg, False, "info", optExcInfo)

# COMMAND ----------

class CleanProcess():
    def __init__(self, connection_string, connection_string_apex, in_container, actual_date, globallog):
        self.dl_connection = connection_string
        self.dl_connection_apex = connection_string_apex
        self.in_container = in_container
        self.actual_date = actual_date
        self.globallog = globallog
        self.mb5l = 0
    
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
            df_makt = spark.read.load(MAKTTableOrigin, format='parquet', header=True)
            df_mara = spark.read.load(MARATableOrigin, format='parquet', header=True)
            df_mbew = spark.read.load(MBEWTableOrigin, format='parquet', header=True)
            df_t030 = spark.read.load(T030TableOrigin, format='parquet', header=True)
            df_t001 = spark.read.load(T001TableOrigin, format='parquet', header=True)
            df_t001k = spark.read.load(T001KTableOrigin, format='parquet', header=True)
        except Exception as e:
            self.globallog.error(f'Error al leer la información de Zona Crudos', optExcInfo = sys.exc_info())
        
        try:
            #Select the necessary columns
            df_mara = df_mara.select(col("MATNR"), col("MEINS"))
            df_mbew = df_mbew.select(col("BWKEY"), col("MATNR"), col("LBKUM"), col("VERPR"), col("STPRS"), col("SALK3"),col("TIMESTAMP"))
            df_makt = df_makt.select(col("MATNR"), col("MAKTX"))
            df_t001k = df_t001k.select(col("BWKEY"), col("BUKRS"))
            df_t001 = df_t001.select(col("BUKRS"), col("BUTXT"), col("WAERS"))
        except Exception as e:
            self.globallog.error(f'Error al realizar un select sobre las columnas necesitadas', optExcInfo = sys.exc_info())
        
        try:
            # Making joins between SAP tables
            self.df_mb5l = df_mbew.join(df_makt, on="MATNR", how="left")
            self.df_mb5l = self.df_mb5l.join(df_mara, on="MATNR", how="left")
            self.df_mb5l = self.df_mb5l.join(df_t001k, on="BWKEY", how="left")
            self.df_mb5l = self.df_mb5l.join(df_t001, on="BUKRS", how="left")
        except Exception as e:
            self.globallog.error(f'Error al realizar los joins entre las tablas que conforman MB5L', optExcInfo = sys.exc_info())
    
    def get_sku_type(self):
        list_values = []
        
    def realing_sap_tables(self):
        try:
            self.df_mb5l = self.df_mb5l.withColumnRenamed("BWKEY", "aval").withColumnRenamed("MATNR", "sku").withColumnRenamed("MAKTX", "sku_description").withColumnRenamed("LBKUM", "total_stock").withColumnRenamed("VERPR", "variable_price").withColumnRenamed("STPRS", "standard_price").withColumnRenamed("SALK3", "total_value").withColumnRenamed("WAERS", "currency").withColumnRenamed("BUTXT", "company").withColumnRenamed("BUKRS", "company_code").withColumnRenamed("MEINS", "umb").withColumnRenamed("TIMESTAMP", "timestamp")
            self.df_mb5l = self.df_mb5l.withColumn("year", lit(date.today().year))
            self.df_mb5l = self.df_mb5l.withColumn("ingest_date", lit(self.actual_date))
            
            self.df_mb5l = self.df_mb5l.select(['aval', 'sku', 'sku_description', 'total_stock', 'umb', 'total_value', 'variable_price', 'standard_price', 'currency', 'company_code', 'company', 'timestamp', 'year', 'ingest_date'])
        except Exception as e:
            self.globallog.error(f'Error al renombrar y reordenas las columnas de MB5L', optExcInfo = sys.exc_info()) 
    
    def save_delta_table(self):
        try:
            self.df_mb5l.write.format("delta").mode("overwrite").save(MB5LTable)
        except Exception as e:
            self.globallog.error(f'Error al guardar la tabla MB5L', optExcInfo = sys.exc_info())

# COMMAND ----------

key_connection_datalake = os.environ.get('DLBELIVDATA_KEY_CONNECTION')
key_connection_datalake_apex = os.environ.get('DLBELIVAPEX_KEY_CONNECTION')
actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
mara_path_beliv = "SAP/SAP_ECC/MARA_Datos_generales_materiales/" + actual_date + "/"
mbew_path_beliv = "SAP/SAP_ECC/MBEW_Valoracion_Materiales/" + actual_date + "/"
mara_path_apex = "/maestros/materiales/bf_mara.parquet"
mbew_path_apex = "/maestros/materiales/bf_mbew.parquet"
dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
dl_connection_apex = os.environ.get('STORAGE_DLBELIVAPEX_CONNECTION')
in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
log_container = os.environ.get('LOG_CONTAINER')
log_file =  os.environ.get('LOG_FILE')
log = GlobalLog('MB5L.parquet', actual_date, 'MB5L', dl_connection, log_container, log_file)

# COMMAND ----------

log.info('Inicio del procesamiento en zona procesados de MB5L', ignore=False)
spark.conf.set("fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net", key_connection_datalake)

# COMMAND ----------

MAKTTableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/MAKT_Descripcion_Materiales/" + str(date.today().year) + "/" + date.today().strftime("%m") + "/01/"
MBEWTableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/MBEW_Valoracion_Materiales/" + str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day) + "/"
MARATableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/MARA_Datos_generales_materiales/" + str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day) + "/"
T030TableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/T030_Tabla_de_cuentas_estandar_agrupadas/" + str(date.today().year) + "/" + date.today().strftime("%m") + "/01/"
T001KTableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/T001K_Area_Valoracion/" + str(date.today().year) + "/" + date.today().strftime("%m") + "/01/"
T001TableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/T001_Codigos_Empresa/" + str(date.today().year) + "/" + date.today().strftime("%m") + "/01/"

MB5LTable = "abfss://zona-procesados@dlbelivdataprod.dfs.core.windows.net/sap/sap_ecc/MB5L/" + str(date.today().year) + "/"

# COMMAND ----------

def transformData():
    process_data = CleanProcess(dl_connection, dl_connection_apex, in_container, actual_date, log)
    process_data.extractFile(mara_path_apex, mara_path_beliv, 'MARA.parquet')
    process_data.extractFile(mbew_path_apex, mbew_path_beliv, 'MBEW.parquet')
    process_data.process_sap_tables()
    #process_data.get_sku_type()
    process_data.realing_sap_tables()
    process_data.save_delta_table()
    

# COMMAND ----------

transformData()
log.info('Fin del procesamiento en zona procesados de MB5L', ignore=False)
