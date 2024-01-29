# Databricks notebook source
# MAGIC %pip install pandas==2.1.0
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pyarrow
# MAGIC %pip install fastparquet

# COMMAND ----------

import pandas as pd
import io
import os
import sys
import time
import logging
import fsspec

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient

# COMMAND ----------

class GlobalLog:

    def __init__(self, filename, actual_date, fuente, dl_connection, log_container, log_file):
        self.filename = filename
        self.log = self.get_logger_debug(
            f'Inicio de Función CleanProcess {filename}')
        self.dl_connection = dl_connection
        self.log_container = log_container
        self.log_file = log_file + str(int(time.time())) + ".csv"
        self.path = actual_date + "/" + self.log_file
        blob_service_client = BlobServiceClient.from_connection_string(
            self.dl_connection)
        self.blob_client = blob_service_client.get_blob_client(
            container=self.log_container, blob=self.path)
        self.df = pd.DataFrame(columns=['timestamp', 'zona', 'origen', 'fuente', 'tipo',
                               'archivo', 'codigo_fuente', 'linea', 'excepcion', 'mensaje', 'contenido'])
        self.fuente = fuente

    def get_logger_debug(self, msg):
        logger = logging.getLogger(msg)

        logger.setLevel(logging.INFO)

        return logger

    def add_log(self, msg, exit, tipo, optExcInfo=None):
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
            "timestamp": [str(int(time.time()))],
            "zona": ["zona-procesados"],
            "origen": ["Catálogo de sociedades"],
            "fuente":[self.fuente],
            "tipo":[tipo],
            "archivo":[self.filename if self.filename else "N/A"],
            "codigo_fuente": [filename if filename else "N/A"],
            "linea":[line_number if line_number else "N/A"],
            "excepcion": [exception_type.__name__ if exception_type else "N/A"],
            "mensaje": [msg],
            "contenido":[str(exception_object)[:200] if exception_object else "N/A"],
        })], ignore_index=True)
        self.blob_client.upload_blob(self.df.to_csv(
            sep="|", header=True, index=False, encoding='utf-8'), overwrite=True)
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
    def __init__(self, path_data, connection_string_data, out_container, actual_date, globallog):
        self.path_data = path_data
        self.dl_connection_data = connection_string_data
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog

    def extractFile(self, table_name):
        try:
            df_spark = spark.read.table(table_name)
            df = df_spark.toPandas()
            self.dataframe = df
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            df_raw = self.dataframe
            df_all = df_raw[["BUKRS", "BUTXT", "ORT01", "LAND1", "WAERS", "SPRAS", "RCOMP", "ADRNR", "FIKRS", "KTOPL", "WAABW", "PERIV", "KOKFI", "OPVAR"]]
            
            df_all['prioridad'] = [2 if i == 'S' else (1 if i == 'E' else 0) for i in df_all['SPRAS']]
            
            df_all = df_all.sort_values(by=['prioridad'], ascending=False)
            
            df = df_all.drop_duplicates(subset=['BUKRS'])
            
            del df['prioridad']
            
            df.reset_index(drop=True)
            
            columns = {
                "BUKRS":"organization_code",
                "BUTXT":"organization_name",
                "ORT01":"city",
                "LAND1":"country_code",
                "WAERS":"currency_code",
                "SPRAS":"language_code",
                "RCOMP":"gl_society_code",
                "ADRNR":"addresss",
                "FIKRS":"cp_entity_code",
                "KTOPL":"chart_account",
                "WAABW":"maximum_deviation",
                "PERIV":"exercise_variant",
                "KOKFI":"asignation_indicator",
                "OPVAR":"posting_period_variant",
            }
            
            df = df.rename(columns=columns)

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_SOCIEDADES.parquet'))
            # Process to save data in zona-procesados
            df.to_parquet('memory://temp.parquet',index=False)
            with fsspec.open('memory://temp.parquet', 'rb') as file:
                df_parquet = file.read()
                blob_client.upload_blob(df_parquet, overwrite=True)
                
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo de sociedades', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    table_name = os.environ.get('DATABRICKS_SAP_TABLE_NAME')
    path_data = os.environ.get('BLOB_BASE_CATALOGO_SOCIEDADES_BELIV')
    dl_connection_data = os.environ.get('DLBELIVDATA_CONNECTION')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    
    log = GlobalLog(f'table -> {table_name}', actual_date, 'Catálogo de sociedades', dl_connection_data, log_container, log_file)

    clean_process = CleanProcess(path_data, dl_connection_data, out_container, actual_date, log)

    log.info('Inicio de Procesamiento catálogo de sociedades', ignore=False)
    clean_process.extractFile(table_name)
    clean_process.processData()
    log.info('Fin de Procesamiento catálogo de sociedades', ignore=False)

# COMMAND ----------

transformData()
