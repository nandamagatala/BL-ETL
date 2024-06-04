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

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient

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
        self.df = pd.DataFrame(columns=['timestamp', 'zona', 'origen', 'fuente', 'tipo','archivo', 'codigo_fuente', 'linea', 'excepcion', 'mensaje', 'contenido'])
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
            "origen": ["Sharepoint"],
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
    def __init__(self, path, path_usa, connection_string, in_container, out_container, actual_date, globallog):
        self.path = path
        self.path_usa = path_usa
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.file_usa = ""
        self.globallog = globallog

    def extractFileSharepoint(self, path_file, no_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            if no_file == 1:
                self.file = bytes_data
            if no_file == 2:
                self.file_usa = bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

    def processData(self):
        try:            
            df_usa = pd.read_excel(self.file_usa, sheet_name="Hoja1")
            df_usa = df_usa[['Código SAP', 'IDENTIFICADOR']]
            columns = {
                'Código SAP':'client_code_custom',
                'IDENTIFICADOR':'id_client_usa',
            }
            
            df_usa = df_usa.rename(columns=columns)
            df_usa = df_usa.drop_duplicates(subset=['client_code_custom'])            
            
            df = pd.read_excel(self.file, sheet_name="DATA")

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

#             columns = {
#                 "Código_SAP":"client_code",
#                 "Nombre SAP":"client_name",
#                 "Cliente":"client",
#                 "Ab.Cliente":"abr_client",
#                 "Código":"code",
#                 "Company":"company",
#                 "FM":"fm",
#                 "Field":"field",
#                 "Región":"region",
#                 "Continente":"continent",
#                 "Cluster":"cluster",
#                 "Tipo":"type",
#                 "CEBE":"cebe",
#                 "País":"country",
#                 "Abr. País":"abr_country",
#                 "País WEB":"web_country",
#                 "Condición de pago":"payment_condition",
#                 "dias de venta hábiles promedio":"avg_business_day",
#                 "Modelo de pronóstico":"forecast_model"
#             }

            columns = {
                "Código_SAP":"client_code",
                "Nombre SAP":"client_name",
                "Cliente":"client",
                "C. Unico":"unique_code",
                "Ab.Cliente":"abr_client",
                "Código":"code",
                "Company":"company",
                "C. Unico P":"unique_code_p",
                "FM":"fm",
                "Región":"region",
                "Continente":"continent",
                "Cluster":"cluster",
                "Tipo":"type",
                "CEBE":"cebe",
                "País":"country",
                "Abr. País":"abr_country",
                "País WEB":"web_country",
            }
            df = df.rename(columns=columns)
            
            df['unique_code'] = df['unique_code'].astype(str)
            df["client_code"]=df["client_code"].astype(str)
            df["unique_code_p"]=df["unique_code_p"].astype(str)
            df["code"]=df["code"].astype(str)
            df["Orden"]=df["Orden"].astype(float)
            df_usa["client_code_custom"]=df_usa["client_code_custom"].astype(str)
    

            df["id_client_usa"] = df["client_code"].map(df_usa.set_index("client_code_custom")["id_client_usa"])
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)

            # Process to save data in zona-procesados
            df_parquet = df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + self.actual_date + '/CLIENTES.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Clientes', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_CLIENTES_BELIV')
    path_usa = os.environ.get('BLOB_BASE_CLIENTES_USA_BELIV')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file = in_container + '/' + path + actual_date + '/CLIENTES.xlsx'
    path_usa = in_container + '/' + path_usa + str(date.today().year) + "/" + str(date.today().month) + '/1/ClientesUSA.xlsx'
    log_date = str(date.today().year) + "/" + str(date.today().month).zfill(2) + "/" + str(date.today().day).zfill(2)
    log = GlobalLog('CLIENTES.xlsx', log_date, 'Clientes', dl_connection, log_container, log_file)

    clean_process = CleanProcess(path, path_usa, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Sharepoint', ignore=False)
    clean_process.extractFileSharepoint(path_file,1)
    clean_process.extractFileSharepoint(path_usa,2)
    clean_process.processData()
    log.info('Fin de Procesamiento Sharepoint', ignore=False)

# COMMAND ----------

transformData()
