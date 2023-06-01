# Databricks notebook source
# MAGIC %pip install pandas
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pyarrow
# MAGIC %pip install fastparquet

# COMMAND ----------

from datetime import date
from pandas.tseries.offsets import DateOffset
import pandas as pd
import io
import os
import sys
import time
import logging
import re
import json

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

BRANDS = [
    "Guitig_EC",
    "Tropical_EC",
    "220v_EC",
    "Frutaris_EC",
    "219_PE",
    "PETIT_USA",
    "Ting_UK",
    "Citric_AR",
    "Frutaris_PE",
    "Citric_CL",
    "Salutaris_GT",
    "Toma_Aqua",
    "Petit_GT",
    "Fruta_Fresca_GT",
    "OCA",
    "Ting_US",
    "Old_Jamaica_UK",
    "TESALIA_CONTIGO",
    # "Sinzú",
    "BE-LIV_COMPANY",
    "PURE_WATER_EC",
    "Citric_UY"
    ]
PLATFORMS = [
    "facebookads",
    "instagramads",
    "googleads"
    "displaygoogle",
    "searchgoogle",
    "youtubegoogle",
    "twitterads",
    "crossnetworkgoogle"
]
DATE = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
df = pd.DataFrame(columns=['brand','platform','metric', 'label', 'value', 'period', 'ingest_date', 'year'])

# COMMAND ----------

class CleanProcess():
    def __init__(self, path, connection_string, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog
        self.df = pd.DataFrame(columns=['brand','platform','metric', 'label', 'value', 'period', 'ingest_date', 'year'])

    def extractFile(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            bunker = json.loads(self.file.getvalue().decode())
            available_media = bunker['available_media']
            for key in available_media.keys():
                if type(available_media[key]) is dict and key in PLATFORMS:
                    number = list(available_media[key].keys())[0]
                    metrics = available_media[key][number]['ads']['totals']['metrics']
                    for metric in metrics:
                        self.df = pd.concat([
                            self.df,
                            pd.DataFrame({
                                'brand': [bunker['brand']['name']],
                                'platform': [key],
                                'metric': [metrics[metric]['metric']],
                                'label': [metrics[metric]['label']],
                                'value': [metrics[metric]['value']],
                                'period': [pd.to_datetime(self.actual_date) - DateOffset(months=1)],
                                'ingest_date': [pd.to_datetime(DATE)],
                                'year': [pd.to_datetime(self.actual_date).year]
                            })
                        ], ignore_index=True)

            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Bunker', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_BUNKER_BELIV')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = DATE
    log = GlobalLog('Bunker', actual_date, 'Bunker', dl_connection, log_container, log_file)
    
    log.info('Inicio de Procesamiento', ignore=False)
    clean_process = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)
    for brand in BRANDS:
        file_name = brand + ".json"
        path_file = in_container + '/' + path + actual_date + '/' + file_name
        print(path_file)
        clean_process.extractFile(path_file)
        clean_process.processData()  
    clean_process.df['value'] = clean_process.df['value'].astype(str)

    # Process to save data in zona-procesados
    df_parquet = clean_process.df.to_parquet(index=False)

    blob_service_client = BlobServiceClient.from_connection_string(clean_process.dl_connection)
    blob_client = blob_service_client.get_blob_client(container=clean_process.out_container, blob=(clean_process.path + clean_process.actual_date + '/BUNKER.parquet'))
    blob_client.upload_blob(df_parquet, overwrite=True)

    log.info('Fin de Procesamiento', ignore=False)

# COMMAND ----------

transformData()
