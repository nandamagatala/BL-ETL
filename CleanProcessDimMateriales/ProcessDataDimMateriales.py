# Databricks notebook source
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

class CleanProcess():
    def __init__(self, path_apex, path_data, connection_string_apex, connection_string_data, in_container, out_container, actual_date, globallog):
        self.path_apex = path_apex
        self.path_data = path_data
        self.dl_connection_apex = connection_string_apex
        self.dl_connection_data = connection_string_data
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog

    def extractFile(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection_apex, container_name=self.in_container,  blob_name=path_file)
            print(path_file,self.dl_connection_apex,self.in_container)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            df = pd.read_parquet(self.file)
            
            columns = {
                "MANDT":"mandante",
                "COD_PRE":"product_presentation_code",
                "COD_MAR":"product_brand_code",
                "COD_MAT":"sku_sap_code",
                "DES_PRO30":"sku_sap_name",
                "COD_TIPO":"product_type_code",
                "COD_SABOR":"flavor_code",
                "COD_TAMANIO":"size_code",
                "COD_EMPAQ":"packaging_code",
                "COD_SEG":"segment_code",
                "COD_CAT":"category_code",
                "C8ONZ":"factor_8oz",
                "CCCON":"consolidated_cash_conversion_Factor",
                "CCSIO":"data_of_9_integers_and_6_decimals",
                "CHLITROS":"conversion_factor_to_hectoliters",
                "C12ONZ":"factor_12oz",
                "CFCARIB":"caribbean_physical_cash_conversion_factor",
                "COD_CATFRAN":"product_franchisor_code",
                "COD_CATBELIV":"product_category_group_code",
                "COD_MAT_ENV":"product_packaging_code",
                "COD_EXT":"product_brand_extension_code",
                "COD_COMBOS":"product_combo_code",
                "COD_VOLUMEN":"product_content_code",
                "COD_ADIC1":"product_business_line_code",
                "COD_ADIC2":"additional_field_code_2",
                "COD_ADIC3":"additional_field_code_3"
            }
            
            df = df.rename(columns=columns)

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            # Process to save data in zona-procesados
            df_parquet = df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/SKU.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar SKU SAP', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path_apex = os.environ.get('BLOB_BASE_DIM_MATERIALES_APEX')
    path_data = os.environ.get('BLOB_BASE_DIM_MATERIALES_BELIV')
    dl_connection_apex = os.environ.get('STORAGE_DLBELIVAPEX_CONNECTION')
    dl_connection_data = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('IN_CONTAINER')
    out_container = os.environ.get('OUT_CONTAINER')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file_apex = in_container + '/' + path_apex + 'bf_zmm_skus.parquet'
    log = GlobalLog('bf_zmm_skus.parquet', actual_date, 'sku SAP', dl_connection_data, log_container, log_file)

    clean_process = CleanProcess(path_apex, path_data, dl_connection_apex, dl_connection_data, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento sku sap', ignore=False)
    clean_process.extractFile(path_file_apex)
    clean_process.processData()
    log.info('Fin de Procesamiento sku sap', ignore=False)

# COMMAND ----------

transformData()
