# Databricks notebook source
# MAGIC %pip install pandas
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
    def __init__(self, path, connection_prod_string, connection_dev_string, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection_prod = connection_prod_string
        self.dl_connection_dev = connection_dev_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog

    def extractFileSharepoint(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection_prod, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            df = pd.read_excel(self.file, sheet_name="DATA")

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            columns = {
                "IDMODELO":"id_model",
                "SOC_BELIV":"soc_beliv",
                "Soc_GL_VENTA":"soc_gl_sale",
                "Soc_GL_COSTO":"soc_gl_cost",
                "CTA_VOL":"acc_vol",
                "CTA_VOL8":"acc_vol8",
                "CTA_VENTA":"acc_sale",
                "CTA_COSTO":"acc_cost",
                "REGRESA":"return",
                "TIPOPRODUCTO":"sku_type",
                "MODELO":"model",
                "Días Piso":"floor_days",
                "Innovación":"innovation",
                "Extracción":"extraction",
                "ModeloOperador":"operator_model",
                "Fee CM":"fee_cm",
                "%NWSP":"percentage_nwsp",
                "% Precio":"percentage_price",
                "%Costo":"percentage_cost",
                "TypeCosto":"type_cost",
                "CostoTarima":"pallet_cost",
                "Contenedor x Cliente":"container_per_customer",
                "AgrupacionLS":"livsmart_grouping",
                "Código por cobrar":"code_receivable",
                "Código por pagar":"code_to_pay",
                "Código Sap":"client_sap_code",
                "SKU":"sku",
                " ":"id_nr"
            }
            df = df.rename(columns=columns)
            df['id_model'] = df['id_model'].astype(str)
            df['soc_beliv'] = df['soc_beliv'].astype(str)
            df['soc_gl_sale'] = df['soc_gl_sale'].astype(str)
            df['soc_gl_cost'] = df['soc_gl_cost'].astype(str)
            df['acc_vol'] = df['acc_vol'].astype(str)
            df['acc_vol8'] = df['acc_vol8'].astype(str)
            df['acc_sale'] = df['acc_sale'].astype(str)
            df['acc_cost'] = df['acc_cost'].astype(str)
            df['return'] = df['return'].astype(str)
            df['sku_type'] = df['sku_type'].astype(str)
            df['model'] = df['model'].astype(str)
#             df['floor_days'] = df['floor_days'].astype(str)
            df['innovation'] = df['innovation'].astype(str)
            df['extraction'] = df['extraction'].astype(str)
            df['operator_model'] = df['operator_model'].astype(str)
            df['fee_cm'] = df['fee_cm'].astype(str)
            df['percentage_nwsp'] = df['percentage_nwsp'].astype(str)
            df['percentage_price'] = df['percentage_price'].astype(str)
            df['percentage_cost'] = df['percentage_cost'].astype(str)
            df['type_cost'] = df['type_cost'].astype(str)
            df['pallet_cost'] = df['pallet_cost'].astype(str)
            df['container_per_customer'] = df['container_per_customer'].astype(str)
            df['livsmart_grouping'] = df['livsmart_grouping'].astype(str)
            df['code_receivable'] = df['code_receivable'].astype(int)
#             df['code_to_pay'] = df['code_to_pay'].astype(int)
#             df['client_sap_code'] = df['client_sap_code'].astype(int)
            df['sku'] = df['sku'].astype(str)
            df['id_nr'] = df['id_nr'].astype(str)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_dev)

            # Process to save data in zona-procesados
            df_parquet = df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + self.actual_date + '/MODELOS.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            print(sys.exc_info())
            self.globallog.error(
                f'Error al procesar MODELOS Finanzas', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_MODELOS_BELIV')
    dl_connection_prod = os.environ.get('DLBELIVDATA_CONNECTION')
    dl_connection_dev = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file = in_container + '/' + path + actual_date + '/MODELOS.xlsx'
    log = GlobalLog('MODELOS.xlsx', actual_date, 'Modelos Finanzas', dl_connection_prod, log_container, log_file)

    clean_process = CleanProcess(path, dl_connection_prod, dl_connection_dev, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Sharepoint', ignore=False)
    clean_process.extractFileSharepoint(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Sharepoint', ignore=False)

# COMMAND ----------

transformData()
