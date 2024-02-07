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
            df = pd.read_excel(self.file, sheet_name="Base PP")

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            columns = {
                "País":"country",
                "Categoría":"category",
                "Segmento":"segment",
                "Posición":"position",
                "Share of Market":"share_of_market",
                "Share of Segment":"share_of_segment",
                "PTC-Price to Consumer x U":"price_to_consumer_per_unit",
                "Precio Promedio PTC x U":"avg_price_to_consumer_per_unit",
                "Precio Promedio PTC x U - DTT":"avg_price_to_consumer_per_unit_dtt",
                "PTR-Price to Retail x Cj":"price_to_retail_per_case",
                "Marca":"brand",
                "ML x Unidad":"ml_per_unit",
                "Unidades x Caja":"units_per_case",
                "Tipo Empaque":"type_packaging",
                "Empresa":"enterprise",
                "DP":"dp",
                "DN":"dn",
                "ID 2":"id_2",
                "ID Imagen":"id_image",
                "ID":"id",
                "Censo Oferta":"censuss_offer",
                "Nuevo Precio PTC":"new_ptc",
                "Nuevo Precio PTR":"new_ptr"
            }
            df = df.rename(columns=columns)
            df['country'] = df['country'].astype(str)
            df['category'] = df['category'].astype(str)
            df['segment'] = df['segment'].astype(str)
            df['position'] = df['position'].astype(str)
#             df['share_of_market'] = df['share_of_market'].astype(str)
            df['share_of_segment'] = df['share_of_segment'].astype(str)
            df['price_to_consumer_per_unit'] = df['price_to_consumer_per_unit'].astype(str)
#             df['avg_price_to_consumer_per_unit'] = df['avg_price_to_consumer_per_unit'].astype(str)
#             df['avg_price_to_consumer_per_unit_dtt'] = df['avg_price_to_consumer_per_unit_dtt'].astype(str)
#             df['price_to_retail_per_case'] = df['price_to_retail_per_case'].astype(str)
            df['brand'] = df['brand'].astype(str)
#             df['ml_per_unit'] = df['ml_per_unit'].astype(str)
#             df['units_per_case'] = df['units_per_case'].astype(str)
            df['type_packaging'] = df['type_packaging'].astype(str)
            df['enterprise'] = df['enterprise'].astype(str)
#             df['dp'] = df['dp'].astype(str)
#             df['dn'] = df['dn'].astype(str)
#             df['id_2'] = df['id_2'].astype(str)
            df['id'] = df['id'].astype(str)
            df['censuss_offer'] = df['censuss_offer'].astype(str)
#             df['new_ptc'] = df['new_ptc'].astype(str)
#             df['new_ptr'] = df['new_ptr'].astype(str)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_dev)

            # Process to save data in zona-procesados
            df_parquet = df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + self.actual_date + '/PRICEPACK.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            print(sys.exc_info())
            self.globallog.error(
                f'Error al procesar PRICEPACK Finanzas', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_PRICEPACK_BELIV')
    dl_connection_prod = os.environ.get('DLBELIVDATA_CONNECTION')
    dl_connection_dev = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file = in_container + '/' + path + actual_date + '/PRICEPACK.xlsx'
    log = GlobalLog('PRICEPACK.xlsx', actual_date, 'Pricepack Finanzas', dl_connection_prod, log_container, log_file)

    clean_process = CleanProcess(path, dl_connection_prod, dl_connection_dev, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Sharepoint', ignore=False)
    clean_process.extractFileSharepoint(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Sharepoint', ignore=False)

# COMMAND ----------

transformData()
