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
            "origen": ["Catálogo de centros"],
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
            
    def processRegionData(self, path_region):
        try:
            self.extractFile(path_region)
            df_raw = pd.read_parquet(self.file)
            df_all = df_raw[["SPRAS", "LAND1", "BLAND", "BEZEI"]]

            df_all['prioridad'] = [2 if i == 'S' else (1 if i == 'E' else 0) for i in df_all['SPRAS']]

            df_all = df_all.sort_values(by=['prioridad'], ascending=False)
            
            df = df_all.drop_duplicates(subset=['LAND1', 'BLAND'])
            
            del df['prioridad']
            
            df.reset_index(drop=True)

            df = df[["LAND1", "BLAND", "BEZEI"]]
            
            columns = {
                "LAND1":"LAND1",
                "BLAND":"REGIO",
                "BEZEI":"BEZEI",
            }
            
            df = df.rename(columns=columns)

            return df

        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo de centros en el área de region', optExcInfo=sys.exc_info())
            
    def processData(self, path_region):
        try:
            df_raw = pd.read_parquet(self.file)
            df_all = df_raw[["WERKS", "NAME1", "NAME2", "BWKEY", "ORT01", "LAND1", "REGIO", "COUNC", "CITYC", "ADRNR", "SPRAS", "KUNNR", "LIFNR", "FABKL", "STRAS", "PSTLZ", "EKORG", "VKORG", "VTWEG", "SPART", "LET01", "LET02", "LET03", "TXNAM_MA1", "TXNAM_MA2", "TXNAM_MA3", "BETOL", "VSTEL"]]
            
            df_all['prioridad'] = [2 if i == 'S' else (1 if i == 'E' else 0) for i in df_all['SPRAS']]
            
            df_all = df_all.sort_values(by=['prioridad'], ascending=False)
            
            df = df_all.drop_duplicates(subset=['WERKS'])
            
            del df['prioridad']
            
            df.reset_index(drop=True)
            
            df_region = self.processRegionData(path_region)
            df = df.merge(df_region, on=['LAND1', 'REGIO'], how='left')
            df = df[["WERKS", "NAME1", "NAME2", "BWKEY", "ORT01", "LAND1", "REGIO", "BEZEI", "COUNC", "CITYC", "ADRNR", "SPRAS", "KUNNR", "LIFNR", "FABKL", "STRAS", "PSTLZ", "EKORG", "VKORG", "VTWEG", "SPART", "LET01", "LET02", "LET03", "TXNAM_MA1", "TXNAM_MA2", "TXNAM_MA3", "BETOL", "VSTEL"]]  

            columns = {
                "WERKS":"location_code",
                "NAME1":"location_name",
                "NAME2":"location_name2",
                "BWKEY":"valuation_area",
                "ORT01":"city",
                "LAND1":"country_code",
                "REGIO":"location_region_code",
                "BEZEI":"location_region_description",
                "COUNC":"county_code",
                "CITYC":"municipal_code",
                "ADRNR":"address",
                "SPRAS":"language_code",
                "KUNNR":"location_customer_code",
                "LIFNR":"location_vendor_code",
                "FABKL":"factory_calendar_code",
                "STRAS":"number_street",
                "PSTLZ":"postal_code",
                "EKORG":"purchasing_organization",
                "VKORG":"sales_organization_intercompany",
                "VTWEG":"distribution_channel_intercompany",
                "SPART":"sector_intercompany",
                "LET01":"days_first_reminder",
                "LET02":"days_second_reminder",
                "LET03":"days_third_reminder",
                "TXNAM_MA1":"name_first_vendor_declaration",
                "TXNAM_MA2":"name_second_vendor_declaration",
                "TXNAM_MA3":"name_third_vendor_declaration",
                "BETOL":"days_po_tolerance",
                "VSTEL":"shipping_point_receiving_point",
            }
            
            df = df.rename(columns=columns)

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            # Process to save data in zona-procesados
            df_parquet = df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_CENTROS.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo de centros', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path_apex = os.environ.get('BLOB_BASE_CATALOGO_CENTROS_APEX')
    path_data = os.environ.get('BLOB_BASE_CATALOGO_CENTROS_BELIV')
    path_region = os.environ.get('BLOB_BASE_CATALOGO_REGIONES')
    dl_connection_apex = os.environ.get('STORAGE_DLBELIVAPEX_CONNECTION')
    dl_connection_data = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file_apex = in_container + '/' + path_apex + 'bf_t001w.parquet'
    path_file_region = in_container + '/' + path_region + str(date.today().year) + "/" + date.today().strftime("%m") + "/" + date.today().strftime("%d") + '/T005U.parquet' 
    log = GlobalLog('bf_t001w.parquet', actual_date, 'Catálogo de centros', dl_connection_data, log_container, log_file)

    clean_process = CleanProcess(path_apex, path_data, dl_connection_apex, dl_connection_data, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento catálogo de centros', ignore=False)
    clean_process.extractFile(path_file_apex)
    clean_process.processData(path_file_region)
    log.info('Fin de Procesamiento catálogo de centros', ignore=False)

# COMMAND ----------

transformData()
