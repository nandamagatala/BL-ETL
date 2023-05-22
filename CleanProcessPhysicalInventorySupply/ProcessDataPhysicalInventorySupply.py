# Databricks notebook source
# MAGIC %pip install pandas
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install pyarrow
# MAGIC %pip install openpyxl

# COMMAND ----------

import pandas as pd
import pyarrow as pa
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
    def __init__(self, path, connection_string, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ''
        self.globallog = globallog
        
    def extractFileSharepoint(self, path_file):
        try:
            print(path_file)
            path_file = path_file.replace((self.in_container + '/'),'')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name = self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(f'Error al obtener el documento del container zona-crudos', optExcInfo = sys.exc_info())
    
    def processInventoryData(self):
        try:
            df = pd.read_excel(self.file, sheet_name=0, names=['report_date','copacker','inventory_date','brand','sku','sku_description','physical_inventory','status','substatus','production_date','expiration_date'])
            df = df.reset_index(drop=True)
            
            df['year'] = [pd.to_datetime(x).year for x in list(df['inventory_date'])]
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            # Process to save data in zona-procesados
            
            df_parquet = df.to_parquet(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + str(date.today().year) +'/' + 'physical_inventory_supply.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Daily Sales', optExcInfo = sys.exc_info())
        
    def processInventoryDictionary(self):
        try:
            df = pd.read_excel(self.file, sheet_name=0, names=['external_sku','external_sku_description','external_measure_unit','copacker','internal_sku','internal_sku_description','internal_measure_unit','conversion_factor','size','society', 'description_center','center','warehouse','sku_type'])
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df = df.astype({'internal_sku': 'string'})
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            
            # Process to save data in zona-procesados
            
            df_parquet = df.to_parquet(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + str(date.today().year) + "/" + 'dictionary_external_inventory_supply' + '.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
              
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Product Attributes', optExcInfo = sys.exc_info())
        
 

# COMMAND ----------

def transformData():
        path1 = os.environ.get('BLOB_BASE_INVENTORY_SUPPLY_DICTIONARY')
        path2 = os.environ.get('BLOB_BASE_INVENTORY_SUPPLY_DATA')
        dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
        in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
        out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
        log_container = os.environ.get('LOG_CONTAINER')
        log_file = os.environ.get('LOG_FILE')
        actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
        path_file =   in_container + '/' + path1 + str(date.today().year) + '/' + str(date.today().month) + '/' + str(date.today().day) + '/Diccionario.xlsx'
        log = GlobalLog(path_file, actual_date, 'Inventario Físico', dl_connection, log_container, log_file)
        
        log.info('Inicio del procesamiento en zona procesados de Inventario Externo Físico Supply', ignore=False)
        process_data = CleanProcess(path1, dl_connection, in_container, out_container, actual_date, log)
        process_data.extractFileSharepoint(path_file)
        process_data.processInventoryDictionary()
        path_file =   in_container + '/' + path2 + str(date.today().year) + '/' + str(date.today().month)+ '/' + str(date.today().day) + '/FormatoFinalInventariosExternos.xlsx'
        process_data = CleanProcess(path2, dl_connection, in_container, out_container, actual_date, log)
        process_data.extractFileSharepoint(path_file)
        process_data.processInventoryData()
        log.info('Fin del procesamiento en zona procesados de Inventario Externo Físico Supply', ignore=False)

# COMMAND ----------

transformData()
