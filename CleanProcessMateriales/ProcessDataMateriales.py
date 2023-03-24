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
            df = pd.read_excel(self.file, sheet_name="DATA", keep_default_na=False)

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

#             columns = {
#                 "Material":"sku",
#                 "Descripción":"description",
#                 "Categoría":"category",
#                 "Abr. Categoría":"abr_category",
#                 "Sub-Categoría":"sub_category",
#                 "Cluster 3X":"cluster_3x",
#                 "Frentes":"fronts",
#                 "Marca":"brand",
#                 "Sabor":"flavor",
#                 "Material BPC":"sku_bpc",
#                 "Cantidad":"content",
#                 "Unidad de Medida":"um",
#                 "Envase":"packaging",
#                 "Composición":"composition",
#                 "Clasificación":"pot_model",
#                 "Factor  8oz":"factor_8oz",
#                 "Un x caja":"units_per_case",
#                 "Franquiciador":"franchisor",
#                 "Owner":"owner",
#                 "Segmento":"segment",
#                 "Cluster Cat":"category_cluster",
#                 "TIPO2":"type",
#                 "Cajas x tarima":"cases_per_pallet",
#                 "Planta":"manufactures"
#             }
            
            columns = {
                "Material":"sku",
                "Descripción_B":"description",
                "Categoría":"category",
                "Abr. Categoría":"abr_category",
                "Sub-Categoría":"sub_category",
                "Cluster 3X":"cluster_3x",
                "Frentes":"fronts",
                "Marca":"brand",
                "Sabor":"flavor",
                "Material BPC":"sku_bpc",
                "Clas":"class",
                "Contenido":"content",
                "UM":"um",
                "Tamaño":"size",
                "Envase":"packaging",
                "Composición":"composition",
                "Modelo POT":"pot_model",
                "Factor":"factor",
                "Unidades_B":"units_per_case",
                "Franquiciador":"franchisor",
                "Owner":"owner",
                "Planta":"manufactures",
                "Segmento":"segment",
                "Cluster Cat":"category_cluster",
                "TIPO":"type",
            }
            
            
            df = df.rename(columns=columns)
            
            # remove row where condition is sku == 'Material'
            print(len(df))
            df = df[df.sku != 'Material'].copy()
            print(len(df))
            
#             df['sku'] = df['sku'].astype(str)
#             df['description'] = df['description'].astype(str)
#             df['category'] = df['category'].astype(str)
#             df['abr_category'] = df['abr_category'].astype(str)
#             df['sub_category'] = df['sub_category'].astype(str)
#             df['cluster_3x'] = df['cluster_3x'].astype(str)
#             df['fronts'] = df['fronts'].astype(str)
#             df['brand'] = df['brand'].astype(str)
#             df['flavor'] = df['flavor'].astype(str)
#             df['sku_bpc'] = df['sku_bpc'].astype(str)
#             df['content'] = df['content'].astype(str)
#             df['um'] = df['um'].astype(str)
#             df['packaging'] = df['packaging'].astype(str)
#             df['composition'] = df['composition'].astype(str)
#             df['pot_model'] = df['pot_model'].astype(str)
#             df['factor_8oz'] = df['factor_8oz'].astype(str)
#             df['units_per_case'] = df['units_per_case'].astype(str)
#             df['franchisor'] = df['franchisor'].astype(str)
#             df['owner'] = df['owner'].astype(str)
#             df['segment'] = df['segment'].astype(str)
#             df['category_cluster'] = df['category_cluster'].astype(str)
#             df['type'] = df['type'].astype(str)
#             df['cases_per_pallet'] = df['cases_per_pallet'].astype(str)
#             df['manufactures'] = df['manufactures'].astype(str)

            df["sku"] = df["sku"].astype(str)
            df["description"] = df["description"].astype(str)
            df["category"] = df["category"].astype(str)
            df["abr_category"] = df["abr_category"].astype(str)
            df["sub_category"] = df["sub_category"].astype(str)
            df["cluster_3x"] = df["cluster_3x"].astype(str)
            df["fronts"] = df["fronts"].astype(str)
            df["brand"] = df["brand"].astype(str)
            df["flavor"] = df["flavor"].astype(str)
            df["sku_bpc"] = df["sku_bpc"].astype(str)
            df["class"] = df["class"].astype(str)
            df["content"] = df["content"].astype(str)
            df["um"] = df["um"].astype(str)
            df["size"] = df["size"].astype(str)
            df["packaging"] = df["packaging"].astype(str)
            df["composition"] = df["composition"].astype(str)
            df["pot_model"] = df["pot_model"].astype(str)
            df["factor"] = df["factor"].astype(str)
            df["units_per_case"] = df["units_per_case"].astype(str)
            df["franchisor"] = df["franchisor"].astype(str)
            df["owner"] = df["owner"].astype(str)
            df["manufactures"] = df["manufactures"].astype(str)
            df["segment"] = df["segment"].astype(str)
            df["category_cluster"] = df["category_cluster"].astype(str)
            df["type"] = df["type"].astype(str)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_dev)

            # Process to save data in zona-procesados
            df_parquet = df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + self.actual_date + '/SKU_FINANZAS.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            print(sys.exc_info())
            self.globallog.error(
                f'Error al procesar SKU Finanzas', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_SKU_BELIV')
    dl_connection_prod = os.environ.get('DLBELIVDATA_CONNECTION')
    dl_connection_dev = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file = in_container + '/' + path + actual_date + '/SKU.xlsx'
    log = GlobalLog('SKU.xlsx', actual_date, 'SKU Finanzas', dl_connection_prod, log_container, log_file)

    clean_process = CleanProcess(path, dl_connection_prod, dl_connection_dev, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Sharepoint', ignore=False)
    clean_process.extractFileSharepoint(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Sharepoint', ignore=False)

# COMMAND ----------

transformData()
