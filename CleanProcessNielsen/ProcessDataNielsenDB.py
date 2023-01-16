# Databricks notebook source
from datetime import date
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

import pyspark.pandas as ps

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
            "origen": ["Nielsen"],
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

SKUS = [
    "beliv_centro_america/aguas",
    "beliv_centro_america/jugos_nectares",
    "beliv_ecuador/aguas",
    "beliv_ecuador/energizantes",
    "beliv_ecuador/gaseosas",
]

# COMMAND ----------

class CleanProcess():
    def __init__(self, path, connection_string, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file_dim = ""
        self.file_fact_data = ""
        self.file_fct = ""
        self.file_mkt = ""
        self.file_per = ""
        self.file_prod = ""
        self.globallog = globallog
        self.df = pd.DataFrame(columns=['country','mkt_tag','prod_tag', 'per_tag', 'kpi', 'value'])

    def extractFile(self, sku):
        try:
            path_file = self.in_container + '/' + self.path + sku  + '/dim/' + self.actual_date + '/dim.csv'
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_dim = bytes_data

            path_file = self.in_container + '/' + self.path + sku  + '/fact_data/' + self.actual_date + '/fact_data.csv'
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_fact_data = bytes_data

            path_file = self.in_container + '/' + self.path + sku  + '/fct/' + self.actual_date + '/fct.csv'
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_fct = bytes_data

            path_file = self.in_container + '/' + self.path + sku  + '/mkt/' + self.actual_date + '/mkt.csv'
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_mkt = bytes_data

            path_file = self.in_container + '/' + self.path + sku  + '/per/' + self.actual_date + '/per.csv'
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_per = bytes_data

            path_file = self.in_container + '/' + self.path + sku  + '/prod/' + self.actual_date + '/prod.csv'
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_prod = bytes_data
        except Exception as e:
            self.globallog.error(f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

    def processData(self, country):
        try:
            self.file_dim.seek(0)
            self.file_fact_data.seek(0)
            self.file_fct.seek(0)
            self.file_mkt.seek(0)
            self.file_per.seek(0)
            self.file_prod.seek(0)
            
#             dim = pd.read_csv(self.file_dim, encoding='ISO-8859-3', sep='|', dtype=object)
#             fact_data = pd.read_csv(self.file_fact_data, encoding='ISO-8859-3', sep='|', dtype=object)
#             fct = pd.read_csv(self.file_fct, encoding='ISO-8859-3', sep='|', dtype=object)
#             mkt = pd.read_csv(self.file_mkt, encoding='ISO-8859-3', sep='|', dtype=object)
#             per = pd.read_csv(self.file_per, encoding='ISO-8859-3', sep='|', dtype=object)
#             prod = pd.read_csv(self.file_prod, encoding='ISO-8859-3', sep='|', dtype=object)
            
            dim = spark.read(self.file_dim).format('csv')
#             fact_data = spark.read.load(self.file_fact_data, format='csv')
#             fct = spark.read.load(self.file_fct, format='csv')
#             mkt = spark.read.load(self.file_mkt, format='csv')
#             per = spark.read.load(self.file_per, format='csv')
#             prod = spark.read.load(self.file_prod, format='csv')
            
            

#             columns = fct[['TAG', 'SHORT']].copy().set_index('TAG').to_dict()
#             fact_data.columns = fact_data.columns.to_series().map(lambda key: columns.get("SHORT").get(key) if key in columns.get("SHORT") else key)
#             fact_data["MKT_TAG"] = fact_data["MKT_TAG"].map(mkt.set_index("TAG")["SHORT"])
#             fact_data["PROD_TAG"] = fact_data["PROD_TAG"].map(prod.set_index("TAG")["SHORT"])
#             fact_data["PER_TAG"] = fact_data["PER_TAG"].map(per.set_index("TAG")["SHORT"])
            
#             columns = list(fact_data.columns)
#             df = pd.melt(fact_data, id_vars=columns[0:3],value_vars=columns[3:],var_name='kpi',value_name='value')

#             fact_data['country'] = country
            self.df = fact_data

#             self.df = pd.concat([
#                 self.df,
#                 df,
#             ], ignore_index=True)
            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Nielsen', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_NIELSEN_BELIV')
    dl_connection = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('IN_CONTAINER')
    out_container = os.environ.get('OUT_CONTAINER')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    actual_date = "2022/10/13"
    
    log = GlobalLog('Nielsen', actual_date, 'Nielsen', dl_connection, log_container, log_file)
    
    log.info('Inicio de Procesamiento', ignore=False)
    clean_process = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)
    for sku in SKUS:
        spark.conf.set("fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net",os.environ.get('AZURE_KEY'))
        origin_dim = f"abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/" + clean_process.path + sku  + '/dim/' + clean_process.actual_date + '/dim.csv'
        origin_fact_data = f"abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/" + clean_process.path + sku  + '/fact_data/' + clean_process.actual_date + '/fact_data.csv'
        origin_fct = f"abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/" + clean_process.path + sku  + '/fct/' + clean_process.actual_date + '/fct.csv'
        origin_mkt = f"abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/" + clean_process.path + sku  + '/mkt/' + clean_process.actual_date + '/mkt.csv'
        origin_per = f"abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/" + clean_process.path + sku  + '/per/' + clean_process.actual_date + '/per.csv'
        origin_prod = f"abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/" + clean_process.path + sku  + '/prod/' + clean_process.actual_date + '/prod.csv'
        
        dim = spark.read.load(origin_dim, format='csv', header=True, sep='|')
        fact_data = spark.read.load(origin_fact_data, format='csv', header=True, sep='|')
        fct = spark.read.load(origin_fct, format='csv', header=True, sep='|')
        mkt = spark.read.load(origin_mkt, format='csv', header=True, sep='|')
        per = spark.read.load(origin_per, format='csv', header=True, sep='|')
        prod = spark.read.load(origin_prod, format='csv', header=True, sep='|')
        
        columns = fct[['TAG', 'SHORT']].set_index('TAG').to_dict()
#         fact_data.columns = fact_data.columns.to_series().map(lambda key: columns.get("SHORT").get(key) if key in columns.get("SHORT") else key)
#         fact_data["MKT_TAG"] = fact_data["MKT_TAG"].map(mkt.set_index("TAG")["SHORT"])
#         fact_data["PROD_TAG"] = fact_data["PROD_TAG"].map(prod.set_index("TAG")["SHORT"])
#         fact_data["PER_TAG"] = fact_data["PER_TAG"].map(per.set_index("TAG")["SHORT"])

#         columns = list(fact_data.columns)
#         df = pd.melt(fact_data, id_vars=columns[0:3],value_vars=columns[3:],var_name='kpi',value_name='value')

#         fact_data['country'] = country
#         self.df = fact_data
    
    
    
#         clean_process.extractFile(sku)
#         clean_process.processData(sku.split("/")[0])
        print(sku.split("/")[0])
        print(columns)
    # Process to save data in zona-procesados
#     df_parquet = clean_process.df.to_parquet(index=False)

#     blob_service_client = BlobServiceClient.from_connection_string(clean_process.dl_connection)
#     blob_client = blob_service_client.get_blob_client(container=clean_process.out_container, blob=(clean_process.path + clean_process.actual_date + '/NIELSEN.parquet'))
#     blob_client.upload_blob(df_parquet, overwrite=True)

#     log.info('Fin de Procesamiento', ignore=False)

# COMMAND ----------

transformData()
