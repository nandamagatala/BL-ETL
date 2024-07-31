# Databricks notebook source
# MAGIC %pip install pandas
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pyarrow
# MAGIC %pip install fastparquet

# COMMAND ----------

from datetime import date
import pandas as pd
import io
import os
import sys
import time
import logging
import re
import json
from sys import getsizeof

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

# BASES = [
#     "beliv_centro_america/aguas",
#     "beliv_centro_america/jugos_nectares",
#     "beliv_ecuador/aguas",
#     "beliv_ecuador/energizantes",
#     "beliv_ecuador/gaseosas",
# ]

COLUMNAS = {
    "beliv_centro_america/aguas": {
        "HIER_NUM":"hier_num",
        "HIER_LEVEL_NUM":"hier_level_num",
        "SEGMENTO-4":"segment",
        "FABRICANTE":"producer",
        "MARCA":"brand",
#         "TAMANOS-1":"size",
        "TAMANOS":"size",
        "ENVASE":"container"
    },
    "beliv_centro_america/jugos_nectares": {
        "HIER_NUM":"hier_num",
        "HIER_LEVEL_NUM":"hier_level_num",
        "SEGMENTO-6":"segment",
        "FABRICANTE":"producer",
        "MARCA":"brand",
        "SUBMARCA":"sub_brand",
        "ENVASE-1":"container",
        "TAMANO-29":"size"
    },
#     agregar columna segment value gas
#     "beliv_ecuador/aguas": {
#         "HIER_NUM":"hier_num",
#         "HIER_LEVEL_NUM":"hier_level_num",
#         "FABRICANTE":"producer",
#         "MARCA":"brand",
#         "PESO":"size",
#         "SABOR":"flavor",
#         "EMPAQUE/ENVASE.":"container"
#     },
# #     agregar la columna segment value energia
#     "beliv_ecuador/energizantes": {
#         "HIER_NUM":"hier_num",
#         "HIER_LEVEL_NUM":"hier_level_num",
#         "FABRICANTE":"producer",
#         "MARCA":"brand",
#         "EMPAQUE/ENVASE":"container",
#         "PESO":"size"
#     },
#     "beliv_ecuador/gaseosas":{
#         "HIER_NUM":"hier_num",
#         "HIER_LEVEL_NUM":"hier_level_num",
#         "SEGMENTO SABORES":"segment",
#         "FABRICANTE":"producer",
#         "MARCA":"brand",
#         "SUBMARCA":"sub_brand",
#         "PESO":"size",
#         "SABOR":"flavor"
#     },
}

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
        self.df = pd.DataFrame(columns=['hier_level_num', 'segment', 'producer', 'brand', 'sub_brand', 'size', 'container', 'flavor', 'geographical_base','base','period','mkt_tag','prod_tag', 'per_tag', 'kpi', 'value','ingest_date','year'])

    def extractFile(self, base):
        try:
            path_file = self.in_container + '/' + self.path + base  + '/dim/' + self.actual_date + '/dim.csv'
            path_file = path_file.replace((self.in_container + '/'), '')
            print(path_file)
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_dim = bytes_data

            path_file = self.in_container + '/' + self.path + base  + '/fact_data/' + self.actual_date + '/fact_data.csv'
            path_file = path_file.replace((self.in_container + '/'), '')
            print(path_file)
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_fact_data = bytes_data

            path_file = self.in_container + '/' + self.path + base  + '/fct/' + self.actual_date + '/fct.csv'
            path_file = path_file.replace((self.in_container + '/'), '')
            print(path_file)
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_fct = bytes_data

            path_file = self.in_container + '/' + self.path + base  + '/mkt/' + self.actual_date + '/mkt.csv'
            path_file = path_file.replace((self.in_container + '/'), '')
            print(path_file)
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_mkt = bytes_data

            path_file = self.in_container + '/' + self.path + base  + '/per/' + self.actual_date + '/per.csv'
            path_file = path_file.replace((self.in_container + '/'), '')
            print(path_file)
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_per = bytes_data

            path_file = self.in_container + '/' + self.path + base  + '/prod/' + self.actual_date + '/prod.csv'
            path_file = path_file.replace((self.in_container + '/'), '')
            print(path_file)
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_prod = bytes_data
        except Exception as e:
            self.globallog.error(f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())
            
    def getDate(self, per_tag):
        date = per_tag.split(" ")
        months = {
            "ENERO": "1",
            "FEBRERO": "2",
            "MARZO": "3",
            "ABRIL": "4",
            "MAYO": "5",
            "JUNIO": "6",
            "JULIO": "7",
            "AGOSTO": "8",
            "SEPTIEMBRE": "9",
            "OCTUBRE": "10",
            "NOVIEMBRE": "11",
            "DICIEMBRE": "12",
        }
        return date[1] + '/' + months[date[0]] + '/1'

    def processData(self, base):
        try:
            self.file_dim.seek(0)
            self.file_fact_data.seek(0)
            self.file_fct.seek(0)
            self.file_mkt.seek(0)
            self.file_per.seek(0)
            self.file_prod.seek(0)
            print('inicia carga de df')
            dim = None
            fact_data = None
            fct = None
            mkt = None
            per = None
            prod = None

            print(f'size after none of dim {getsizeof(dim)} fact_data {getsizeof(fact_data)} fct {getsizeof(fct)} mkt {getsizeof(mkt)} per {getsizeof(per)} prod {getsizeof(prod)}')
            
            dim = pd.read_csv(self.file_dim, encoding='ISO-8859-3', sep='|', dtype=str)
            print('dim done')
            fact_data = pd.read_csv(self.file_fact_data, encoding='ISO-8859-3', sep='|', dtype=str)
            print('fact_data done')
            fct = pd.read_csv(self.file_fct, encoding='ISO-8859-3', sep='|', dtype=str)
            print('fct done')
            mkt = pd.read_csv(self.file_mkt, encoding='ISO-8859-3', sep='|', dtype=str)
            print('mkt done')
            per = pd.read_csv(self.file_per, encoding='ISO-8859-3', sep='|', dtype=str)
            print('per done')
            prod = pd.read_csv(self.file_prod, encoding='ISO-8859-3', sep='|', dtype=str)
            print('prod done')
            print('carga completa de df')
            
            print(f'size afte assign of dim {getsizeof(dim)} fact_data {getsizeof(fact_data)} fct {getsizeof(fct)} mkt {getsizeof(mkt)} per {getsizeof(per)} prod {getsizeof(prod)}')
            
            print(f'size before none of file_dim {getsizeof(self.file_dim)} file_fact_data {getsizeof(self.file_fact_data)} file_fct {getsizeof(self.file_fct)} file_mkt {getsizeof(self.file_mkt)} file_per {getsizeof(self.file_per)} file_prod {getsizeof(self.file_prod)}')
            
            self.file_dim = None
            self.file_fact_data = None
            self.file_fct = None
            self.file_mkt = None
            self.file_per = None
            self.file_prod = None
            print(f'size after none of file_dim {getsizeof(self.file_dim)} file_fact_data {getsizeof(self.file_fact_data)} file_fct {getsizeof(self.file_fct)} file_mkt {getsizeof(self.file_mkt)} file_per {getsizeof(self.file_per)} file_prod {getsizeof(self.file_prod)}')

            columns = fct[['TAG', 'SHORT']].copy().set_index('TAG').to_dict()
            print('obtener columnas por tag y short')
            fact_data.columns = fact_data.columns.to_series().map(lambda key: columns.get("SHORT").get(key) if key in columns.get("SHORT") else key)
            print('aplicar actualización de nombre de columnas')
            fact_data["MKT_TAG"] = fact_data["MKT_TAG"].map(mkt.set_index("TAG")["SHORT"])
            print('mkt_tag actualizar los valores de tag a short')
#             fact_data["PROD_TAG"] = fact_data["PROD_TAG"].map(prod.set_index("TAG")["SHORT"])
            fact_data["PER_TAG"] = fact_data["PER_TAG"].map(per.set_index("TAG")["SHORT"])
            print('per_tag actualizar los valores de tag a short')
            
#                     obtener columnas de dataframe prod según país y base
            columnas_prod = COLUMNAS[base]
#                     cambiar el nombre de las columnas a los nombres homologados
#             print('columns prod')
#             for x in prod.columns:
#                 print(x)
#             print('values prod')
#             for x in prod['SHORT']:
#                 print(x)
            print("prod columns name1:",prod.columns)
            prod.rename(columns=columnas_prod, inplace=True)
            print("prod columns name2:",prod.columns)
#             prod.set_index(keys='SHORT', inplace=True)
            
            print(base.split("/")[1], fact_data['PER_TAG'].unique())
            spark.conf.set("fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net",os.environ.get('DLBELIVDATA_KEY_CONNECTION'))
            for per_tag in fact_data['PER_TAG'].unique():
#                 spark.conf.set("fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net",os.environ.get('DLBELIVDATA_KEY_CONNECTION'))
                existe = f"abfss://zona-procesados@dlbelivdataprod.dfs.core.windows.net/" + self.path + base + '/' + self.getDate(per_tag) + '/'
                try:
#                     print(existe)
                    df_existe = spark.read.load(existe, format='parquet', header=True)
                    print(per_tag, 'ya existe')
#                     MEJORA: REMOVER LO QUE YA EXISTE DEL DF fact_data
                    print('count fact_data before delete', len(fact_data))
                    fact_data = fact_data[fact_data['PER_TAG'] != per_tag].copy()
                    print('count fact_data after delete', len(fact_data))
                    continue
                except Exception as e:
                    print(per_tag, 'no existe', 'error', e)
                    df_temporal = fact_data[fact_data['PER_TAG'] == per_tag].copy()
                    fact_data = fact_data[fact_data['PER_TAG'] != per_tag].copy()

                    columns = list(df_temporal.columns)
                    
                    start = time.time()
#                     modificar el rango de conversión de columnas
#                     este rango varía según país y base
                    df = pd.melt(df_temporal, id_vars=columns[0:3],value_vars=columns[3:],var_name='kpi',value_name='value')
                    end = time.time()
                    print("melt :", (end-start), "s")
                    df['geographical_base'] = base.split("/")[0]
                    df['base'] = base.split("/")[1]
                    df['period'] = pd.to_datetime(self.getDate(per_tag))
                    df['ingest_date'] = pd.to_datetime(self.actual_date)
                    df['year'] = pd.to_datetime(self.getDate(per_tag)).year
                    
# #                     obtener columnas de dataframe prod según país y base
#                     columnas_prod = COLUMNAS[base]
# #                     cambiar el nombre de las columnas a los nombres homologados
#                     prod.rename(columns=columnas_prod, inplace=True)
#                     utilizar columna PROD_TAG de dataframe fact_data con columna TAG de dataframe prod
#                     agregar las columnas de dataframe prod a dataframe fact_data según columnas relacionadas
#                     hacer ambas columnas indices y agregar las columnas
#                     print('prod')
#                     list_prod = list(prod['SHORT'].unique())
#                     for p in list_prod:
#                         count = list_prod.count(p)
#                         if count != 1:
#                             print(p, count)                    
#                     print('df')
#                     list_df = list(df['PROD_TAG'].unique())
#                     for d in list_df:
#                         count = list_df.count(d)
#                         if count != 1:
#                             print(d, count)
#                     prod.set_index(keys='SHORT', inplace=True)
                    
#                     print('duplicated prod')
#                     for x in prod[prod.index.duplicated()]:
#                         print(x)
#                     print('index prod')
#                     for x in prod.index:
#                         print(x)
                        
#                     print('columns df')
#                     for x in df.columns:
#                         print(x)
#                     print('values df')
#                     for x in df['PROD_TAG']:
#                         print(x)
                        
#                     df.set_index(keys='PROD_TAG', inplace=True)
                        
#                     print('duplicated df')
#                     for x in df[df.index.duplicated()]:
#                         print(x)
#                     print('index df')
#                     for x in df.index:
#                         print(x)
#                     list_prod = list(prod['SHORT'].unique())
#                     for p in list_prod:
#                         count = list_prod.count(p)
#                         print(p, count)                    

#                     print('df',df.index.duplicated())
                    for v in columnas_prod.values():
                        df[v] = df['PROD_TAG'].map(prod.set_index('TAG')[v])
                        print(df[df[v].notnull()][['PROD_TAG',v]].head())
#                     prod.reset_index(inplace=True)
#                     df.reset_index(inplace=True)

                    if base == "beliv_centro_america/aguas":
                        df['sub_brand'] = "MARCA"
                    if base == "beliv_ecuador/aguas":
                        df["segment"] = "GAS"
                    if base == "beliv_ecuador/energizantes":
                        df["segment"] = "ENERGÍA"
                    
                    df["PROD_TAG"] = df["PROD_TAG"].map(prod.set_index("TAG")["SHORT"])
                    df.rename(columns={'MKT_TAG':'mkt_tag','PROD_TAG':'prod_tag','PER_TAG':'per_tag'}, inplace=True)

                    self.df = pd.concat([
                        self.df,
                        df,
                    ], ignore_index=True)

                    # Process to save data in zona-procesados
                    df_parquet = self.df.to_parquet(index=False)
#                     df_parquet = df.to_parquet(index=False)
                      
                    print('cargar...')
                    start = time.time()
                    blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
                    blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + base + '/' + self.getDate(per_tag) + '/NIELSEN.parquet'))
                    blob_client.upload_blob(df_parquet, overwrite=True)
                    self.df = pd.DataFrame(columns=['hier_level_num', 'segment', 'producer', 'brand', 'sub_brand', 'size', 'container', 'flavor', 'geographical_base','base','period','mkt_tag','prod_tag', 'per_tag', 'kpi', 'value','ingest_date','year'])
                    end = time.time()
                    print(per_tag, 'no existía', 'cargó:', (end-start), "s")
                
            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Nielsen', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_NIELSEN_BELIV')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
#     actual_date = "2022/10/12"
#     actual_date = "2022/11/7"
#     actual_date = "2022/11/21"
#     actual_date = "2023/3/23"
    
    log = GlobalLog('Nielsen', actual_date, 'Nielsen', dl_connection, log_container, log_file)
    
    log.info('Inicio de Procesamiento', ignore=False)
    clean_process = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)
    start_1 = time.time()
    for base in COLUMNAS.keys():
        start_2 = time.time()
        clean_process.extractFile(base)
        clean_process.processData(base)
        end_2 = time.time()
        print('base:', (end_2-start_2), "s")
    end_1 = time.time()
    print('total time:', (end_1-start_1), "s")

    log.info('Fin de Procesamiento', ignore=False)

# COMMAND ----------

transformData()
