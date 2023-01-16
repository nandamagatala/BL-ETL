# Databricks notebook source
# MAGIC %pip install pandas
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pyarrow
# MAGIC %pip install fastparquet

# COMMAND ----------

import pandas as pd
from pandas.tseries.offsets import DateOffset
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

PAISES = [
    "GT",
    "SV",
    "EC",
    "NI",
    "PE",
    "JM",
    "PR"
]
COLUMNAS_FIJAS = ["unit","country","center","sku_code","sku_description","cost_type","component_code","component_description","base_unit_of_measure_or_accounting_period"]
COLUMNAS = {
    str(i): COLUMNAS_FIJAS
        + [f"Cantidad Real Producida {x}" for x in range(1,i if i != 1 else 13)] + ["Resultado total 1"]
        + [f"Cantidad Real {x}" for x in range(1,i if i != 1 else 13)] + ["Resultado total 2"]
        + [f"Costo Real {x}" for x in range(1,i if i != 1 else 13)] + ["Resultado total 3"]
        + [f"Valor Real en Moneda del Pais {x}" for x in range(1,i if i != 1 else 13)] + ["Resultado total 4"]
        + [f"Costo por Caja Real {x}" for x in range(1,i if i != 1 else 13)] + ["Resultado total 5"]
    for i in range(1,13)
}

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
        self.df = pd.DataFrame(columns=['unit','country','center','sku_code','sku_description','cost_type','component_code','component_description','base_unit_of_measure_or_accounting_period','period','kpi','value','ingest_date','year'])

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
            for pais in PAISES:
#                 obtener el nombre de las columnas a utilizar según el mes al que corresponde el reporte
                past_date = pd.to_datetime(self.actual_date) - DateOffset(months=1)
                actual_date = pd.to_datetime(self.actual_date)
                actual_month = str(actual_date.month)
                print(COLUMNAS[actual_month])
                df = pd.read_excel(self.file, sheet_name=pais, header=3, names=COLUMNAS[actual_month])
                
                
#                 remover columnas de totales
                print(pais,'==================')
                print('columnas inicio:',len(df.columns))
                del df['Resultado total 1']
                print(len(df.columns))
                del df['Resultado total 2']
                print(len(df.columns))
                del df['Resultado total 3']
                print(len(df.columns))
                del df['Resultado total 4']
                print(len(df.columns))
                del df['Resultado total 5']
                print('columnas fin:',len(df.columns))
    
#                 remover filas de totales
                print(len(df),len(df[df['component_code'] == 'Resultado']))
                index = df[df['component_code'] == 'Resultado'].index
                df.drop(index, inplace=True)
                print(len(df),len(df[df['component_code'] == 'Resultado']))
                print('-----------------------')
                
                print(len(df),len(df[df['cost_type'] == 'Resultado']))
                index = df[df['cost_type'] == 'Resultado'].index
                df.drop(index, inplace=True)
                print(len(df),len(df[df['cost_type'] == 'Resultado']))
                print('-----------------------')
                
                print(len(df),len(df[df['sku_code'] == 'Resultado']))
                index = df[df['sku_code'] == 'Resultado'].index
                df.drop(index, inplace=True)
                print(len(df),len(df[df['sku_code'] == 'Resultado']))
                print('-----------------------')
#                 hacer pivote de las columnas a filas con nombres kpi y value
                columns = list(df.columns)
                df = pd.melt(df, id_vars=columns[0:9],value_vars=columns[9:],var_name='kpi',value_name='value')
                print(pais, columns, df.columns)
        
#                 separar los valores de la columna kpi con periodo
                df['period'] = [pd.to_datetime(str(past_date.year) + "/" + x.split(" ")[-1] + "/1") for x in df['kpi']]
                df['kpi'] = [' '.join(x.split(" ")[:-1]) for x in df['kpi']]
#                   agregar año ingesta y año
                df['ingest_date'] = pd.to_datetime(self.actual_date)
                df['year'] = pd.to_datetime(self.actual_date).year
                df['component_code'] = df['component_code'].astype(str)
                
                self.df = pd.concat([self.df,df],ignore_index=True)

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_dev)

#                 # Process to save data in zona-procesados
            df_parquet = self.df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + self.actual_date + '/COSTO_PROUDCCION.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
                      
        except Exception as e:
            print(sys.exc_info())
            self.globallog.error(
                f'Error al procesar Costos de producción', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_COSTO_PRODUCCION_BELIV')
    dl_connection_prod = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION_PROD')
    dl_connection_dev = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION_PROD')
    in_container = os.environ.get('IN_CONTAINER')
    out_container = os.environ.get('OUT_CONTAINER')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + (str(date.today().month) if len(str(date.today().month)) == 2 else '0' + str(date.today().month)) + "/" + (str(date.today().day) if len(str(date.today().day)) == 2 else '0' + str(date.today().day))
#     actual_date = "2022/10/07"
#     actual_date = "2022/11/22"
    path_file = in_container + '/' + path + actual_date + '/dlk_costos_produccion.xlsx'
    log = GlobalLog('dlk_costos_produccion.xlsx', actual_date, 'Costos de producción', dl_connection_prod, log_container, log_file)

    clean_process = CleanProcess(path, dl_connection_prod, dl_connection_dev, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Excel', ignore=False)
    clean_process.extractFileSharepoint(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Excel', ignore=False)

# COMMAND ----------

transformData()
