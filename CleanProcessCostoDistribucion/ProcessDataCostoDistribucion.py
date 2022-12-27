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
        self.df = pd.DataFrame(columns=['country','period','kpi','value','ingest_date','year'])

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
#             obtener el nombre de las columnas a utilizar según el mes al que corresponde el reporte
#             past_date = pd.to_datetime(self.actual_date) - DateOffset(months=1)
#             actual_date = pd.to_datetime(self.actual_date)
#             actual_month = str(actual_date.month)
            df = pd.read_excel(self.file, sheet_name='Resumen', header=3, usecols="E:CJ", nrows=7)
            print('Columnas:',df.columns)

#             remover columnas de totales
            print('==================')
            print('columnas inicio:',len(df.columns))
            del df['Volumen']
            del df['Acumulado']
            del df['Acumulado.1']
            del df['Acumulado.2']
            del df['Bottler vs Real']
            del df['YTD']
            del df['Bottler.1']
            del df['YTD.1']
            del df['Bottler.2']
            del df['Mensual']
            print('columnas fin:',len(df.columns))
            
            
            KPIS = {
                'VOLUMEN':["Pais","Enero","Febrero","Marzo","Abril","Mayo","Junio","Julio","Agosto","Septiembre","Octubre","Noviembre","Diciembre"],
                'AOP':["Pais","Enero.1","Febrero.1","Marzo.1","Abril.1","Mayo.1","Junio.1","Julio.1","Agosto.1","Septiembre.1","Octubre.1","Noviembre.1","Diciembre.1"],
                'REAL':["Pais","Bottler","Enero.2","Febrero.2","Marzo.2","Abril.2","Mayo.2","Junio.2","Julio.2","Agosto.2","Septiembre.2","Octubre.2","Noviembre.2","Diciembre.2"],
                'GAP':["Pais","Enero.3","Febrero.3","Marzo.3","Abril.3","Mayo.3","Junio.3","Julio.3","Agosto.3","Septiembre.3","Octubre.3","Noviembre.3","Diciembre.3"],
                'IMPACTO TOTAL':["Pais","Enero.4","Febrero.4","Marzo.4","Abril.4","Mayo.4","Junio.4","Julio.4","Agosto.4","Septiembre.4","Octubre.4","Noviembre.4","Diciembre.4"],
                'MODELO NEGOCIO & MIX':["Pais","Enero.5","Febrero.5","Marzo.5","Abril.5","Mayo.5","Junio.5","Julio.5","Agosto.5","Septiembre.5","Octubre.5","Noviembre.5","Diciembre.5"],
            }
            
            PAISES = {
                "SV":"El Salvador",
                "HN":"Honduras",
                "GT":"Guatemala",
                "EC":"Ecuador",
                "JM":"Jamaica",
                "NI":"Nicaragua",
                "PR":"Puerto Rico"
            }
            
            for kpi in KPIS.keys():
                old_columns = KPIS[kpi]
                new_columns = {column_name:column_name.split(".")[0] for column_name in old_columns}
                
                df_temporal = df[old_columns]
                df_temporal.rename(columns=new_columns,inplace=True)
                df_temporal.rename(columns={"Pais":"country"},inplace=True)
                
                df_temporal['country'] = [PAISES[country] for country in list(df_temporal['country'])]
                
#                 hacer pivote de las columnas a filas con nombres kpi y value
                columns = list(df_temporal.columns)
                df_new = pd.melt(df_temporal, id_vars=columns[0:1],value_vars=columns[1:],var_name='period',value_name='value')
                df_new['kpi'] = kpi
                df_new['ingest_date'] = pd.to_datetime(self.actual_date)
                df_new['year'] = pd.to_datetime(self.actual_date).year

# #                 separar los valores de la columna kpi con periodo
#             df['period'] = [pd.to_datetime(str(past_date.year) + "/" + x.split(" ")[-1] + "/1") for x in df['kpi']]
#             df['kpi'] = [' '.join(x.split(" ")[:-1]) for x in df['kpi']]
# #                   agregar año ingesta y año
#             df['ingest_date'] = pd.to_datetime(self.actual_date)
#             df['year'] = pd.to_datetime(self.actual_date).year

                self.df = pd.concat([self.df,df_new],ignore_index=True)
            

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_dev)

#                 # Process to save data in zona-procesados
            df_parquet = self.df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + self.actual_date + '/COSTO_DISTRIBUCION.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
                      
        except Exception as e:
            print(sys.exc_info())
            self.globallog.error(
                f'Error al procesar Costos de distribución', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_COSTO_DISTRIBUCION_BELIV')
    dl_connection_prod = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION_PROD')
    dl_connection_dev = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION_PROD')
    in_container = os.environ.get('IN_CONTAINER')
    out_container = os.environ.get('OUT_CONTAINER')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + (str(date.today().month) if len(str(date.today().month)) == 2 else '0' + str(date.today().month)) + "/" + (str(date.today().day) if len(str(date.today().day)) == 2 else '0' + str(date.today().day))
#     actual_date = "2022/10/18"
    path_file = in_container + '/' + path + actual_date + '/dlk-costos_distribucion.xlsx'
    log = GlobalLog('dlk_costos_distribucion.xlsx', actual_date, 'Costos de distribución', dl_connection_prod, log_container, log_file)

    clean_process = CleanProcess(path, dl_connection_prod, dl_connection_dev, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Excel', ignore=False)
    clean_process.extractFileSharepoint(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Excel', ignore=False)

# COMMAND ----------

transformData()
