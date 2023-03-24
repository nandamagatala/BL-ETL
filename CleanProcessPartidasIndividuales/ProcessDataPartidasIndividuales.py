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
import re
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
                "MATERIAL":"sku_original",
                "DEBITOR":"debitor",
                "CURRENCY":"currency",
                "VTYPE":"vtype",
                "VERSION":"version",
                "COORDER":"coorder",
                "BASE_UOM":"base_uom",
                "SALES_OFF":"sales_off",
                "COMPANY":"company",
                "PLANT":"plant",
                "COSTCENTER":"costcenter",
                "ACCOUNT":"account_original",
                "CHRT_ACCTS":"chrt_accts",
                "COMP_CODE":"comp_code",
                "FISCPER":"fiscper",
                "FISCVARNT":"fiscvarnt",
                "PROFIT_CTR":"profit_ctr",
                "CO_AREA":"co_area",
                "CURTYPE":"curtype",
                "CUST_SALES":"cust_sales",
                "DIVISION":"division",
                "DISTR_CHAN":"distr_chan",
                "SALESORG":"salesorg",
                "REF_DOC_NR":"ref_doc_nr",
                "CALDAY":"calday",
                "RECORDMODE":"recordmode",
                "_BIC_YCOMBO":"_bic_ycombo",
                "_BIC_YSIOCOPRO":"_bic_ysiocopro",
                "SALES_DIST":"sales_dist",
                "FISCPER3":"fiscper3",
                "FISCYEAR":"fiscyear",
                "COUNTRY":"country",
                "DEBIT":"debit",
                "CREDIT":"credit",
                "_BIC_YSD_F8ONZ":"_bic_ysd_f8onz",
                "_BIC_YSD_FCCON":"_bic_ysd_fccon",
                "_BIC_YSD_CJES":"_bic_ysd_cjes",
                "QUANT_B":"quant_b",
                "_BIC_Y_SALDOPG":"_bic_y_saldopg"

            }
            
            df = df.rename(columns=columns)
            
            df['sku_original'] = df['sku_original'].astype(str)
            df['sku_custom'] = [x[re.search("[^0]", x).start():] if len(x) > 0 else x for x in df["sku_original"]]
            df['debitor'] = df['debitor'].astype(str)
            df['currency'] = df['currency'].astype(str)
            df['vtype'] = df['vtype'].astype(str)
            df['version'] = df['version'].astype(str)
            df['coorder'] = df['coorder'].astype(str)
            df['base_uom'] = df['base_uom'].astype(str)
            df['sales_off'] = df['sales_off'].astype(str)
            df['company'] = df['company'].astype(str)
            df['plant'] = df['plant'].astype(str)
            df['costcenter'] = df['costcenter'].astype(str)
            df['account_original'] = df['account_original'].astype(str)
            df['account_custom'] = [x[re.search("[^0]", x).start():] if len(x) > 0 else x for x in df["account_original"]]
            df['chrt_accts'] = df['chrt_accts'].astype(str)
            df['comp_code'] = df['comp_code'].astype(str)
            df['fiscper'] = df['fiscper'].astype(str)
            df['fiscvarnt'] = df['fiscvarnt'].astype(str)
            df['profit_ctr'] = df['profit_ctr'].astype(str)
            df['co_area'] = df['co_area'].astype(str)
            df['curtype'] = df['curtype'].astype(str)
            df['cust_sales'] = df['cust_sales'].astype(str)
            df['division'] = df['division'].astype(str)
            df['distr_chan'] = df['distr_chan'].astype(str)
            df['salesorg'] = df['salesorg'].astype(str)
            df['ref_doc_nr'] = df['ref_doc_nr'].astype(str)
            df['calday'] = [pd.to_datetime(x[:4] + "/" + x[4:6] + "/" + x[6:]) for x in df['calday']]
            df['recordmode'] = df['recordmode'].astype(str)
            df['_bic_ycombo'] = df['_bic_ycombo'].astype(str)
            df['_bic_ysiocopro'] = df['_bic_ysiocopro'].astype(str)
            df['sales_dist'] = df['sales_dist'].astype(str)
            df['fiscper3'] = df['fiscper3'].astype(str)
            df['fiscyear'] = [pd.to_datetime(x) for x in df['fiscyear']]
            df['country'] = df['country'].astype(str)
            df['debit'] = df['debit'].astype(float)
            df['credit'] = df['credit'].astype(float)
            df['_bic_ysd_f8onz'] = df['_bic_ysd_f8onz'].astype(float)
            df['_bic_ysd_fccon'] = df['_bic_ysd_fccon'].astype(float)
            df['_bic_ysd_cjes'] = df['_bic_ysd_cjes'].astype(float)
            df['quant_b'] = df['quant_b'].astype(float)
            df['_bic_y_saldopg'] = df['_bic_y_saldopg'].astype(float)
            
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = [pd.to_datetime(str(x)[:4]).year for x in df['calday']]

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            # Process to save data in zona-procesados
            df_parquet = df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/PARTIDAS_INDIVIDUALES.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Partidas individuales SAP', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path_apex = os.environ.get('BLOB_BASE_PARTIDAS_INDIVIDUALES_APEX')
    path_data = os.environ.get('BLOB_BASE_PARTIDAS_INDIVIDUALES_BELIV')
    dl_connection_apex = os.environ.get('DLBELIVAPEX_CONNECTION')
    dl_connection_data = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
#     actual_date = "2022/10/11"
#     actual_date = "2022/10/31"
    blob_service_client=BlobServiceClient.from_connection_string(dl_connection_apex)
    container_client = blob_service_client.get_container_client(in_container)
    source_blob_list = container_client.list_blobs(name_starts_with=f"{path_apex}{date.today().year}/{date.today().month:0>2}")
    print('path', f"{path_apex}{date.today().year}/{date.today().month:0>2}")
    print('actual_date', actual_date)
    print('dl_connection_apex', dl_connection_apex)
    print('in_container', in_container)
    for blob in source_blob_list:
        fecha_max = 0
        hora_max = 0
        print(blob.name)
        if 'Partidas_Individuales' in blob.name:
            fecha = int(blob.name.split("_")[2])
            hora = int(blob.name.split("_")[3])
            if fecha > fecha_max:
                fecha_max = fecha
                hora_max = hora
            if fecha == fecha_max and hora > hora_max:
                hora_max = hora
            
    path_file_apex = f"{in_container}/{path_apex}{date.today().year}/{date.today().month:0>2}/Partidas_Individuales_{fecha_max}_{hora_max}"
#     path_file_apex = in_container + '/' + path_apex + f'2021/01/Partidas_Individuales_20221010_214201'
#     path_file_apex = in_container + '/' + path_apex + f'2022/10/Partidas_Individuales_20221031_173014'
    print(path_file_apex)
    log = GlobalLog('Partidas_Individuales.parquet', actual_date, 'Partidas Individuales SAP', dl_connection_data, log_container, log_file)

    clean_process = CleanProcess(path_apex, path_data, dl_connection_apex, dl_connection_data, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento partidas individuales sap', ignore=False)
    clean_process.extractFile(path_file_apex)
    clean_process.processData()
    log.info('Fin de Procesamiento partidas individuales sap', ignore=False)

# COMMAND ----------

transformData()
