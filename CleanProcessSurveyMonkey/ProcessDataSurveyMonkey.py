# Databricks notebook source
# MAGIC %pip install pandas
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pyarrow
# MAGIC %pip install fastparquet

# COMMAND ----------

from datetime import date
from pandas.tseries.offsets import DateOffset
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
DATE = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)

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
    def __init__(self, path, connection_string, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file_detail = ""
        self.file_responses = ""
        self.globallog = globallog
        self.df = pd.DataFrame(columns=['survey','question', 'subquestion','weight', 'answer','count', 'period', 'ingest_date', 'year'])

    def extractFile(self, path_file_details, path_file_responses):
        try:
            path_file = path_file_details.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_detail = bytes_data
            
            path_file = path_file_responses.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_responses = bytes_data
        except Exception as e:
            self.globallog.error(f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

    def processData(self, detail_title):
        try:                       
            detail = json.loads(self.file_detail.getvalue().decode())
            responses = json.loads(self.file_responses.getvalue().decode())
            for p in detail['pages']:
                for q in p['questions']:
                    if 'heading' not in q['headings'][0]:
                        continue
                    heading = re.sub(r"<.*?>", "", q['headings'][0]['heading'])
                    if 'answers' not in q:
                        continue
                    if 'choices' in q['answers']:
                        for c in q['answers']['choices']:
                            contador = 0
                            for r in responses['data']:
                                for r_p in r['pages']:
                                    for q_r_p in r_p['questions']:
                                        if q_r_p['id'] != q['id']:
                                            continue
                                        for a_q_r_p in q_r_p['answers']:
                                            if 'choice_id' in a_q_r_p:
                                                contador += 1 if a_q_r_p['choice_id'] == c['id'] else 0
                            self.df = pd.concat([
                                self.df,
                                pd.DataFrame({
                                    'survey': [detail_title],
                                    'question': [heading],
                                    'subquestion': [''],
                                    'weight': [c['weight'] if 'weight' in c.keys() else 0],
                                    'answer': [re.sub(r"<.*?>", "", c['text'])],
                                    'count': [contador],
                                    'period': [pd.to_datetime(self.actual_date) - DateOffset(months=1)],
                                    'ingest_date': [pd.to_datetime(DATE)],
                                    'year': [pd.to_datetime(self.actual_date).year]
                                })
                            ], ignore_index=True)
                    if 'other' in q['answers']:
                        other = q['answers']['other']
                        for r in responses['data']:
                            for r_p in r['pages']:
                                for q_r_p in r_p['questions']:
                                    if q_r_p['id'] != q['id']:
                                        continue
                                    for a_q_r_p in q_r_p['answers']:
                                        if 'other_id' not in a_q_r_p:
                                            continue
                                        if a_q_r_p['other_id'] == other['id']:
                                            self.df = pd.concat([
                                                self.df,
                                                pd.DataFrame({
                                                    'survey': [detail_title],
                                                    'question': [heading],
                                                    'subquestion': [''],
                                                    'weight': [0],
                                                    'answer': [re.sub(r"<.*?>", "", a_q_r_p['text'])],
                                                    'count': [1],
                                                    'period': [pd.to_datetime(self.actual_date) - DateOffset(months=1)],
                                                    'ingest_date': [pd.to_datetime(DATE)],
                                                    'year': [pd.to_datetime(self.actual_date).year]
                                                })
                                            ], ignore_index=True)
                    if 'rows' in q['answers']:
                        for c in q['answers']['rows']:
                            for r in responses['data']:
                                for r_p in r['pages']:
                                    for q_r_p in r_p['questions']:
                                        if q_r_p['id'] != q['id']:
                                            continue
                                        for a_q_r_p in q_r_p['answers']:
                                            if 'row_id' in a_q_r_p and 'choice_id' not in a_q_r_p:
                                                if a_q_r_p['row_id'] == c['id']:
                                                    self.df = pd.concat([
                                                        self.df,
                                                        pd.DataFrame({
                                                            'survey': [detail_title],
                                                            'question': [heading],
                                                            'subquestion': [re.sub(r"<.*?>", "", c['text'])],
                                                            'weight': [c['weight'] if 'weight' in c.keys() else 0],
                                                            'answer': [re.sub(r"<.*?>", "", a_q_r_p['text'])],
                                                            'count': [0],
                                                            'period': [pd.to_datetime(self.actual_date) - DateOffset(months=1)],
                                                            'ingest_date': [pd.to_datetime(DATE)],
                                                            'year': [pd.to_datetime(self.actual_date).year]
                                                        })
                                                    ], ignore_index=True)  
            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Survey Monkey', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_SURVEY_MONKEY_BELIV')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    log = GlobalLog('Survey Monkey', actual_date, 'Survey Monkey', dl_connection, log_container, log_file)
    
    log.info('Inicio de Procesamiento', ignore=False)
    clean_process = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)
    
    path_file = clean_process.in_container + '/' + clean_process.path + actual_date + '/surveys.json'
    path_file = path_file.replace((clean_process.in_container + '/'), '')
    blob_client = BlobClient.from_connection_string(conn_str=clean_process.dl_connection, container_name=clean_process.in_container,  blob_name=path_file)
    blob_data = blob_client.download_blob()
    bytes_data = io.BytesIO()
    blob_data.download_to_stream(bytes_data)
    bytes_data
    surveys = json.loads(bytes_data.getvalue().decode())
    
    for d in surveys['data']:
        detail_filename = clean_process.in_container + '/' + clean_process.path + actual_date + '/detail_' + d['id'] + '.json'
        detail_title = d['title']
        responses_filename = clean_process.in_container + '/' + clean_process.path + actual_date + '/responses_' + d['id'] + '.json'
        
        clean_process.extractFile(detail_filename, responses_filename)
        clean_process.processData(detail_title)

    # Process to save data in zona-procesados
    df_parquet = clean_process.df.to_parquet(index=False)

    blob_service_client = BlobServiceClient.from_connection_string(clean_process.dl_connection)
    blob_client = blob_service_client.get_blob_client(container=clean_process.out_container, blob=(clean_process.path + clean_process.actual_date + '/SURVEY_MONKEY.parquet'))
    blob_client.upload_blob(df_parquet, overwrite=True)

    log.info('Fin de Procesamiento', ignore=False)

# COMMAND ----------

transformData()
