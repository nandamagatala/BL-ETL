# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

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
import fsspec

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog
DATE = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)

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
    log = GlobalLog('Survey Monkey', 'Survey Monkey', dl_connection, log_container, log_file, out_container, in_container)
    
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
    blob_service_client = BlobServiceClient.from_connection_string(clean_process.dl_connection)
    blob_client = blob_service_client.get_blob_client(container=clean_process.out_container, blob=(clean_process.path + clean_process.actual_date + '/SURVEY_MONKEY.parquet'))

    df_parquet = clean_process.df

    df_parquet.to_parquet("memory://temp.parquet",index=False)
    with fsspec.open("memory://temp.parquet", 'rb') as file:
        df = file.read()
        blob_client.upload_blob(df, overwrite=True)

    log.info('Fin de Procesamiento', ignore=False)

# COMMAND ----------

transformData()
