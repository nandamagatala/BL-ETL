# Databricks notebook source
import os
token = os.environ.get('TOKEN')
repo = os.environ.get('REPO')
branch = os.environ.get('BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet

%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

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

from azure.storage.blob import BlobClient, BlobServiceClient

from librarytools import GlobalLog

# COMMAND ----------

min_date = ""

# COMMAND ----------

sql = f'select base, segment from beliv_prd.syndicated_data.nielsen group by base, segment;'
df_spark = spark.sql(sql)
df_base_segment = df_spark.toPandas()

# COMMAND ----------

class CleanProcess():
    def __init__(self, path, connection_string, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog
        self.df = pd.DataFrame(columns=['hier_num','hier_level_num', 'segment', 'producer', 'brand', 'sub_brand', 'size', 'container', 'flavor', 'geographical_base','base','source_name','period','mkt_tag','prod_tag', 'per_tag', 'kpi', 'value', 'mkt_code','per_code','prod_code','ingest_date','year', 'report_date'])

    def extractFile(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

    def getYear(self, row_raw):
        return row_raw['period'].year

    def getDate(self, row_raw):
        per_tag = row_raw['per_tag']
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
        return pd.to_datetime(date[1] + '/' + months[date[0]] + '/1')

    def getValues(self, row_raw):
        size = None
        container = None
        sub_brand = None
        brand = None
        producer = None
        segment = None
        flavor = None

        row = row_raw['LDESC']

        size_raw, where_clause = row.split('WHERE')
        size = size_raw.split('=')[1].strip()

        and_clauses = where_clause.split('AND')
        for and_clause in and_clauses:
            k, v = and_clause.split('=')
            
            key = k.replace("(","").strip()
            value = v.replace(")","").strip()
            
            if key == 'ENVASE-1':
                container = value
            elif key == 'SUBMARCA':
                sub_brand = value
            elif key == 'MARCA':
                brand = value
            elif key == 'FABRICANTE':
                producer = value
            elif key == 'SEGMENTO-6':
                segment = value
            elif key == 'LIGHT/REGULAR':
                flavor = value
        if size is None or container is None or sub_brand is None or brand is None or producer is None or segment is None or flavor is None:
            print(row)
                
        return size, container, sub_brand, brand, producer, segment, flavor

    def processData(self):
        global min_date, df_base_segment
        try:
            self.file.seek(0)
            df = pd.read_csv(self.file,sep=',',dtype=str)
            df = df.iloc[:,[0,1,2,3,9,10,11,12,13,14,15,16,17,18,19,20,21]]
            columns = {
                "SDESC":"mkt_tag",
                "SDESC.1":"size",
                "SDESC.2":"kpi"
            }
            df = df.rename(columns=columns)
            
            df = df[df['LDESC'].str.startswith('TAMANO-29')]

            # df['kpi'] = df['kpi'].apply(lambda x: 'VTAS. EN VALOR (in 000 DOLAR)' if 'VTAS. EN VALOR (in 000)' == x else x)
            # df['kpi'] = df['kpi'].apply(lambda x: x.replace(' (in 1)', '') if ' (in 1)' in x else x)

            df['size'],df['container'],df['sub_brand'],df['brand'],df['producer'],df['segment'],df['flavor'] = df.apply(self.getValues, axis=1, result_type='expand').transpose().values

            columns_temp = list(df.columns)
            df = pd.melt(df, id_vars=columns_temp[0:4]+columns_temp[-6:],value_vars=columns_temp[4:-6],var_name='per_tag',value_name='value')
            
            df['period'] = df.apply(self.getDate, axis=1, result_type='expand').transpose().values
            df['geographical_base'] = "one shot hn & ni"
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = df.apply(self.getYear, axis=1, result_type='expand').transpose().values
            df['hier_num'] = 1
            df['hier_level_num'] = 9
            df['report_date'] = pd.to_datetime(self.actual_date)
            df['base'] = df['segment'].map(df_base_segment.set_index("segment")["base"])
            df['source_name'] = 'beliv'

            min_date = str(df['period'].min()).split(" ")[0].replace("-","/")

            del df['LDESC']

            self.df = pd.concat([
                self.df,
                df,
            ], ignore_index=True)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)

            # Process to save data in zona-procesados
            df_parquet = self.df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + self.actual_date + '/NIELSEN_HN_NI.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Nielsen one shot hn & ni', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_NIELSEN_HN_NI_BELIV')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = f'{str(date.today().year)}/{str(date.today().month):0>2}/{str(date.today().day):0>2}'
    path_file = in_container + '/' + path + actual_date + '/data.csv'
    print('path', path_file)
    log = GlobalLog('Nielsen one shot hn & ni', 'Nielsen one shot hn & ni', dl_connection, log_container, log_file, 'zona-procesados', 'Nielsen one shot hn & ni')
    
    clean_process = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Nielsen one shot hn & ni', ignore=False)
    clean_process.extractFile(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Nielsen one shot hn & ni', ignore=False)

# COMMAND ----------

transformData()
dbutils.notebook.exit(json.dumps({"period":min_date}))
