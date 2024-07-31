# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install fsspec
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

pd.set_option('display.max_columns', None)


# COMMAND ----------

min_date = ""

# COMMAND ----------

sql = f'select mkt_tag, mkt_code from beliv_prd.syndicated_data.nielsen_v2 group by mkt_tag, mkt_code;'
df_spark = spark.sql(sql)
df_mkt_tag_code = df_spark.toPandas()

# COMMAND ----------

sql = f'select per_tag, per_code from beliv_prd.syndicated_data.nielsen_v2 group by per_tag, per_code;'
df_spark = spark.sql(sql)
df_per_tag_code = df_spark.toPandas()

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
        self.df = pd.DataFrame(columns=['hier_num','hier_level_num', 'segment', 'producer', 'brand', 'sub_brand', 'size', 'container', 'flavor', 'geographical_base','base','source_name','period','mkt_tag','prod_tag', 'per_tag', 'kpi', 'value', 'mkt_code','per_code','prod_code','ingest_date','year','report_date'])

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

    def formatDate(self, row_raw):
        per_tag = row_raw['per_tag']
        date = per_tag.split('.')[0].split('-')
        months = {
            "ene":"ENERO",
            "feb":"FEBRERO",
            "mar":"MARZO",
            "abr":"ABRIL",
            "may":"MAYO",
            "jun":"JUNIO",
            "jul":"JULIO",
            "ago":"AGOSTO",
            "sep":"SEPTIEMBRE",
            "oct":"OCTUBRE",
            "nov":"NOVIEMBRE",
            "dic":"DICIEMBRE",
        }
        return f'{months[date[0]]} 20{date[1]}'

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

    def processData(self):
        global min_date
        try:
            self.file.seek(0)
            df = pd.read_csv(self.file,sep=',',dtype=str)
            df = df.iloc[:,[0,1,2,3,4,5,6,7,8,10,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31]]
            columns = {
                "MERCADOS":"mkt_tag",
                "VARIABLES":"kpi",
                "_CATEGORY VIEW":"base",
                "SEGMENTO-6":"segment",
                "FABRICANTE":"producer",
                "MARCA":"brand",
                "SUBMARCA":"sub_brand",
                "LIGHT/REGULAR":"flavor",
                "ENVASE-1":"container",
                "TAMANO-29":"size",
            }
            df = df.rename(columns=columns)

            df = df.drop(['YTD 24', 'RY 22','RY 23', 'RY 24'], axis=1)

            # df['kpi'] = df['kpi'].apply(lambda x: 'VTAS. EN VALOR (in 000 DOLAR)' if 'VTAS. EN VALOR (in 000)' == x else x)
            # df['kpi'] = df['kpi'].apply(lambda x: x.replace(' (in 1)', '') if ' (in 1)' in x else x)
            columns_temp = list(df.columns)

            df = pd.melt(df, id_vars=columns_temp[:10],value_vars=columns_temp[10:],var_name='per_tag',value_name='value')
            df['per_tag'] = df.apply(self.formatDate, axis=1, result_type='expand').transpose().values
            print(df["per_tag"].value_counts())
            df['period'] = df.apply(self.getDate, axis=1, result_type='expand').transpose().values
            df['geographical_base'] = "one shot hn jnsd"
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = df.apply(self.getYear, axis=1, result_type='expand').transpose().values
            df['hier_num'] = 1
            df = df.dropna(subset=['segment', 'producer', 'brand', 'sub_brand','size','container','flavor'])
            df['hier_level_num'] = 9
            df['report_date'] = pd.to_datetime(self.actual_date)
            #df['report_date'] = pd.to_datetime(dbutils.widgets.get("report_date"))
            df['base'] = "jugos_nectares"
            df['source_name'] = 'beliv'
            df['mkt_code'] = df['mkt_tag'].map(df_mkt_tag_code.set_index("mkt_tag")["mkt_code"])
            df['per_code'] = df['per_tag'].map(df_per_tag_code.set_index("per_tag")["per_code"])

            min_date = str(df['period'].min()).split(" ")[0].replace("-","/")

            self.df = pd.concat([
                self.df,
                df,
            ], ignore_index=True)

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)

            # Process to save data in zona-procesados
            df_parquet = self.df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + self.actual_date + '/NIELSEN_HN_JNSD.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            return self.df

        except Exception as e:
            self.globallog.error(
                f'Error al procesar Nielsen one shot hn jnsd', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = "nielsen/one_shot_hn_jnsd/"#os.environ.get('BLOB_BASE_NIELSEN_HN_JNSD_BELIV')
    dl_connection = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-CONNECTION')
    in_container = "zona-crudos" #os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = f'{str(date.today().year)}/{str(date.today().month):0>2}/{str(date.today().day):0>2}'
    actual_date = "2024/05/22"
    path_file = in_container + '/' + path + actual_date + '/data.csv'
    path_file = in_container + '/' + path + actual_date + '/BackDataHN2024.csv'
    print('path', path_file)
    log = GlobalLog('Nielsen one shot hn jnsd', 'Nielsen one shot hn jnsd', dl_connection, log_container, log_file, 'zona-procesados', 'Nielsen one shot hn jnsd')
    
    clean_process = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Nielsen one shot hn jnsd', ignore=False)
    clean_process.extractFile(path_file)
    log.info('Fin de Procesamiento Nielsen one shot hn jnsd', ignore=False)
    return clean_process.processData()

# COMMAND ----------

df_parquet=transformData()
#dbutils.notebook.exit(json.dumps({"period":min_date}))

# COMMAND ----------

df_parquet["period"].value_counts()
