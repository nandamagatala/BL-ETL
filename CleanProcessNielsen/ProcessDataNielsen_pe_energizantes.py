# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install fsspec
%pip install pandas
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from datetime import date
import numpy as np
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

# MAGIC %md
# MAGIC #### MKT Tag

# COMMAND ----------

sql = f'select mkt_tag, mkt_code from beliv_prd.syndicated_data.nielsen_v2 group by mkt_tag, mkt_code;'
df_spark = spark.sql(sql)
df_mkt_tag_code = df_spark.toPandas()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Per Tag

# COMMAND ----------

sql = f'select per_tag, per_code from beliv_prd.syndicated_data.nielsen_v2 group by per_tag, per_code;'
df_spark = spark.sql(sql)
df_per_tag_code = df_spark.toPandas()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Clean Process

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

    def replaceLevel(self, row_raw):
        level = row_raw['level']
        if level == 'SUB BRAND':
            return 1
        if level == 'GASIF/NO GASIF.':
            return 2
        if level == 'SABOR':
            return 3
        if level == 'SS/MS':
            return 4
        if level == 'SIZE':
            return 5
        if level == 'ENVASE':
            return 6
        return 9

    def replaceSegment(self, row_raw):
        segment = row_raw['segment']
        if segment == 'S G':
            return 'BEBIDAS REFRESCANTES'
        return segment

    def processData(self):
        global min_date, df_base_segment
        try:
            self.file.seek(0)
            df_raw = pd.read_csv(self.file,sep=",",dtype=str)

            # del df_raw['jun-21']
            # del df_raw['jun-22']
            # del df_raw['jun-23']
            # del df_raw['RY Ending Sep21SEPTIEMBRE 2021']
            # del df_raw['RY Ending Sep22SEPTIEMBRE 2022']
            # del df_raw['AGUAS level 0']
            # del df_raw['TIPO']
            # del df_raw['SS/MS']
            del df_raw['CATEGORY']
            del df_raw['MAT ending Feb 24']

            # for column in list(df_raw.columns):
            #     if '-22' in column or '-23' in column:
            #         print(column)
            #         df_raw[column] = df_raw[column].str.replace(',','').copy()
            #         df_raw[column] = df_raw[column].str.replace('$','').copy()
            #         df_raw[column] = [float(str(value).replace('%',''))/100 if '%' in str(value) else value for value in df_raw[column]]
            #         df_raw[column] = df_raw[column].astype('double')

            for column in list(df_raw.columns):
                if '23' in column or '24' in column:
                    df_raw[column] = df_raw[column].str.replace("$","")
                    df_raw[column] = df_raw[column].str.replace(",","")
                    #df_raw[column] = df_raw[column].str.replace('23','2023').copy()
                    #df_raw[column] = df_raw[column].str.replace('24','2024').copy()
                    df_raw[column] = df_raw[column].astype('double')

            columns_temp = list(df_raw.columns)
            df = pd.melt(df_raw, id_vars=columns_temp[:8],value_vars=columns_temp[8:],var_name='per_tag',value_name='value')

            columns = {
                "MARKETS":"mkt_tag",
                #"LEVEL":"level",
                "MANUFACTURER":"producer",
                "BRAND":"brand",
                "SUB BRAND":"sub_brand",
                "ENVASE":"container",
                "RANGO DE TAMANO":"size",
                "DESCRIPTION":"prod_tag",
                "FACTS":"kpi",
                #"GASIF/NO GASIF.":"segment",
                #"SABOR":"flavor",
            }
            df = df.rename(columns=columns)

            d = {
                 'P L':'PLASTICO',
                 'V I': 'VIDRIO',
                 'T B': 'TETRABRICK',
                 'S H': 'SACHET',
                 'L T': 'L T',
            }
            df['container'] = df['container'].map(d)
            df = df.dropna(subset=["mkt_tag","producer","brand","sub_brand","container","size","prod_tag","kpi"])

            df["per_tag"] = df["per_tag"].str.strip()
            df["per_tag"] = df["per_tag"].str.replace("23","2023")
            df["per_tag"] = df["per_tag"].str.replace("24","2024")
            df["per_tag"] = df["per_tag"].str.upper()

            df['period'] = df.apply(self.getDate, axis=1, result_type='expand').transpose().values

            df['geographical_base'] = "one shot pe"
            df['base'] = 'energizantes'

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = df.apply(self.getYear, axis=1, result_type='expand').transpose().values
            df['hier_num'] = 1

            # df['hier_level_num'] = 9
            df['hier_level_num'] = 6


            df['segment'] = "ENERGÍA"
            df['report_date'] = pd.to_datetime(self.actual_date)
            df['mkt_code'] = df['mkt_tag'].map(df_mkt_tag_code.set_index("mkt_tag")["mkt_code"])
            df['per_code'] = df['per_tag'].map(df_per_tag_code.set_index("per_tag")["per_code"])
            df['source_name'] = 'beliv'

            min_date = str(df['period'].min()).split(" ")[0].replace("-","/")

            self.df = pd.concat([
                self.df,
                df,
            ], ignore_index=True)

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)

            # Process to save data in zona-procesados
            df_parquet = self.df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + self.actual_date + '/NIELSEN_PE.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            return self.df

        except Exception as e:
            self.globallog.error(
                f'Error al procesar Nielsen one shot sv', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path = "nielsen/one_shot_pe/"
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = f'{str(date.today().year)}/{str(date.today().month):0>2}/{str(date.today().day):0>2}'
    actual_date = "2024/05/09"
    path_file = in_container + '/' + path + actual_date + '/data.csv'
    print('path', path_file)
    log = GlobalLog('Nielsen one shot pe', 'Nielsen one shot pe', dl_connection, log_container, log_file, 'zona-procesados', 'Nielsen one shot pe')

    clean_process = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)

    #log.info('Inicio de Procesamiento Nielsen one shot sv', ignore=True)
    clean_process.extractFile(path_file)
    return clean_process.processData()
    #log.info('Fin de Procesamiento Nielsen one shot sv', ignore=True)

# COMMAND ----------

df = transformData()
