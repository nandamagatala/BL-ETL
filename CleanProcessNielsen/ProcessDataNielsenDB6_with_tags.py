# Databricks notebook source
import os

token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas==2.1.0
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet

%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from datetime import date
import pandas as pd
import fsspec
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

from librarytools import GlobalLog
import warnings
warnings.filterwarnings("ignore")

# COMMAND ----------

COLUMNAS = {
    "beliv_centro_america/aguas": {
        "HIER_NUM":"hier_num",
        "HIER_LEVEL_NUM":"hier_level_num",
        "SEGMENTO-4":"segment",
        "FABRICANTE":"producer",
        "MARCA":"brand",
        # "TAMANOS-1":"size",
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
    "beliv_ecuador/aguas": {
        "HIER_NUM":"hier_num",
        "HIER_LEVEL_NUM":"hier_level_num",
        "FABRICANTE":"producer",
        "MARCA":"brand",
        "PESO":"size",
        "SABOR":"flavor",
        "EMPAQUE/ENVASE.":"container"
    },
    "beliv_ecuador/energizantes": {
        "HIER_NUM":"hier_num",
        "HIER_LEVEL_NUM":"hier_level_num",
        "FABRICANTE":"producer",
        "MARCA":"brand",
        "EMPAQUE/ENVASE":"container",
        "PESO":"size"
    },
    "beliv_ecuador/gaseosas":{
        "HIER_NUM":"hier_num",
        "HIER_LEVEL_NUM":"hier_level_num",
        "SEGMENTO SABORES":"segment",
        "FABRICANTE":"producer",
        "MARCA":"brand",
        "SUBMARCA":"sub_brand",
        "PESO":"size",
        "SABOR":"flavor"
    },
}

COLUMNAS = {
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
        self.df = pd.DataFrame(columns=['hier_num', 'hier_level_num', 'segment', 'producer', 'brand', 'sub_brand', 'size', 'container', 'flavor', 'geographical_base','base','source_name','period','mkt_tag','prod_tag', 'per_tag', 'kpi', 'value', 'mkt_code','per_code','prod_code','ingest_date','year','report_date'])


    def extractFile(self, base):
        try:
            print("+."*60)
            path_file = self.in_container + '/' + self.path + base  + '/dim/' + self.actual_date + '/dim.csv'
            print(path_file)
            path_file = path_file.replace((self.in_container + '/'), '')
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
            self.globallog.error(f'Error al obtener el documento del container zona-crudos {base}', ignore=True, optExcInfo=sys.exc_info())
            return False
        return True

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

            # fct['SHORT'] = fct['SHORT'].apply(lambda x: 'VTAS. EN VALOR (in 000 DOLAR)' if 'VTAS. EN VALOR (in 000)' == x else x)
            # fct['SHORT'] = fct['SHORT'].apply(lambda x: x.replace(' (in 1)', '') if ' (in 1)' in x else x)

            fact_data.rename(columns={'MKT_TAG':'mkt_code','PROD_TAG':'prod_code','PER_TAG':'per_code'}, inplace=True)

            columns = fct[['TAG', 'SHORT']].copy().set_index('TAG').to_dict()
            
            columnas_prod = COLUMNAS[base]
            print("prod columns name1:",prod.columns)
            prod.rename(columns=columnas_prod, inplace=True)
            print("prod columns name2:",prod.columns)

            if base == "beliv_ecuador/aguas":
                prod['GAS_TIPO'] = prod['GAS'] + " " + prod['TIPO']
            
            print(".-"*50)
            for raw_per_tag in per['TAG'].unique():
                df_temporal = fact_data[fact_data['per_code'] == raw_per_tag].copy()
                fact_data = fact_data[fact_data['per_code'] != raw_per_tag].copy()

                per_tag = per[per['TAG'] == raw_per_tag]['SHORT'].values[0]
                report_date = per[per['TAG'] == raw_per_tag]['report_date'].values[0]


                ## COLOCANDO PERIODO EN LA VARIABLE GLOBAL
                str_period_temporal = self.getDate(per_tag)
                period_temporal = pd.to_datetime(str_period_temporal)
                dbutils.jobs.taskValues.set(key = 'period', value = str_period_temporal.replace("/", "-"))
                dbutils.jobs.taskValues.set(key = 'status', value = 'continue')
                continue_process = True

                print('obtener columnas por tag y short')
                df_temporal.columns = df_temporal.columns.to_series().map(lambda key: columns.get("SHORT").get(key) if key in columns.get("SHORT") else key)
                print('aplicar actualización de nombre de columnas')
                df_temporal["mkt_tag"] = df_temporal["mkt_code"].map(mkt.set_index("TAG")["SHORT"])
                print('mkt_tag actualizar los valores de tag a short')
                df_temporal["per_tag"] = df_temporal["per_code"].map(per.set_index("TAG")["SHORT"])
                print('per_tag actualizar los valores de tag a short')

                columns_temp = list(df_temporal.columns)
                
                start = time.time()
                df = pd.melt(df_temporal, id_vars=columns_temp[0:3]+columns_temp[-2:],value_vars=columns_temp[3:-2],var_name='kpi',value_name='value')
                end = time.time()
                print("melt :", (end-start), "s")
                df['geographical_base'] = base.split("/")[0]
                df['base'] = "csd" if base.split("/")[1] == "gaseosas" else base.split("/")[1]
                df['period'] = period_temporal
                df['period'] = df['period'].dt.date
                df['ingest_date'] = pd.to_datetime(self.actual_date)
                df['ingest_date'] = df['ingest_date'].dt.date
                df['year'] = period_temporal.year
                df['report_date'] = pd.to_datetime(report_date)
                df['report_date'] = df['report_date'].dt.date
                df['source_name'] = 'beliv'

                for v in columnas_prod.values():
                    df[v] = df['prod_code'].map(prod.set_index('TAG')[v])
                    #print(df[df[v].notnull()][['prod_code',v]].head())

                if base == "beliv_centro_america/aguas":
                    df['sub_brand'] = "MARCA"
                if base == "beliv_ecuador/aguas":
                    df["segment"] = df["prod_code"].map(prod.set_index("TAG")["GAS_TIPO"])
                if base == "beliv_ecuador/energizantes":
                    df["segment"] = "ENERGÍA"
                
                df["prod_tag"] = df["prod_code"].map(prod.set_index("TAG")["SHORT"])

                self.df = pd.concat([
                        self.df,
                        df,
                    ], ignore_index=True)
                
                #df_parquet = self.df.to_parquet(index=False) changed because of the pandas version
                self.df.to_parquet("memory://temp.parquet",index=False)
                with fsspec.open("memory://temp.parquet", 'rb') as file:
                    df_parquet = file.read()
                    #blob_client.upload_blob(df_parquet, overwrite=True)

                print('cargar...')
                start = time.time()
                blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
                blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + base + '/' + str_period_temporal + '/NIELSEN.parquet'))
                blob_client.upload_blob(df_parquet, overwrite=True)
                self.df = pd.DataFrame(columns=['hier_num', 'hier_level_num', 'segment', 'producer', 'brand', 'sub_brand', 'size', 'container', 'flavor', 'geographical_base','base','source_name','period','mkt_tag','prod_tag', 'per_tag', 'kpi', 'value', 'mkt_code','per_code','prod_code','ingest_date','year','report_date'])
                end = time.time()
                print(per_tag, 'no existía', 'cargó:', (end-start), "s")
        except Exception as e:
            continue_process = False
            self.globallog.error(
                f'Error al procesar Nielsen', optExcInfo=sys.exc_info())
        return continue_process

# COMMAND ----------


def transformData():
    path = os.environ.get('BLOB_BASE_NIELSEN_BELIV')
    path = "nielsen/"
    dl_connection = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    continue_process = False
    # actual_date = "2022/10/12"
    # actual_date = "2022/11/7"
    # actual_date = "2022/11/21"
    # actual_date = "2023/3/23"
    # actual_date = "2023/5/27"
    #actual_date="2024/4/25"
    actual_date="2024/6/18"
    print(actual_date)
    log = GlobalLog('Nielsen', 'Nielsen', dl_connection, log_container, log_file, 'zona-procesados', 'Nielsen')
    
    log.info('Inicio de Procesamiento', ignore=False)
    print("Inicio de procesamiento")
    clean_process = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)
    start_1 = time.time()

    for base in COLUMNAS.keys():
        print("+++++"*15)
        print(base)
        start_2 = time.time()
        if not clean_process.extractFile(base):
            continue
        continue_process = clean_process.processData(base)
        end_2 = time.time()
        print('base:', (end_2-start_2), "s")
    end_1 = time.time()
    print('total time:', (end_1-start_1), "s")

    if not continue_process:
        log.info('Se detendrá el flujo debido a que no hay data nueva',ignore=False)
        print('Se detendrá el flujo debido a que no hay data nueva')
        dbutils.jobs.taskValues.set(key = 'status', value = 'stop')
    print("Fin de procesamiento de la información")


    log.info('Fin de Procesamiento', ignore=False)

# COMMAND ----------

transformData()
