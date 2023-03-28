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

from pyspark.sql.functions import lit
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
from librarytools import GlobalLog

# COMMAND ----------

COLUMNAS = {
#     "beliv_centro_america/aguas": {
#         "HIER_NUM":"hier_num",
#         "HIER_LEVEL_NUM":"hier_level_num",
#         "SEGMENTO-4":"segment",
#         "FABRICANTE":"producer",
#         "MARCA":"brand",
#         "TAMANOS-1":"size",
#         "ENVASE":"container"
#     },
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
    "beliv_ecuador/aguas": {
        "HIER_NUM":"hier_num",
        "HIER_LEVEL_NUM":"hier_level_num",
        "FABRICANTE":"producer",
        "MARCA":"brand",
        "PESO":"size",
        "SABOR":"flavor",
        "EMPAQUE/ENVASE.":"container"
    },
#     agregar la columna segment value energia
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

#             print(f'size after none of dim {getsizeof(dim)} fact_data {getsizeof(fact_data)} fct {getsizeof(fct)} mkt {getsizeof(mkt)} per {getsizeof(per)} prod {getsizeof(prod)}')
            
            dim = pd.read_csv(self.file_dim, encoding='ISO-8859-3', sep='|', dtype=str)
            dim = spark.createDataFrame(dim)
#             dim = spark.read.options(inferSchema="True",delimiter="|",header="True").option("encoding","ISO-8859-3").csv(self.file_dim)
            print('dim done')

            fact_data = pd.read_csv(self.file_fact_data, encoding='ISO-8859-3', sep='|', dtype=str)
            fact_data = spark.createDataFrame(fact_data)
#             fact_data = spark.read.options(inferSchema="True",delimiter="|",header="True").option("encoding","ISO-8859-3").csv(self.file_fact_data)
            print('fact_data done')
        
            fct = pd.read_csv(self.file_fct, encoding='ISO-8859-3', sep='|', dtype=str)
            fct = spark.createDataFrame(fct)
#             fct = spark.read.options(inferSchema="True",delimiter="|",header="True").option("encoding","ISO-8859-3").csv(self.file_fct)
            print('fct done')
        
            mkt = pd.read_csv(self.file_mkt, encoding='ISO-8859-3', sep='|', dtype=str)
            mkt = spark.createDataFrame(mkt)
#             mkt = spark.read.options(inferSchema="True",delimiter="|",header="True").option("encoding","ISO-8859-3").csv(self.file_mkt)
            print('mkt done')
        
            per = pd.read_csv(self.file_per, encoding='ISO-8859-3', sep='|', dtype=str)
            per = spark.createDataFrame(per)
#             per = spark.read.options(inferSchema="True",delimiter="|",header="True").option("encoding","ISO-8859-3").csv(self.file_per)
            print('per done')
            
            prod = pd.read_csv(self.file_prod, encoding='ISO-8859-3', sep='|', dtype=str)
            prod = spark.createDataFrame(prod)
#             prod = spark.read.options(inferSchema="True",delimiter="|",header="True").option("encoding","ISO-8859-3").csv(self.file_prod)
            print('prod done')
            print('carga completa de df')
            
            print(f'size afte assign of dim {getsizeof(dim)} fact_data {getsizeof(fact_data)} fct {getsizeof(fct)} mkt {getsizeof(mkt)} per {getsizeof(per)} prod {getsizeof(prod)}')
            
#             print(f'size before none of file_dim {getsizeof(self.file_dim)} file_fact_data {getsizeof(self.file_fact_data)} file_fct {getsizeof(self.file_fct)} file_mkt {getsizeof(self.file_mkt)} file_per {getsizeof(self.file_per)} file_prod {getsizeof(self.file_prod)}')
            
#             del self.file_dim
#             del self.file_fact_data
#             del self.file_fct
#             del self.file_mkt
#             del self.file_per
#             del self.file_prod
#             print(f'size after none of file_dim {getsizeof(self.file_dim)} file_fact_data {getsizeof(self.file_fact_data)} file_fct {getsizeof(self.file_fct)} file_mkt {getsizeof(self.file_mkt)} file_per {getsizeof(self.file_per)} file_prod {getsizeof(self.file_prod)}')

            rows = [list(row) for row in fct.select('TAG','SHORT').collect()]
            columns = { row[0]:row[1]for row in rows}
            columns = {**{'MKT_TAG':'mkt_code_tag','PROD_TAG':'prod_code_tag','PER_TAG':'per_code_tag'}, **columns}
            print('obtener columnas por tag y short')
            
            for c in fact_data.columns:
                fact_data = fact_data.withColumnRenamed(c,columns[c])
            print('aplicar actualización de nombre de columnas')
            
            per = per.withColumnRenamed('SHORT','per_tag')
            mkt = mkt.withColumnRenamed('SHORT','mkt_tag')
            
            per = per.select('TAG','per_tag')
            fact_data = per.join(fact_data, per.TAG == fact_data.per_code_tag, 'right')
            print('per_tag actualizar los valores de tag a short')
            
            mkt = mkt.select('TAG','mkt_tag')
            fact_data = mkt.join(fact_data, mkt.TAG == fact_data.mkt_code_tag, 'right')
            print('mkt_tag actualizar los valores de tag a short')
            
#             fact_data = fact_data.drop('per_code_tag','prod_code_tag','mkt_code_tag','TAG')
            fact_data = fact_data.drop('per_code_tag','mkt_code_tag','TAG')
            
#                     obtener columnas de dataframe prod según país y base
            columnas_prod = COLUMNAS[base]
    
#             print("prod columns name1:",prod.columns)
            for d in columnas_prod:
                prod = prod.withColumnRenamed(d,columnas_prod[d])
#             print("prod columns name2:",prod.columns)
#             prod.set_index(keys='SHORT', inplace=True)
            
#             print(base.split("/")[1], fact_data.select('per_tag').distinct().collect())
#             spark.conf.set("fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net",os.environ.get('DLBELIVDATA_KEY_CONNECTION'))
#             table = f"abfss://zona-resultados@dlbelivdataprod.dfs.core.windows.net/nielsen/"
#             df_table = spark.read.load(table, format='delta', header=True)
      
            df_table = spark.sql(f"select per_tag from beliv_prd.syndicated_data.nielsen where geographical_base = '{base.split('/')[0]}' and base = '{base.split('/')[1]}' group by per_tag;")
            existing_periods = df_table.select('per_tag').distinct().collect()
            existing_periods = [p.per_tag for p in existing_periods]
            del df_table
            
            periods = fact_data.select('per_tag').distinct().collect()
            periods = {str(pd.to_datetime(self.getDate(p.per_tag))):p.per_tag for p in periods}
            periods = sorted(periods.items())
            periods = dict(periods)
    
            for period in periods:
                start2 = time.time()
                per_tag = periods[period]
                if per_tag in existing_periods:
#                 if df_table.where(f'per_tag == "{per_tag}"').count() > 0:
                    print(base, per_tag, 'ya existe')
#                     print('count fact_data before delete', fact_data.count())
                    fact_data = fact_data.where(f'per_tag != "{per_tag}"')
                    print('time fact_data after delete', (time.time()-start2),'s')
                    continue
                print(base, per_tag, 'no existe')
#                 print('count fact_data before delete', fact_data.count())
                df_temporal = fact_data.where(f'per_tag == "{per_tag}"')
                fact_data = fact_data.where(f'per_tag != "{per_tag}"')
#                 print('df_temporal conteo',df_temporal.count())
                print('time fact_data after delete', (time.time()-start2),'s')

                columns = df_temporal.columns

                start = time.time()
#                     modificar el rango de conversión de columnas
#                     este rango varía según país y base
                t = ''
                coma = ''
                for c in columns[3:]:
                    t += f"{coma}'{c}',`{c}`"
                    coma = ','
                df = df_temporal.selectExpr('mkt_tag','per_tag','prod_code_tag', f"stack({len(columns)-3},{t}) as (kpi, value)")
                end = time.time()
                print("melt :", (end-start), "s")

                df = df.withColumn('geographical_base',lit(base.split("/")[0]))
                df = df.withColumn('base',lit(base.split("/")[1]))
                df = df.withColumn('period',lit(pd.to_datetime(self.getDate(per_tag))))
                df = df.withColumn('ingest_date',lit(pd.to_datetime(self.actual_date)))
                df = df.withColumn('year',lit(pd.to_datetime(self.getDate(per_tag)).year))

                for v in columnas_prod.values():
                    prod_temp = prod.select('TAG',v)
                    df = prod_temp.join(df, prod_temp.TAG == df.prod_code_tag,'right')
                    df = df.drop('TAG')

                if base == "beliv_centro_america/aguas":
                    df = df.withColumn('sub_brand',lit("MARCA"))
                if base == "beliv_ecuador/aguas":
                    df = df.withColumn('segment',lit("GAS"))
                if base == "beliv_ecuador/energizantes":
                    df = df.withColumn('segment',lit("ENERGÍA"))

                prod_temp = prod.withColumnRenamed('SHORT','prod_tag')
                prod_temp = prod_temp.select('TAG', 'prod_tag')
                df = prod_temp.join(df, prod_temp.TAG == df.prod_code_tag, 'right')
                df = df.drop('TAG', 'prod_code_tag')

                # Process to save data in zona-procesados
                df_pandas = df.toPandas()
                df_parquet = df_pandas.to_parquet(index=False)

                print('cargar...')
                start = time.time()
#                     blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
#                     blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + base + '/' + self.getDate(per_tag) + '/NIELSEN.parquet'))
#                     blob_client.upload_blob(df_parquet, overwrite=True)
#                     self.df = pd.DataFrame(columns=['hier_level_num', 'segment', 'producer', 'brand', 'sub_brand', 'size', 'container', 'flavor', 'geographical_base','base','period','mkt_tag','prod_tag', 'per_tag', 'kpi', 'value','ingest_date','year'])
                end = time.time()
                print(per_tag, 'no existía', 'cargó:', (end-start), "s")
                print('iteration',(time.time()-start2),'s')
#                 del df
#                 del df_pandas
#                 del df_parquet
#                 del dim
#                 del fact_data
#                 del fct
#                 del mkt
#                 del per
#                 del prod
            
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
#     actual_date = "2023/2/21"
#     actual_date = "2023/3/21"
    actual_date = "2023/3/23"
    
    log = GlobalLog('Nielsen', 'Nielsen', dl_connection, log_container, log_file, 'zona-procesados', 'Nielsen')
    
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
