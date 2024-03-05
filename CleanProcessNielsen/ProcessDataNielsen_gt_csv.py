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
            print(self.file)
        except Exception as e:
            self.globallog.error(f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

    def getYear(self, row_raw):
        return row_raw['period'].year

    def getPerTag(self,value):
        # Se divide el valor en mes y año
        mes, año = value.split('-')
        # Se crea un diccionario para convertir la abreviatura del mes a su nombre completo
        meses = {
        'ene': 'ENERO', 'feb': 'FEBRERO', 'mar': 'MARZO', 'abr': 'ABRIL',
        'may': 'MAYO', 'jun': 'JUNIO', 'jul': 'JULIO', 'ago': 'AGOSTO',
        'sep': 'SEPTIEMBRE', 'oct': 'OCTUBRE', 'nov': 'NOVIEMBRE', 'dic': 'DICIEMBRE'
        }
        # Se convierte la abreviatura a mayúsculas para coincidir con las claves del diccionario
        mes = mes.lower()
        # Convertir el año a formato largo
        año = "20" + año if len(año) == 2 else año
        # Se devuelve el nombre completo del mes y el año, en mayúsculas
        return f"{meses[mes]} {año}"
    
    def getPeriod(self,value):
        # Se divide el valor en mes y año
        mes, año = value.split('-')
        # Se crea un diccionario para convertir la abreviatura del mes a su número
        meses = {
            'ene': '01', 'feb': '02', 'mar': '03', 
            'abr': '04', 'may': '05', 'jun': '06', 
            'jul': '07', 'ago': '08', 'sep': '09', 
            'oct': '10', 'nov': '11', 'dic': '12'
        }
        # Se convierte la abreviatura a minúsculas para coincidir con las claves del diccionario
        mes = mes.lower()
        # Convertir el año a formato largo
        año = "20" + año if len(año) == 2 else año
        # Se forma la fecha en el formato deseado
        fecha = f"{año}-{meses[mes]}-01 00:00:00.000"
        return fecha
    
    def processData(self):
        global min_date
        try:
            #print(self.file.getvalue())
            file_content = self.file.getvalue().decode('ISO-8859-3')
            cleaned_content = file_content.lstrip('\r\n')
            cleaned_file = io.BytesIO(cleaned_content.encode('ISO-8859-3'))
            # Leer con Pandas
            df = pd.read_csv(cleaned_file, sep=",", encoding='ISO-8859-3', dtype=str)
            del df['APUAM']
            del df['PUAM']
            del df['UAM']
            columns_temp = list(df.columns)
            df = pd.melt(df, id_vars=columns_temp[:8],value_vars=columns_temp[8:],var_name='per_tag',value_name='value')
            
            columns = {
                'SEGMENTO-4':'segment',
                'FABRICANTE':'producer',
                'MARCA':'brand',
                'SDESC1':'mkt_tag',
                'TAMANOS':'size',
                'ENVASE':'container',
                'per_tag':'per_tag',
                'SDESC':'kpi',
                'value':'value',
            }
            df = df.rename(columns=columns)
            df.printSchema()
            # Para ver los primeros 5 registros del DataFrame
            df.show(2)

            df['period'] = df['per_tag'].apply(self.getPeriod)
            df['period'] = pd.to_datetime(df['period'])          

            df['per_tag'] = df['per_tag'].apply(self.getPerTag)
            df['geographical_base'] = "one shot gt 2023 June"
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            #df['year'] = df.apply(self.getYear, axis=1, result_type='expand').transpose().values

            df['year'] = df.apply(lambda row: self.getYear(row), axis=1)
            df['hier_num'] = 1
            df['hier_level_num'] = 6
            df['mkt_tag'] = df['mkt_tag']
            df['base'] = 'aguas'
            df['flavor'] = 'NATURAL'
            df['report_date'] = self.actual_date
            df['mkt_code'] = df['mkt_tag'].map(df_mkt_tag_code.set_index("mkt_tag")["mkt_code"])
            df['per_code'] = df['per_tag'].map(df_per_tag_code.set_index("per_tag")["per_code"])
            df['source_name'] = 'beliv'          
            df['segment'] = df['segment'].str.upper()
            df['producer'] = df['producer'].str.upper()
            df['brand'] = df['brand'].str.upper()
            df['kpi'] = df['kpi'].str.upper()
            min_date = str(df['period'].min()).split(" ")[0].replace("-","/")
            self.df = pd.concat([
                self.df,
                df,
            ], ignore_index=True)
            
            print(min_date)
            #print('paso test')
            #Para validar la data
            #print(df.head(20))
            dbutils.widgets.text("ingest_date", pd.to_datetime(self.actual_date), "Ingest Date")

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            
            # Process to save data in zona-procesados
            df_parquet = self.df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + self.actual_date + '/NIELSEN_GT_AGUAS.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Nielsen one shot gt aguas', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path ='nielsen/one_shot/'#os.environ.get('BLOB_BASE_NIELSEN_SV_BELIV')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = f'{str(date.today().year)}/{str(date.today().month):0>2}/{str(date.today().day):0>2}'
    path_file = in_container + '/' + path + actual_date + '/data.csv'
    print('path', path_file)
    log = GlobalLog('Nielsen one shot gt aguas', 'Nielsen one shot gt aguas', dl_connection, log_container, log_file, 'zona-procesados', 'Nielsen one shot sv aguas')
    
    clean_process = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Nielsen one shot gt aguas', ignore=False)
    clean_process.extractFile(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Nielsen one shot gt aguas', ignore=False)

# COMMAND ----------

transformData()
print({"period":min_date})
dbutils.notebook.exit(json.dumps({"period":min_date}))
