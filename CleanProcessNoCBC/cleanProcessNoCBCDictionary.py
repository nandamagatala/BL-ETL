# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install msoffcrypto-tool
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import os
import sys
import pandas as pd


from typing import Dict, Any, Optional
from datetime import datetime
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, regexp_replace,col,when
from pyspark.sql.types import StructType, StructField, StringType, FloatType, DateType, LongType
from librarytools import GlobalLog
from generales import AzureConnection

# COMMAND ----------

class CleanProcess():
    def __init__(self, dl_connection: str, in_container: str, out_container: str, actual_date: str, globallog: GlobalLog):
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in dl_connection.split(';')) }
        self.storage_account_name = dl_connection_dict['AccountName']
        self.storage_account_access_key = dl_connection_dict['AccountKey']
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog
        self.dl_connection = dl_connection
        self.azureConnection=AzureConnection(self.dl_connection)
        self.azureConnection.connect()
        

    def configureSpark(self):
        try:
            spark.conf.set(f"fs.azure.account.key.{self.storage_account_name}.dfs.core.windows.net",self.storage_account_access_key)
        except Exception as e:
            self.globallog.error(
                f'Error al configurar spark', optExcInfo=sys.exc_info())
            
    def extractFiles(self, path: str,file_name: str, file_type: str, schema: str = None, opts: Optional[Dict[str, Any]] = None) -> DataFrame:
        try:
            
            lista = self.azureConnection.blobs_from(dias=-1,container=self.in_container,basePath=path,extension=file_type)
            file = [x for x in lista if file_name in x][0]
            print('________   ' + file+ '   ________')
            lecture = self.azureConnection.download_file_to_dataframe(container=self.in_container,path=file)
            return lecture
        except Exception as e:
            self.globallog.error(
                f'Error al obtener los documentos del container {self.in_container}', optExcInfo=sys.exc_info())
         
    def dfChangeColumnNames(self, df: DataFrame, new_column_names: str) -> DataFrame:
        try:
            dataframe = df
            dataframe.columns = new_column_names
            return dataframe
        except Exception as e:
            self.globallog.error(
                f'Error al cambiar los nombres de las columnas', optExcInfo=sys.exc_info()) 
    
    def dfAddRequiredColumns(self, df: DataFrame, year_column: Optional[str] = None) -> DataFrame:
        try:
            df_copy = df.copy()
            df_copy['ingest_date'] = pd.to_datetime(self.actual_date, format='%Y/%m/%d')

            if year_column:
                df_copy['year'] = pd.to_datetime(df_copy[year_column]).dt.year.astype('int64')
            else:
                df_copy['year'] = df_copy['ingest_date'].dt.year.astype('int64')

            return df_copy
        except Exception as e:
            self.globallog.error(
                f'Error al agregar los campos requeridos', optExcInfo=sys.exc_info()) 
            
    def saveFile(self, df: DataFrame,file_name: str, path: str):
        try:            
            self.azureConnection.upload_dataframe(df,file_name,self.out_container)
        except Exception as e:
            self.globallog.error(
                f'Error al guardar {path}', optExcInfo=sys.exc_info())

# COMMAND ----------

schema_china = StructType([
                            StructField('First item_product_attributes', StringType(), True),
                            StructField('Quantity', StringType(), True),
                            StructField('Combo name', StringType(), True)
                            ])

# COMMAND ----------

new_column_names_china = [
    'sku_description',
    'quantity',
    'combo_name'
]

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_NO_CBC_DICCIONARIOS') 
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    file_china = 'diccionario_china'
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('diccionario_china.xlsx', 'No CBC China Dictionary', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento No CBC China Dictionary', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark()
        
    #CHINA
    df = clean_process.extractFiles(path, file_china,'xlsx', schema_china, {
        'header': True
    })

    df = clean_process.dfChangeColumnNames(df, new_column_names_china)      
    df['sku_description'] = df['sku_description'].str.upper().str.strip()
    df['quantity'] = df['quantity'].astype(int)
    df['combo_name'] = df['combo_name'].str.upper().str.strip()

    df = clean_process.dfAddRequiredColumns(df)

    display(df)   
    
    clean_process.saveFile(df, path + file_china,path)

    log.info('Fin de Procesamiento No CBC China Dictionary', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


