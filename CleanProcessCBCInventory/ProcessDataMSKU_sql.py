# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas==2.1.0
%pip install azure-storage-blob
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import io
import sys
import time
import logging
import os
import pandas as pd
import numpy as np

from azure.storage.blob import BlobServiceClient, BlobClient
from librarytools import GlobalLog
from datetime import datetime, date

# COMMAND ----------

class CleanProcess():
    def __init__(self, connection_string_beliv, in_container, out_container, actual_date, globallog):
        self.dl_connection = connection_string_beliv
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog
        
    def extractFile(self, path_file_in, container):
        try:
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=container,  blob_name=path_file_in)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            return bytes_data
        except Exception as e:
            print(container, path_file_in)
            self.globallog.error(f'Error al obtener el documento del container origen', optExcInfo = sys.exc_info())
    
    def process_sap_tables(self, tables_name, path_data):
        try:
            df_msku = self.msku_process(tables_name)
            print(len(df_msku))
        
            self.save_data(df_msku, path_data)
        except Exception as e:
            self.globallog.error(f'Error al procesar la fuente en zona-procesados de MSKU', optExcInfo = sys.exc_info())

    def msku_process(self, tables_name):
        try:
            df_msku = spark.sql(f"""
                    with t001_uniques as (
                        select WERKS, LAND1 
                        from {tables_name['t001w']}
                        group by all
                    )
                    , marm_uniques as (
                        select MATNR, MEINH, UMREZ, UMREN 
                        from {tables_name['marm']}
                        group by all
                    )
                    , mara_uniques as (
                        select MATNR,MATKL,MTART 
                        from {tables_name['mara']}
                        group by all
                    )
                    SELECT 
                        marm.MATNR sku_code
                        , msku.WERKS location_code
                        , null warehouse_code
                        , msku.CHARG batch_number
                        , msku.KUNNR client_code
                        , marm.MEINH measure_name
                        , date(now()) stock_date
                        , msku.KULAB stock_in_units
                        , stock_in_units/umrez*umren as converted_stock
                        , null stock_in_transfer_in_units
                        , null stock_in_transfer_in_cases
                        , msku.KUINS stock_in_quality_inspection_in_units
                        , stock_in_quality_inspection_in_units/umrez*umren stock_in_quality_inspection_in_cases
                        , msku.KUEIN total_stock_of_all_restricted_batches_in_units
                        , total_stock_of_all_restricted_batches_in_units/umrez*umren total_stock_of_all_restricted_batches_in_cases
                        , null blocked_stock_in_units
                        , null blocked_stock_in_cases
                        , null blocked_stock_returns_in_units
                        , null blocked_stock_returns_in_cases

                        , marm.UMREZ umrez
                        , marm.UMREN umren
                        , mara.MATKL matkl
                        , mara.MTART mtart
                        , msku.SOBKZ special_stock_indicatior
                        , msku.KUUML kuuml
                        , t001.LAND1 country_code
                    from marm_uniques marm
                    inner join mara_uniques mara 
                        on mara.MATNR = marm.MATNR
                    inner join {tables_name['msku']}  msku
                        on msku.MATNR = marm.MATNR
                    inner join t001_uniques t001 
                        on msku.WERKS = t001.WERKS
                    """)
            #TODO: Remove toPandas() and use only spark
            dataframe = df_msku.toPandas()
            dataframe = dataframe[['sku_code', 'location_code', 'warehouse_code', 'batch_number', 'client_code', 'measure_name', 'stock_date', 'stock_in_units', 'converted_stock', 'stock_in_transfer_in_units', 'stock_in_transfer_in_cases', 'stock_in_quality_inspection_in_units', 'stock_in_quality_inspection_in_cases', 'total_stock_of_all_restricted_batches_in_units', 'total_stock_of_all_restricted_batches_in_cases', 'blocked_stock_in_units', 'blocked_stock_in_cases', 'blocked_stock_returns_in_units', 'blocked_stock_returns_in_cases']]
        
            dataframe = dataframe.drop_duplicates()
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla MSKU en zona-procesados', optExcInfo = sys.exc_info())     
                
    def save_data(self, dataframe, path_data):
        try:
            dataframe['ingest_date'] = pd.to_datetime(self.actual_date)
            dataframe['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)

            print(path_data + self.actual_date + '/MSKU.parquet')
            df_parquet = dataframe.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(f'{path_data}{self.actual_date}/MSKU.parquet'))

            blob_client.upload_blob(df_parquet, overwrite=True)
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al guardar la información en zona-procesados', optExcInfo = sys.exc_info())

# COMMAND ----------

def transformData():
    try:
        env_mode = "kvbelivdatadev"#dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"

    tables_name = {
        "msku" : os.environ.get('msku_table'),
        "t001w" : os.environ.get('t001w_table'),
        "mara" : os.environ.get('mara_table'),
        "marm" : os.environ.get('marm_table')
    }
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    # dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    # dl_connection_apex = os.environ.get('STORAGE_DLBELIVAPEX_CONNECTION')
    path_data = os.environ.get('BLOB_BASE_INVENTARIOS_MSKU_BELIV')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file =  os.environ.get('LOG_FILE')

    actual_date = datetime.today().strftime('%Y/%m/%d')
    
    log = GlobalLog('MSKU.parquet', 'MSKU', dl_connection, log_container, log_file, 'zona-procesados', 'SAP')
    
    # clean_process = CleanProcess(dl_connection, dl_connection_apex, in_container, out_container, actual_date, log)
    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento de Inventarios CBC - MSKU', ignore=False)
    clean_process.process_sap_tables(tables_name, path_data)
    log.info('Fin de Procesamiento de Inventarios CBC - MSKU', ignore=False)

# COMMAND ----------

transformData()
