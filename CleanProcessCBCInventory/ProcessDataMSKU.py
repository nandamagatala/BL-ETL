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
    def __init__(self, connection_string_beliv, connection_string_apex, in_container, out_container, actual_date, globallog):
        self.dl_connection = connection_string_beliv
        self.dl_connection_apex = connection_string_apex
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
            table_msku = tables_name['msku']
            df_msku = spark.sql(f'SELECT MATNR, WERKS, CHARG, KUNNR, SOBKZ, KULAB, KUINS, KUUML, KUEIN FROM {table_msku};')
            
            table_t001w = tables_name['t001w']
            df_t001w = spark.sql(f'select WERKS, LAND1 from {table_t001w};')
            
            table_mara = tables_name['mara']
            df_mara = spark.sql(f'select MATNR,MATKL,MTART from {table_mara};')
            
            table_marm = tables_name['marm']
            df_marm = spark.sql(f'select MATNR, MEINH, UMREZ, UMREN from {table_marm};')
            
            df_t001w = df_t001w.dropDuplicates()
            df_mara = df_mara.dropDuplicates()
            df_marm = df_marm.dropDuplicates()
            df_msku = self.msku_process(df_msku, df_t001w, df_mara, df_marm)
            print(len(df_msku))
        
            self.save_data(df_msku, path_data)
        except Exception as e:
            self.globallog.error(f'Error al procesar la fuente en zona-procesados de MSKU', optExcInfo = sys.exc_info())
            
    def msku_process(self, df_msku, df_t001w, df_mara, df_marm):
        try:
            dataframe = df_msku.join(df_t001w, ['WERKS'], 'inner')
            dataframe = dataframe.join(df_marm, ['MATNR'], 'inner')
            dataframe = dataframe.join(df_mara, ['MATNR'], 'inner')

            dataframe = dataframe.select('MATNR', 'WERKS', 'CHARG', 'KUNNR', 'SOBKZ', 'KULAB', 'KUINS', 'KUUML', 'LAND1', 'MEINH', 'UMREZ', 'UMREN', 'MATKL', 'MTART', 'KUEIN').toPandas()
        
            columns = {
                'MATNR':'sku_code'
                ,'WERKS':'location_code'
                ,'CHARG':'batch_number'
                ,'KUNNR':'client_code'
                ,'SOBKZ':'special_stock_indicatior'
                ,'KULAB':'stock_in_units'
                ,'KUINS':'stock_in_quality_inspection_in_units'
                ,'KUUML':'kuuml'
                ,'LAND1':'country_code'
                ,'MEINH':'measure_name'
                ,'UMREZ':'umrez'
                ,'UMREN':'umren'
                ,'MATKL':'matkl'
                ,'MTART':'mtart'
                ,'KUEIN':'total_stock_of_all_restricted_batches_in_units'
            }
        
            dataframe = dataframe.rename(columns=columns)
        
            dataframe = dataframe.astype({'stock_in_units': float})
            dataframe = dataframe.astype({'stock_in_quality_inspection_in_units': float})
            dataframe = dataframe.astype({'total_stock_of_all_restricted_batches_in_units': float})
            dataframe = dataframe.astype({'umrez': float})
            dataframe = dataframe.astype({'umren': float})
        
            dataframe['K4'] = 'K4'
            dataframe['stock_date'] = datetime.strptime(str(date.today().year) + "/" + date.today().strftime("%m") + "/" +  date.today().strftime("%d"), '%Y/%m/%d')

            dataframe['converted_stock'] = dataframe['stock_in_units']/dataframe['umrez']*dataframe['umren']
            dataframe['stock_in_quality_inspection_in_cases'] = dataframe['stock_in_quality_inspection_in_units']/dataframe['umrez']*dataframe['umren']
            dataframe['total_stock_of_all_restricted_batches_in_cases'] = dataframe['total_stock_of_all_restricted_batches_in_units']/dataframe['umrez']*dataframe['umren']
            dataframe['warehouse_code'] = np.NaN
            dataframe['stock_in_transfer_in_units'] = np.NaN
            dataframe['stock_in_transfer_in_cases'] = np.NaN
            dataframe['blocked_stock_in_units'] = np.NaN
            dataframe['blocked_stock_in_cases'] = np.NaN
            dataframe['blocked_stock_returns_in_units'] = np.NaN
            dataframe['blocked_stock_returns_in_cases'] = np.NaN
        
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
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    dl_connection_apex = os.environ.get('STORAGE_DLBELIVAPEX_CONNECTION')
    path_data = os.environ.get('BLOB_BASE_INVENTARIOS_MSKU_BELIV')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file =  os.environ.get('LOG_FILE')

    tables_name = {
        "msku" : os.environ.get('msku_table'),
        "t001w" : os.environ.get('t001w_table'),
        "mara" : os.environ.get('mara_table'),
        "marm" : os.environ.get('marm_table')"
    }

    actual_date = datetime.today().strftime('%Y/%m/%d')
    
    log = GlobalLog('MSKU.parquet', 'MSKU', dl_connection, log_container, log_file, 'zona-procesados', 'SAP')
    
    clean_process = CleanProcess(dl_connection, dl_connection_apex, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento de Inventarios CBC - MSKU', ignore=False)
    clean_process.process_sap_tables(tables_name, path_data)
    log.info('Fin de Procesamiento de Inventarios CBC - MSKU', ignore=False)

# COMMAND ----------

transformData()
