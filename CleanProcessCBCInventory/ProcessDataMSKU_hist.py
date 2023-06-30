# Databricks notebook source
import os

token = os.environ.get('TOKEN')
repo = os.environ.get('REPO')
branch = os.environ.get('BRANCH')

%pip install pandas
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
from datetime import datetime, date, timedelta

# COMMAND ----------

class CleanProcess():
    def __init__(self, connection_string_beliv, connection_string_apex, in_container, out_container, bronze_container, actual_date, globallog):
        self.dl_connection = connection_string_beliv
        self.dl_connection_apex = connection_string_apex
        self.in_container = in_container
        self.out_container = out_container
        self.bronze_container = bronze_container
        self.actual_date = actual_date
        self.globallog = globallog
        
    def extractFile(self, path_file_in, container):
        try:
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection_apex, container_name=container,  blob_name=path_file_in)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            return bytes_data
        except Exception as e:
            exception_type, exception_object, exception_traceback = sys.exc_info()
            if "The specified blob does not exist" not in str(exception_object):
                self.globallog.error(f'Error al obtener el documento del container origen de Apex', optExcInfo = sys.exc_info())
            return None
    
    def process_sap_tables(self, path_msku_apex, path_data):
        try:
            #Extract information from SAP Table
            # Son datos de contego de registros de inventario
            f = self.extractFile(path_msku_apex, self.bronze_container)
            if f is None:
                print('se continua pero no se encontró la ruta', path_data)
                return
            df_msku = pd.read_parquet(f)
            df_t001w = spark.sql('select location_code, country_code from beliv_prd.catalogs.vw_location_beliv_latest;').toPandas()
            df_mara = spark.sql('select sku_code, sku_subcategory_code, sku_category_code from beliv_prd.catalogs.vw_sku_beliv_latest;').toPandas()
            df_marm = spark.sql('select sku_code, measure_name, conversion_numerator, conversion_denominator from beliv_prd.catalogs.vw_conversion_factor_beliv_latest;').toPandas()
            
            #Table processing
            df_t001w = self.t001w_process(df_t001w)
            df_mara = self.mara_process(df_mara)
            df_marm = self.marm_process(df_marm)
            df_msku = self.msku_process(df_msku, df_t001w, df_mara, df_marm)
            
            #Save file in Datalake
            self.save_data(df_msku, path_data)
        except Exception as e:
            self.globallog.error(f'Error al procesar la fuente en zona-procesados de MSKU', optExcInfo = sys.exc_info())
            
    def t001w_process(self, dataframe):
        try:
            columns = {
                "location_code":"WERKS",
                "country_code":"LAND1"
            }
            dataframe = dataframe.rename(columns=columns)
            dataframe = dataframe.drop_duplicates()
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla T001W en zona-procesados', optExcInfo = sys.exc_info())
            
    def mara_process(self, dataframe):
        try:
            columns = {
                "sku_code":"MATNR",
                "sku_subcategory_code":"MATKL",
                "sku_category_code":"MTART"
            }
            dataframe = dataframe.rename(columns=columns)
            dataframe = dataframe.drop_duplicates()
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla MARA en zona-procesados', optExcInfo = sys.exc_info())
            
    def marm_process(self, dataframe):
        try:
            columns = {
                "sku_code":"MATNR",
                "measure_name":"MEINH",
                "conversion_numerator":"UMREZ",
                "conversion_denominator":"UMREN"
            }
            dataframe = dataframe.rename(columns=columns)
            dataframe = dataframe.drop_duplicates()
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla MARM en zona-procesados', optExcInfo = sys.exc_info())
            
    def msku_process(self, df_msku, df_t001w, df_mara, df_marm):
        try:
            dataframe = df_msku.set_index('WERKS').join(df_t001w.set_index('WERKS'), how='inner').reset_index()
            dataframe = dataframe.set_index('MATNR').join(df_marm.set_index('MATNR'), how='inner').reset_index()
            dataframe = dataframe.set_index('MATNR').join(df_mara.set_index('MATNR'), how='inner').reset_index()
            
            dataframe = dataframe[['MATNR', 'WERKS', 'CHARG', 'KUNNR', 'SOBKZ', 'KULAB', 'KUINS', 'KUUML', 'LAND1', 'MEINH', 'UMREZ', 'UMREN', 'MATKL', 'MTART', 'KUEIN']]
            
            columns = {
                'MATNR':'sku_code'
                ,'WERKS':'location_code'
                ,'CHARG':'batch_number'
                ,'KUNNR':'client_code'
                ,'SOBKZ':'special_stock_indicatior'
                ,'KULAB':'stock_in_units'#'labst'
                ,'KUINS':'stock_in_quality_inspection_in_units'#'insme'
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
            
            dataframe['K4'] = 'K4'
            dataframe['stock_date'] = datetime.strptime(str(pd.to_datetime(self.actual_date).year) + "/" + pd.to_datetime(self.actual_date).strftime("%m") + "/" +  pd.to_datetime(self.actual_date).strftime("%d"), '%Y/%m/%d')
            dataframe['converted_stock'] = dataframe['stock_in_units']/dataframe['umrez']*dataframe['umren']
            dataframe['stock_in_quality_inspection_in_cases'] = dataframe['stock_in_quality_inspection_in_units']/dataframe['umrez']*dataframe['umren']
            dataframe['total_stock_of_all_restricted_batches_in_cases'] = dataframe['total_stock_of_all_restricted_batches_in_units']/dataframe['umrez']*dataframe['umren']
            dataframe['warehouse_code'] = np.NaN
            dataframe['stock_in_transfer_in_units'] = np.NaN#umlme
            dataframe['stock_in_transfer_in_cases'] = np.NaN#umlme
            dataframe['blocked_stock_in_units'] = np.NaN#speme
            dataframe['blocked_stock_in_cases'] = np.NaN#speme
            dataframe['blocked_stock_returns_in_units'] = np.NaN#retme
            dataframe['blocked_stock_returns_in_cases'] = np.NaN#retme
            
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

            # Process to save data in zona-procesados
            print(path_data + self.actual_date + '/MSKU.parquet')
            df_parquet = dataframe.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(path_data + self.actual_date + '/MSKU.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al guardar la información en zona-procesados', optExcInfo = sys.exc_info())

# COMMAND ----------

def transformData(current_date):
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    dl_connection_apex = os.environ.get('STORAGE_DLBELIVAPEX_CONNECTION')
    path_msku_apex = os.environ.get('BLOB_BASE_MSKU_APEX')
    path_data = os.environ.get('BLOB_BASE_INVENTARIOS_MSKU_BELIV')
    bronze_container = os.environ.get('BRONZE_CONTAINER')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    actual_date = str(current_date.year) + "/" + str(current_date.month) + "/" + str(current_date.day)
    log_container = os.environ.get('LOG_CONTAINER')
    log_file =  os.environ.get('LOG_FILE')
    log = GlobalLog('MSKU.parquet', 'MSKU', dl_connection, log_container, log_file, 'zona-procesados', 'SAP')
    
    path_msku_apex_file = path_msku_apex + str(current_date.year) + "/" + current_date.strftime("%m") + "/" + current_date.strftime("%d") + '/MSKU.parquet'
    
    clean_process = CleanProcess(dl_connection, dl_connection_apex, in_container, out_container, bronze_container, actual_date, log)

    log.info('Inicio de Procesamiento de Inventarios CBC - MSKU', ignore=False)
    clean_process.process_sap_tables(path_msku_apex_file, path_data)
    log.info('Fin de Procesamiento de Inventarios CBC - MSKU', ignore=False)

# COMMAND ----------

actual_date = pd.to_datetime('2023/6/21')
while actual_date < pd.to_datetime('2023/6/23'):
    transformData(actual_date)
    print("========================================",actual_date,"========================================")
    actual_date = actual_date + timedelta(days=1)
