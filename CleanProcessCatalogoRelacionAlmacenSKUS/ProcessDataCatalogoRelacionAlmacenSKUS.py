# Databricks notebook source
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

import pandas as pd
import io
import os
import sys
import time
import logging
import fsspec

from datetime import date
from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog

# COMMAND ----------

class CleanProcess():
    def __init__(self, dl_connection: str, in_container: str, out_container: str, actual_date: str, globallog: GlobalLog):
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog
        self.dl_connection = dl_connection

    def processData(self,df_mard):
        try:
            df = df_mard[[
                'MATNR',
                'WERKS',
                'LGORT',
                'LVORM',
                'LABST',
                'UMLME',
                'INSME',
                'EINME',
                'SPEME',
                'RETME'
            ]]

            df['LVORM'] = ["true" if str(item).lower() == "x" else "false" for item in list(df['LVORM'])]
            
            columns = {
                'MATNR':'sku_code',
                'WERKS':'location_code',
                'LGORT':'warehouse_code',
                'LVORM':'flag_deletion',
                'LABST':'stock_in_units',
                'UMLME':'stock_in_transfer_in_units',
                'INSME':'stock_in_quality_inspection_in_units',
                'EINME':'total_stock_of_all_restricted_batches_in_units',
                'SPEME':'blocked_stock_in_units',
                'RETME':'blocked_stock_returns_in_units'
            }
            
            df = df.rename(columns=columns)
            return df           
            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo relación Almacen - SKUS', optExcInfo=sys.exc_info())
            
    def saveCatalog(self, dataframe,path_data):
        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)     
            dataframe.to_parquet("memory://temp.parquet",index=False)
            with fsspec.open("memory://temp.parquet", 'rb') as file:
                df_parquet = file.read()

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(path_data + self.actual_date + '/CATALOGO_RELACION_ALMACEN_SKUS.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al guardar el catálogo de materiales SAP', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    
    path_data = os.environ.get('BLOB_BASE_CATALOGO_RELACION_ALMACEN_SKUS_BELIV')

    # Variables de entorno para almacenamiento de configuraciones
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    log = GlobalLog('CATALOGO_RELACION_ALMACEN_SKUS.parquet', 'Catálogo relación Almacen - SKUS', dl_connection, log_container, log_file, out_container, in_container)

    actual_date = datetime.today().strftime('%Y/%m/%d')    
    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento catálogo relación Almacen - SKUS', ignore=False)

    df_mard = spark.sql("""SELECT MATNR, WERKS, LGORT, LVORM, LABST, UMLME, INSME, EINME, SPEME, RETME
                           FROM bronze_prd.sap_ecc.mard 
                           where fecha_ingesta_dt = (SELECT max(fecha_ingesta_dt) FROM bronze_prd.sap_ecc.mard) """)    
    df_mard = df_mard.toPandas() 
    #Transformacion de informacion MARD
    df = clean_process.processData(df_mard)
    # Almacenamiento de información final
    clean_process.saveCatalog(df,path_data)
    log.info('Fin de Procesamiento catálogo relación Almacen - SKUS', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


