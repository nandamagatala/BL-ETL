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

import pandas as pd
import fsspec
import io
import os
import sys
import time
import logging

from datetime import date
from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog
from pyspark.sql.functions import col,when,row_number
from pyspark.sql import Window

# COMMAND ----------

class CleanProcess():
    def __init__(self, path, dl_connection, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection = dl_connection      
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = pd.DataFrame()
        self.validacion = pd.DataFrame()
        self.globallog = globallog

    def list_files(self):
        blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
        container_client = blob_service_client.get_container_client(self.in_container)
        
        blob_list = container_client.list_blobs(name_starts_with=self.path)
        files_list = [blob.name for blob in blob_list]        
        return files_list
    
    def extractFileSharepoint(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container, blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            # Convertir bytes_data a un DataFrame de pandas
            df = pd.read_excel(bytes_data)

            # Agregar la columna path_file al DataFrame
            df['path_file'] = path_file
            
            # Concatenar el nuevo DataFrame con self.file
            self.file = pd.concat([self.file, df], ignore_index=True)

            

            # Agrupar por path_file y sociedad y calcular las sumas y cuenta de registros distintos
            grouped_df = df.groupby(['path_file', 'Soc.','Año','Período']).agg(
                num_registros=('Soc.', 'size'),
                suma_cantidad=('Cantidad', 'sum'),
                distinct_cuentas=('Cuenta', 'nunique')
            ).reset_index()

            # Concatenar el DataFrame agrupado 
            self.validacion = pd.concat([self.validacion, grouped_df], ignore_index=True)

        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())
    
    def processData(self):
        try:
            df_raw = self.file
            columns = {
                "Año":"anio",
                "Período":"periodo",
                "Soc.":"sociedad",
                "Cuenta":"cuenta",
                "Nº doc.":"no_doc",
                "Cta.CP":"cta_cp",
                "Pos":"pos",
                "Material":"material",
                "Cantidad":"cantidad",
                "UMB":"umb"
            }
            
            df = df_raw.rename(columns=columns)
            df['cta_cp'] = df['cta_cp'].astype(str)  # Convert cta_cp to string if it's not already
            df['cta_cp'] = df['cta_cp'].apply(lambda x: x.encode('utf-8'))  # Convert to bytes (adjust encoding if necessary)

            return df
                       
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Partidas Individuales Carga', optExcInfo=sys.exc_info())
    
    def processValidacion(self):
        try:
            df = self.validacion            
            
            return df
                       
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Partidas Individuales Carga Validacion', optExcInfo=sys.exc_info())
            
    def saveCatalog(self, dataframe):

        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)         
            dataframe.to_parquet("memory://temp.parquet", engine='pyarrow', index=False)

            with fsspec.open("memory://temp.parquet", 'rb') as file:
                    df_parquet = file.read()
                    #blob_client.upload_blob(df_parquet, overwrite=True)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path.lower() + self.actual_date + '/PARTIDAS_INDIVIDUALES_CARGA.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Partidas Individuales Carga', optExcInfo=sys.exc_info())
    
    def saveCatalogVal(self, dataframe):

        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)         
            dataframe.to_parquet("memory://temp.parquet", engine='pyarrow', index=False)

            with fsspec.open("memory://temp.parquet", 'rb') as file:
                    df_parquet = file.read()
                    #blob_client.upload_blob(df_parquet, overwrite=True)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path.lower() + self.actual_date + '/PARTIDAS_INDIVIDUALES_CARGA_VAL.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar Partidas Individuales Carga', optExcInfo=sys.exc_info())
            

# COMMAND ----------

def transformData():
    
    path_data = "SAP/SAP_ECC/partidas_individuales_ctacp/"
    dl_connection = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = datetime.today().strftime('%Y/%m/%d') 
    log = GlobalLog('PARTIDAS_INDIVIDUALES_CARGA.parquet', 'Partidas Individuales Carga', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(path_data, dl_connection, in_container, out_container, actual_date, log)

    log.info('Partidas Individuales Carga', ignore=False)
    archivos = clean_process.list_files()
    for index, archivo in enumerate(archivos):
        # if index >= 15:
        #     break
        if archivo.endswith('.xlsx'):
            print(archivo)
            clean_process.extractFileSharepoint(archivo)
    
    df = clean_process.processData()
    print(df)
    df_v = clean_process.processValidacion()

    # Almacenamiento de información final
    clean_process.saveCatalog(df)

    # Almacenamiento de información final validacion
    clean_process.saveCatalogVal(df_v)
    log.info('Fin de Procesamiento Sharepoint', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------



# COMMAND ----------


