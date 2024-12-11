# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas==2.1.0
%pip install azure-storage-blob
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet

# COMMAND ----------

import pandas as pd
import fsspec
import io
import os

from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog

# COMMAND ----------

columns_name ={
    "Año":"year",
    "Mes": "month",
    "Area":"area",
    "CODIGO PROVEEDOR":"source_code",
    "Sourcing":"source_description",
    "Cliente":"client_code",
    "Descripción":"client_description",
    "Costo Logistico":"logistic_cost",
    "Volumen":"volume",
    "Meta":"meta",
    "Aplica":"apply",
    "Costo AOP":"aop_cost",
    "Costo F1":"f1_cost",
    "Origen":"origin",
    "Destino":"destination"
}

# COMMAND ----------

def trim_all_columns(df):
    trim_strings = lambda x: x.strip() if isinstance(x, str) else x
    return df.applymap(trim_strings)

# COMMAND ----------

class CleanProcess():
    def __init__(self, dl_connection: str, in_container: str, out_container: str, actual_date: str, globallog: GlobalLog):
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in dl_connection.split(';')) }
        self.storage_account_name = dl_connection_dict['AccountName']
        self.storage_account_access_key = dl_connection_dict['AccountKey']
        self.dl_connection = dl_connection
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog
    
    def extractFileSharepoint(self, path_file):
        print("*"*10, path_file, self.in_container)
        blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
        blob_data = blob_client.download_blob()
        bytes_data = io.BytesIO()
        blob_data.download_to_stream(bytes_data)
        self.file = bytes_data

    def processData(self, path_file:str):
        df = pd.read_excel(self.file, sheet_name="BD_Costo_Logistico", dtype=str)
        df = df.rename(columns=columns_name)
        df.drop(df.columns[df.columns.str.contains('unnamed', case=False)], axis=1, inplace=True)
        df = trim_all_columns(df)
        df["month"] = pd.to_datetime(df['month'], format="%Y-%m-%d")
        df["logistic_cost"] = df["logistic_cost"].str.replace("-","0").str.replace("","0").astype(float)
        df["volume"] = df["volume"].str.replace("-","0").str.replace("","0").astype(float)
        df["aop_cost"] = df["aop_cost"].str.replace("-","0").str.replace("","0").astype(float)
        df["f1_cost"] = df["f1_cost"].str.replace("-","0").str.replace("","0").astype(float)
        df['source_description'] = df['source_description'].str.upper()

        print(df.shape)
        print(df.head(5))

        blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
        blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=f"{path_file}/{self.actual_date}/costos_logisticos.parquet")

        df.to_parquet("memory://temp.parquet",index=False)
        with fsspec.open("memory://temp.parquet", 'rb') as file:
            df_parquet = file.read()
            blob_client.upload_blob(df_parquet, overwrite=True)

        df_parquet = df.to_parquet(index=False)


# COMMAND ----------

def transformData():
    env_mode = dbutils.widgets.get('ENV_MODE') if dbutils.widgets.get('ENV_MODE') else "kvBelivDataProd"
    path = os.environ.get('BLOB_BASE_COSTOS_LOGISTICOS')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    file_name = os.environ.get('COSTO_LOGISTICO_FILE_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog(f'{file_name}', 'Costos logisticos y concentrados', dl_connection, log_container, log_file, out_container, f'{in_container}/{path}')

    path_file = f"{path}/{actual_date}/{file_name}"
    print(path_file)
    
    log.info('Inicio de Procesamiento Sharepoint Costos logisticos', ignore=False)
    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)
    clean_process.extractFileSharepoint(path_file)
    clean_process.processData(path)
    log.info('Fin de Procesamiento Sharepoint Costos logisticos', ignore=False)

# COMMAND ----------

transformData()
