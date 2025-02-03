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
    "Concatenado Cliente & SKU":"unnamed_1",
    "No. CUSTOMER": "client_code_custom",
    "CUSTOMER":"unnamed_2",
    "SKU":"sku_code_custom",
    "DESCRIPTION":"unnamed_3",
    "in Transit + almacenaje":"in_transit_storage",
    "ON ORDER wk 1":"on_order_wk1",
    "ON ORDER wk 2":"on_order_wk2",
    "ON ORDER wk 3":"on_order_wk3",
    "ON ORDER wk 4":"on_order_wk4",
    "ON ORDER wk 5":"on_order_wk5"
}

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

    def processData(self, path_file: str):
        # Leer el archivo Excel
        df = pd.read_excel(self.file, sheet_name="Sheet1", dtype=str)
        df = df.rename(columns=columns_name)
        df.drop(df.columns[df.columns.str.contains('unnamed', case=False)], axis=1, inplace=True)

        # Convertir las columnas numéricas
        numeric_columns = [
            "in_transit_storage",
            "on_order_wk1",
            "on_order_wk2",
            "on_order_wk3",
            "on_order_wk4",
            "on_order_wk5"
        ]
        for col in numeric_columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')

        # Agregar la columna id_month
        current_year_month = datetime.now().strftime("%Y%m")
        df['month_of_order'] = int(current_year_month)

        display(df)

        # Subir el DataFrame a Azure Blob Storage en formato Parquet
        blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
        blob_client = blob_service_client.get_blob_client(
            container=self.out_container,
            blob=f"{path_file}/{self.actual_date}/transitos.parquet"
        )

        # Guardar el DataFrame en Parquet y subirlo al blob
        df.to_parquet("memory://temp.parquet", index=False)
        with fsspec.open("memory://temp.parquet", 'rb') as file:
            df_parquet = file.read()
            blob_client.upload_blob(df_parquet, overwrite=True)

# COMMAND ----------

try:
    meses = {
        1: "Enero", 2: "Febrero", 3: "Marzo", 4: "Abril", 5: "Mayo", 6: "Junio",
        7: "Julio", 8: "Agosto", 9: "Septiembre", 10: "Octubre", 11: "Noviembre", 12: "Diciembre"
    }
    mes_actual = datetime.now().month
    MONTH = meses[mes_actual]
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
    path = os.environ.get('BLOB_BASE_INVENTARIOS_OM')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    first_file_name = os.environ.get('INVENTARIOS_OM_FILE_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    file_name = first_file_name+MONTH+".xlsx"
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog(f'{file_name}', 'Inventarios OM', dl_connection, log_container, log_file, out_container, f'{in_container}/{path}')

    path_file = f"{path}/{actual_date}/{file_name}"
    print(path_file)
    
    log.info('Inicio de Procesamiento Sharepoint Inventarios OM', ignore=False)
    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)
    clean_process.extractFileSharepoint(path_file)
    clean_process.processData(path)
    log.info('Fin de Procesamiento Sharepoint Inventarios OM', ignore=False)
except Exception as e:
    log.error(f'Error en el Procesamiento Sharepoint Inventarios OM', ignore=False)
