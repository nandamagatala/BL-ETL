# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install msal
%pip install pandas
%pip install fsspec
%pip install openpyxl
%pip install azure-storage-blob
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}
%pip install requests
%pip install Office365-REST-Python-Client
%pip install azure-identity azure-keyvault-secrets

# COMMAND ----------

import pandas as pd
import fsspec
import io
import os
import re
from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog
from sendautomatedemail import SendAutomatedEmail

# COMMAND ----------

columns_name ={
    "No. CUSTOMER": "client_code_custom",
    "SKU":"sku_code_custom",
    "Copacker": "copacker",
    "id_producing_plant ": "id_producing_plant",
    "in Transit + almacenaje":"in_transit_storage",
    "ON ORDER W1":"on_order_wk1",
    "ON ORDER W2":"on_order_wk2",
    "ON ORDER W3":"on_order_wk3",
    "ON ORDER W4":"on_order_wk4",
    "ON ORDER W5":"on_order_wk5",
    "Proyeccion W1":"projection_wk1",
    "Proyeccion W2":"projection_wk2",
    "Proyeccion W3":"projection_wk3",
    "Proyeccion W4":"projection_wk4",
    "Proyeccion W5": "projection_wk5",
    "ON ORDER COPACKER W1": "on_order_copacker_wk1",
    "ON ORDER COPACKER W2": "on_order_copacker_wk2",
    "ON ORDER COPACKER W3": "on_order_copacker_wk3",
    "ON ORDER COPACKER W4": "on_order_copacker_wk4",
    "ON ORDER COPACKER W5": "on_order_copacker_wk5",
    "Cierre Mensual": "monthly_closing"
}

# COMMAND ----------

# Fechas
meses = {
    1: "Enero", 2: "Febrero", 3: "Marzo", 4: "Abril", 5: "Mayo", 6: "Junio",
    7: "Julio", 8: "Agosto", 9: "Septiembre", 10: "Octubre", 11: "Noviembre", 12: "Diciembre"
}
actual_date = datetime.today().strftime('%Y/%m/%d')

# COMMAND ----------

try:
    env_mode = dbutils.widgets.get('ENV_MODE')
except:
    env_mode = "kvBelivDataProd"

# COMMAND ----------

# Envío de correo
send_email = SendAutomatedEmail(
    dbutils.secrets.get(scope=env_mode, key='TENANT-ID-APPLICATION-KV')
    ,dbutils.secrets.get(scope=env_mode, key='CLIENT-ID-APPLICATION-KV')
    ,dbutils.secrets.get(scope=env_mode, key='CLIENT-SECRET-APPLICATION-KV')
    ,"InventariosOM"
    ,SendAutomatedEmail.Event.WARNING.value)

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

    def processData(self, path_file: str, name: str):
        # Leer el archivo Excel
        df = pd.read_excel(self.file, sheet_name="Sheet1", dtype=str)
        # Renombrar columnas
        df = df.rename(columns=columns_name)
        # Filtrar solo las columnas que están en el mapping
        df = df[list(columns_name.values())]

        # Convertir las columnas numéricas
        numeric_columns = [
            "in_transit_storage",
            "on_order_wk1",
            "on_order_wk2",
            "on_order_wk3",
            "on_order_wk4",
            "on_order_wk5",
            "projection_wk1",
            "projection_wk2",
            "projection_wk3",
            "projection_wk4",
            "projection_wk5",
            "on_order_copacker_wk1",
            "on_order_copacker_wk2",
            "on_order_copacker_wk3",
            "on_order_copacker_wk4",
            "on_order_copacker_wk5",
            "monthly_closing"
        ]
        for col in numeric_columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')

        # Obtener mes de tránsitos y volverlo numérico
        mes = re.search(r'Transitos_(\w+)\.xlsx', name).group(1)
        current_year_month = f"{datetime.now().year}{str([k for k, v in meses.items() if v.lower() == mes.lower()][0]).zfill(2)}"
        df['month_of_order'] = int(current_year_month)
        df["copacker"] = df["copacker"].astype("string")

        display(df)

        # Cargar info de para el blob
        blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
        blob_client = blob_service_client.get_blob_client(
            container=self.out_container,
            blob=f"{path_file}/transitos_{current_year_month}.parquet"
        )

        # Guardar el DataFrame en Parquet y subirlo al blob
        df.to_parquet("memory://temp.parquet", index=False)
        with fsspec.open("memory://temp.parquet", 'rb') as file:
            df_parquet = file.read()
            blob_client.upload_blob(df_parquet, overwrite=True)
            print(f"Archivo {path_file}/transitos_{current_year_month}.parquet cargado en {self.out_container}")

# COMMAND ----------

try: 
    path = os.environ.get('BLOB_BASE_INVENTARIOS_OM')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    first_file_name = os.environ.get('INVENTARIOS_OM_FILE_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    file_name = first_file_name
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')

    log = GlobalLog(f'{file_name}', 'Inventarios OM', dl_connection, log_container, log_file, out_container, f'{in_container}/{path}')

    path_file = f"{path}/{actual_date}/"

    log.info('Inicio de Procesamiento Sharepoint Inventarios OM', ignore=False)

    blob_service_client=BlobServiceClient.from_connection_string(dl_connection)
    container_client=blob_service_client.get_container_client(in_container)
    blob_list = container_client.list_blobs(name_starts_with=path_file)
    print(path_file)
    for blob in blob_list:
        print(blob.name)
        if not ".xlsx" in blob.name:
            print("error")
            continue
        clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)
        clean_process.extractFileSharepoint(blob.name)
        clean_process.processData(path_file, blob.name)


    log.info('Fin de Procesamiento Sharepoint Inventarios OM', ignore=False)
except Exception as e:
    body = f"Error en el Procesamiento Sharepoint Inventarios OM: {e}"
    send_email.addHTML(SendAutomatedEmail.Section.WARNINGS.value, body)
    send_email.sendEmail()
    log.error(f'Error en el Procesamiento Sharepoint Inventarios OM: {e}', ignore=False)

