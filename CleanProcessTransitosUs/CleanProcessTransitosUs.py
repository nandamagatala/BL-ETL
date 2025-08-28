# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install msal
%pip install pandas==2.1.0
%pip install azure-storage-blob
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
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
    "Client Code": "client_code_custom",
    "Material":"sku_code_custom",
    "Copacker": "copacker",
    # "in Transit + almacenaje":"in_transit_storage",
    "Actual Sales W1":"actual_sales_wk1",
    "Actual Sales W2":"actual_sales_wk2",
    "Actual Sales W3":"actual_sales_wk3",
    "Actual Sales W4":"actual_sales_wk4",
    "Actual Sales W5":"actual_sales_wk5",
    "Closing Estimate W1": "projection_wk1",
    "Closing Estimate W2": "projection_wk2",
    "Closing Estimate W3": "projection_wk3",
    "Closing Estimate W4": "projection_wk4",
    "Closing Estimate W5": "projection_wk5",
    # "ON ORDER COPACKER W1": "on_order_copacker_wk1",
    # "ON ORDER COPACKER W2": "on_order_copacker_wk2",
    # "ON ORDER COPACKER W3": "on_order_copacker_wk3",
    # "ON ORDER COPACKER W4": "on_order_copacker_wk4",
    # "ON ORDER COPACKER W5": "on_order_copacker_wk5",
    # "Cierre Mensual": "monthly_closing"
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
            # "in_transit_storage",
            "actual_sales_wk1",
            "actual_sales_wk2",
            "actual_sales_wk3",
            "actual_sales_wk4",
            "actual_sales_wk5",
            "projection_wk1",
            "projection_wk2",
            "projection_wk3",
            "projection_wk4",
            "projection_wk5",
            # "on_order_copacker_wk1",
            # "on_order_copacker_wk2",
            # "on_order_copacker_wk3",
            # "on_order_copacker_wk4",
            # "on_order_copacker_wk5",
            # "monthly_closing"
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

# try:
path = "creado_interno/transitos_us"#os.environ.get('BLOB_BASE_INVENTARIOS_OM')
in_container = dbutils.secrets.get(scope=env_mode, key='CRUDOS-CONTAINER-NAME')
out_container = dbutils.secrets.get(scope=env_mode, key='PROCESADOS-CONTAINER-NAME')
first_file_name = "Transitos_"#os.environ.get('INVENTARIOS_OM_FILE_NAME')
log_container = dbutils.secrets.get(scope=env_mode, key='LOG-CONTAINER')
log_file = dbutils.secrets.get(scope=env_mode, key='LOG-FILE')

file_name = first_file_name
dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')

log = GlobalLog(f'{file_name}', 'Transitos Us', dl_connection, log_container, log_file, out_container, f'{in_container}/{path}')

path_file = f"{path}/{actual_date}/"

log.info('Inicio de Procesamiento Sharepoint Transitos Us', ignore=False)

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

log.info('Fin de Procesamiento Sharepoint Transitos Us', ignore=False)
# except Exception as e:
    # body = f"Error en el Procesamiento Sharepoint Transitos Us: {e}"
    #send_email.addHTML(SendAutomatedEmail.Section.WARNINGS.value, body)
    #send_email.sendEmail()
    # log.error(f'Error en el Procesamiento Sharepoint Transitos Us: {e}', ignore=False)

