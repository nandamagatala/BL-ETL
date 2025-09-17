# Databricks notebook source
try:
    env_mode = dbutils.widgets.get('ENV_MODE')
except:
    env_mode = "kvBelivDataProd"

# COMMAND ----------

token = dbutils.secrets.get(scope=env_mode, key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope=env_mode, key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope=env_mode, key='LIBRARY-TOOLS-BRANCH')

# COMMAND ----------

# MAGIC %pip install msal
# MAGIC %pip install pandas
# MAGIC %pip install fsspec
# MAGIC %pip install openpyxl
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install git+https://{token}@dev.azure.com/{repo}@{branch}
# MAGIC %pip install requests
# MAGIC %pip install Office365-REST-Python-Client
# MAGIC %pip install azure-identity azure-keyvault-secrets

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Importes**

# COMMAND ----------

import pandas as pd
import fsspec
import io
import os
import re

# COMMAND ----------

from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog
from sendautomatedemail import SendAutomatedEmail

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Variables**

# COMMAND ----------

in_container = dbutils.secrets.get(scope=env_mode, key='CRUDOS-CONTAINER-NAME')
out_container = dbutils.secrets.get(scope=env_mode, key='PROCESADOS-CONTAINER-NAME')
log_container = dbutils.secrets.get(scope=env_mode, key='LOG-CONTAINER')
log_file = dbutils.secrets.get(scope=env_mode, key='LOG-FILE')
dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')

# COMMAND ----------

path = "creado_interno/transitos_us"#os.environ.get('BLOB_BASE_TRANSITOS_US')
file_name = "Transitos_"#os.environ.get('TRANSITOS_US_FILE_NAME')

# COMMAND ----------

columns_name ={
    "Client Code": "client_code_original",
    "Material":"sku_code_original",
    "Copacker": "copacker",
    # "id_producing_plant": "id_producing_plant",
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

# COMMAND ----------

actual_date = datetime.today().strftime('%Y/%m/%d')

# COMMAND ----------

# Fechas
meses = {
    1: "Enero", 2: "Febrero", 3: "Marzo", 4: "Abril", 5: "Mayo", 6: "Junio",
    7: "Julio", 8: "Agosto", 9: "Septiembre", 10: "Octubre", 11: "Noviembre", 12: "Diciembre"
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Métodos**

# COMMAND ----------

# Envío de correo
# send_email = SendAutomatedEmail(
#     dbutils.secrets.get(scope=env_mode, key='TENANT-ID-APPLICATION-KV')
#     ,dbutils.secrets.get(scope=env_mode, key='CLIENT-ID-APPLICATION-KV')
#     ,dbutils.secrets.get(scope=env_mode, key='CLIENT-SECRET-APPLICATION-KV')
#     ,"TransitosUs"
#     ,SendAutomatedEmail.Event.WARNING.value)

# COMMAND ----------

def extractFileSharepoint(path_file):
    print("*"*10, path_file, in_container)
    blob_client = BlobClient.from_connection_string(conn_str=dl_connection, container_name=in_container,  blob_name=path_file)
    blob_data = blob_client.download_blob()
    bytes_data = io.BytesIO()
    blob_data.download_to_stream(bytes_data)
    file = bytes_data
    return file

# COMMAND ----------

def processData(file, path_file: str, name: str):
    # Leer el archivo Excel
    df = pd.read_excel(file, sheet_name="Sheet1", dtype=str)
    # Renombrar columnas
    df = df.rename(columns=columns_name)
    # Filtrar solo las columnas que están en el mapping
    df = df[list(columns_name.values())]

    # Convertir las columnas numéricas
    for col in numeric_columns:
        df[col] = pd.to_numeric(df[col], errors='coerce')

    # Obtener mes de tránsitos y volverlo numérico
    mes, año = re.search(r'Transitos_(\w+)_(\d{4})\.xlsx', name).groups()
    current_year_month = f"{año}{str([k for k, v in meses.items() if v.lower() == mes.lower()][0]).zfill(2)}"
    df['month_of_order'] = int(current_year_month)
    df["copacker"] = df["copacker"].astype("string")
    # crear la columna id_producing_plant como null
    df["id_producing_plant"] = None
    df["id_producing_plant"] = df["id_producing_plant"].astype("string")

    display(df)

    # Cargar info de para el blob
    blob_service_client = BlobServiceClient.from_connection_string(dl_connection)
    blob_client = blob_service_client.get_blob_client(
        container=out_container,
        blob=f"{path_file}/transitos_{current_year_month}.parquet"
    )

    # Guardar el DataFrame en Parquet y subirlo al blob
    df.to_parquet("memory://temp.parquet", index=False)
    with fsspec.open("memory://temp.parquet", 'rb') as file:
        df_parquet = file.read()
        blob_client.upload_blob(df_parquet, overwrite=True)
        print(f"Archivo {path_file}/transitos_{current_year_month}.parquet cargado en {out_container}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Procesamiento**

# COMMAND ----------

log = GlobalLog(f'{file_name}', 'Transitos Us', dl_connection, log_container, log_file, out_container, f'{in_container}/{path}')

# COMMAND ----------

log.info('Inicio de Procesamiento Sharepoint Transitos Us', ignore=False)

# COMMAND ----------

path_file = f"{path}/{actual_date}/"
print(path_file)

# COMMAND ----------

blob_service_client=BlobServiceClient.from_connection_string(dl_connection)
container_client=blob_service_client.get_container_client(in_container)
blob_list = container_client.list_blobs(name_starts_with=path_file)

# COMMAND ----------

try:   
    for blob in blob_list:
        print(blob.name)
        if not ".xlsx" in blob.name:
            print("error")
            continue
        file = extractFileSharepoint(blob.name)
        processData(file, path_file, blob.name)
    log.info('Fin de Procesamiento Sharepoint Transitos Us', ignore=False)
except Exception as e:
    body = f"Error en el Procesamiento Sharepoint Transitos Us: {e}"
    # send_email.addHTML(SendAutomatedEmail.Section.WARNINGS.value, body)
    # send_email.sendEmail()
    log.error(f'Error en el Procesamiento Sharepoint Transitos Us: {e}', ignore=False)
