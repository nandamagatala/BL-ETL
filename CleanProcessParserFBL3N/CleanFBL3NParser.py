# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}
%pip install fsspec
%pip install beautifulsoup4


# COMMAND ----------

import io
import os
import fsspec
import pandas as pd
from datetime import datetime
from azure.storage.blob import BlobServiceClient, BlobClient
from librarytools import GlobalLog
from bs4 import BeautifulSoup

# COMMAND ----------

column_names = [
    'anio', 
    'periodo', 
    'soc', 
    'cuenta', 
    'no_doc', 
    'cta_cp', 
    'pos_1', 
    'pos_2',
    'pos_3', 
    'material', 
    'cantidad', 
    'umb'
]

# COMMAND ----------

class CleanProcess():
    def __init__(self, dl_connection:str, out_container:str, path_data:str, ingest_date:str, file_name:str):
        self.dl_connection = dl_connection
        self.out_container = out_container
        self.path_data = path_data
        self.ingest_date = ingest_date
        self.file_name = file_name
        self.blob_service_client = BlobServiceClient.from_connection_string(dl_connection)
        self.data = []
    
    def get_files(self, container:str):
        container_client= self.blob_service_client.get_container_client(container)
        full_path = f'{self.path_data}{self.ingest_date}/'
        print(full_path)
        blob_list = container_client.list_blobs(name_starts_with=full_path)
        files = [blob.name for blob in blob_list ]
        return files
    
    def read_content(self, files, container):
        data = []
        for ffile in files:
            print("archivo", ffile)
            blob_client = BlobClient.from_connection_string(
            conn_str=self.dl_connection, 
            container_name=container,  
            blob_name=ffile
            )
            blob_data = blob_client.download_blob()
            contenido_html = blob_data.read()
            soup = BeautifulSoup(contenido_html, 'html.parser')
            
            columns_name = []
            headers = True
            tables = soup.find_all("tbody")
            for table in tables:
                count = 0
                rows = table.find_all('tr')
                for row in rows:
                    columns = row.find_all("td")

                    if count == 0 and headers:
                        columns_name = [column.text.strip().replace(u'\xa0', u'_').replace("Nº","No").replace("ó","o").replace("í","i").rstrip(".") for column in columns]
                        nums_columns = len(columns_name)
                        headers = False
                    elif count > 0:
                        row_data = [column.text.strip().replace(u'\xa0', u' ') for column in columns]
                        if len(row_data) > nums_columns:
                            row_data.pop(len(row_data) - 1)
                        num_str = row_data[-2].replace(",","")
                        
                        if not num_str:
                            num = 0
                        elif num_str[-1] == "-":
                            num = float(num_str[:-1]) * -1
                        else:
                            num = float(num_str)
                        row_data[-2] = num
                        data.append(row_data)
                    count += 1
        return data

    def save_file(self, data):
        df = pd.DataFrame(data)
        df.columns = column_names
        print(df.shape)
        print(df.columns)
        print(df.head(5))
        blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
        save_path = f"{self.path_data}{self.ingest_date}/{self.file_name}"
        print(save_path)
        blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=save_path)
        df.to_parquet("memory://temp.parquet",index=False)
        with fsspec.open("memory://temp.parquet", 'rb') as file:
            df_parquet = file.read()
            blob_client.upload_blob(df_parquet, overwrite=True)


# COMMAND ----------

def transformData():
    # ENVIRONMENT
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    path_data = os.environ.get('BLOB_BASE_LISTA')
    out_container = os.environ.get('ZONA_PROCESADOS')
    in_container = os.environ.get("ZONA_CRUDOS")
    file_name = os.environ.get('FILE_NAME')
    
    ingest_date = datetime.today().strftime('%Y/%m/%d')
    ingest_date = "2024/08/12"

    clean_process = CleanProcess(dl_connection, out_container, path_data, ingest_date, file_name)

    blobs = clean_process.get_files(in_container)
    data = clean_process.read_content(blobs, in_container)
    clean_process.save_file(data)


# COMMAND ----------

transformData()
