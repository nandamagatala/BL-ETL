# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')
parametrizacion_branch = dbutils.secrets.get(scope='kvBelivDataProd', key='PARAMETRIZACION-SCRIPT-BRANCH')
parametrizacion_repo = dbutils.secrets.get(scope='kvBelivDataProd', key='PARAMETRIZACION-SCRIPT-REPO')

%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install pandas
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}
%pip install git+https://{token}@dev.azure.com/{parametrizacion_repo}@{parametrizacion_branch}

# COMMAND ----------

import io
import os
import sys
import json
import fsspec

import pandas as pd
import numpy as np
from librarytools import GlobalLog
from parametrizaciongeneral import JsonToObject
from typing import Dict, Any, Optional
from azureconnection import AzureConnection
from datetime import datetime
from azure.storage.blob import BlobServiceClient, BlobClient

# COMMAND ----------

class CleanProcess():
    def __init__(self, dl_connection: str, in_container: str, out_container: str, actual_date: str, info:Dict[str, Any]):
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in dl_connection.split(';')) }
        self.storage_account_name = dl_connection_dict['AccountName']
        self.dl_connection = dl_connection
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.info = info
    
    # Get the file path
    def getFilePath(self, in_out = "in"):
        if in_out == "in":
            file_path = f"{self.info['in_path']}"
            
            if "historical_date" in self.info.keys() and self.info["historical_date"] != "":
                file_path += f'{self.info["historical_date"].replace("-","/")}/'
            elif self.info["in_date"]:
                file_path += f"{self.actual_date}/"

            if self.info["in_file_name"] != "":
                file_path += self.info["in_file_name"]
            return file_path

        file_path = f"{self.info['out_path']}"
        if self.info["out_date"]:
            file_path += f"{self.actual_date}/"
        file_path += self.info["out_name"]
        
        return file_path

    # Method to download the binary info of the file
    def extractFile(self, file_path):
        print('Direccion: ', file_path)
        blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=file_path)
        blob_data = blob_client.download_blob()
        bytes_data = io.BytesIO()
        blob_data.download_to_stream(bytes_data)
        return bytes_data
    
    # begins read files
    def readParquet(self, file_path:str) -> pd.DataFrame:
        return pd.read_parquet(self.extractFile(file_path))

    def readCSV(self, file_path:str, options: Optional[Dict[str, Any]]) -> pd.DataFrame:
        csv = self.extractFile(file_path)
        csv = csv.getvalue().decode('utf-16')

        if options:
            return pd.read_csv(io.StringIO(csv), **options)
        
        return pd.read_csv(io.StringIO(csv))
    
    def readXLSC(self, file_path:str, sheet:str, options:Optional[Dict[str, Any]]) -> pd.DataFrame:
        if options:
            df = pd.read_excel(self.extractFile(file_path), sheet_name=sheet, **options)
        else:
            df = pd.read_excel(self.extractFile(file_path), sheet_name=sheet)
        
        print(df.shape)
        print(df.columns)
        return df
    
    def deleteColumns(self, df: pd.DataFrame) -> pd.DataFrame:
        columns_to_delete = self.info.get("delete_columns", [])
        if columns_to_delete:
            # Filtra las columnas que sí están en el DataFrame
            existing_cols = [col for col in columns_to_delete if col in df.columns]
            df = df.drop(columns=existing_cols)
        return df

    
    # Process the file
    def processFile(self, file_path):
        format = self.info["format"]
        read_options = self.info["read_options"] if "read_options" in self.info.keys() else None
        new_columns = self.info["new_columns"] if "new_columns" in self.info.keys() else None    
        
        if format == "csv":
            dataframe = self.readCSV(file_path, read_options)
        elif format == "parquet":
            dataframe = self.readParquet(file_path)
        elif format == "xlsx":
            dataframe = self.readXLSC(file_path, self.info["sheet"], read_options)

        columns_rename = {}
        select_columns = []

        for columns in self.info["rename_columns"]:
            columns_rename[columns[0]] = columns[1]
            select_columns.append(columns[1])

        # Renombrar las columnas
        dataframe = dataframe.rename(columns=columns_rename)


        # Si select_columns es True, selecciona solo las columnas renombradas
        # Si es False, conserva todas las columnas, solo cambia nombre a las que apliquen
        if self.info.get("select_columns", True):
            dataframe = dataframe[select_columns]
        
        # Eliminar columnas si existe la clave "delete_columns"
        dataframe = self.deleteColumns(dataframe)

        if new_columns:
            for col_name, value in new_columns:
                if value in ("", "null", None):
                    dataframe[col_name] = None
                else:
                    dataframe[col_name] = value


        if self.info.get('historical'):
            if "historical_date" in self.info.keys() and self.info["historical_date"] != "":
                dataframe["report_date"] = self.info["historical_date"].replace("/","-")
            else:
                dataframe["report_date"] = self.actual_date.replace("/","-")

        dataframe=dataframe.astype(str)
        dataframe=dataframe.replace('nan', np.nan)
        dataframe = dataframe.applymap(lambda x: x.strip() if isinstance(x, str) else x)

        blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
        out_file = self.getFilePath("out")
        blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=out_file)
        
        # Process to save data in zona-procesados
        dataframe.to_parquet("memory://temp.parquet",index=False)
        with fsspec.open("memory://temp.parquet", 'rb') as file:
            df_parquet = file.read()
            blob_client.upload_blob(df_parquet, overwrite=True)
        

# COMMAND ----------

def transformData():
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"

    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    log_container = dbutils.secrets.get(scope=env_mode, key='LOG-CONTAINER')
    log_file = dbutils.secrets.get(scope=env_mode, key='LOG-FILE')
    
    try:
        name_file = dbutils.widgets.get('CONFIG_FILE_NAME')
        work_name = dbutils.widgets.get('WORK_NAME')
    except:
        name_file = os.environ.get("CONFIG_FILE_NAME")
        work_name = os.environ.get('WORK_NAME')

    print(name_file)

    file = JsonToObject(name_file)

    actual_date = datetime.today().strftime('%Y/%m/%d')
    files_data = file.getObject()

    log = GlobalLog(name_file, work_name, dl_connection, log_container, log_file, files_data[0]["out_container"], files_data[0]["in_container"])

    log.info(f"Inicio de Resultados {name_file}", ignore=False)
    for work_info in files_data:
        log.info(f"Inicio del archivo {name_file}", ignore=False)

        in_container = work_info['in_container']
        out_container = work_info['out_container']

        clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, work_info)
        in_file = clean_process.getFilePath()
        clean_process.processFile(in_file)
        
    log.info(f"Fin de Resultados {name_file}", ignore=False)

# COMMAND ----------

transformData()
