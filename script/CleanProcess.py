# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install pandas
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import io
import os
import sys
import json
import fsspec

import pandas as pd
from librarytools import GlobalLog
from typing import Dict, Any, Optional
from datetime import datetime
from librarytools import GlobalLog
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
    
    ###### Get the file path
    def getFilePath(self, in_out = "in"):
        if in_out == "in":
            file_path = f"{self.info['in_path']}"
            if self.info["in_date"]:
                file_path += f"{self.actual_date}/"
            if self.info["in_file_name"] != "":
                file_path += self.info["in_file_name"]
            return file_path

        file_path = f"{self.info['out_path']}"
        if self.info["out_date"]:
            file_path += f"{self.actual_date}/"
        file_path += self.info["out_name"]
        
        return file_path

    
    ###### Method to download the binary info of the file
    def extractFile(self, file_path):
        print('Direccion: ', file_path)
        blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=file_path)
        blob_data = blob_client.download_blob()
        bytes_data = io.BytesIO()
        blob_data.download_to_stream(bytes_data)
        print(bytes_data, len(blob_data))
        return bytes_data
    
    ###### begins read files ######
    def readParquet(self, file_path:str) -> pd.DataFrame:
        return pd.read_parquet(self.extractFile(file_path))

    def readCSV(self, file_path:str, options: Optional[Dict[str, Any]]) -> pd.DataFrame:
        print(options,"------")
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
    
    ###### Ends read files ######

    
    def processFile(self, file_path):
        format = self.info["format"]
        read_options = self.info["read_options"] if "read_options" in self.info.keys() else None
        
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

        print(columns_rename)
        print(dataframe.shape)

        dataframe = dataframe.rename(columns=columns_rename)
        dataframe = dataframe[select_columns]
        print(dataframe.shape, "*********")

        blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
        out_file = self.getFilePath("out")
        blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=out_file)
        
        dataframe.to_parquet("memory://temp.parquet",index=False)
        with fsspec.open("memory://temp.parquet", 'rb') as file:
            df_parquet = file.read()
            blob_client.upload_blob(df_parquet, overwrite=True)
        # Process to save data in zona-procesados





# COMMAND ----------

def transformData():
    # file = open("option.json")
    file = open("../../ParametrizacionScriptGeneral/config.json")

    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    work_name = os.environ.get('WORK_NAME')
    log_container = os.environ.get("LOG_CONTAINER")
    log_file = os.environ.get("LOG_FILE")
    
    # dl_connection = "DefaultEndpointsProtocol=https;AccountName=dlbelivdataprod;AccountKey=RvATTFM6WOKosdVRYx6750rySSj/zbsCKnyPULftDECHzO+WLofKo8Dez8tN0BOXLlzqliSEUBhR+AStIW7Rwg==;EndpointSuffix=core.windows.net"
    # work_name = "Modelos_Finanzas"
    # log_container = "logs"
    # log_file="log_"

    actual_date = datetime.today().strftime('%Y/%m/%d')
    files_data = json.load(file)
    # files_data = json.loads(json_to_read)
    print("----------------")
    print(files_data)
    print("----------------")

    log = GlobalLog(file, work_name, dl_connection, log_container, log_file, files_data[0]["out_container"], files_data[0]["in_container"])

    log.info(f"Inicio de Resultados {work_name}", ignore=False)
    for work_info in files_data:
        log.info(f"Inicio del archivo {work_info['in_file_name']}", ignore=False)

        in_container = work_info['in_container']
        out_container = work_info['out_container']

        clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, work_info)
        in_file = clean_process.getFilePath()
        clean_process.processFile(in_file)
        print(work_info)
        
    log.info(f"Fin de Resultados {work_name}", ignore=False)

# COMMAND ----------

json_to_read = '''
[
    {    
    "in_container":"zona-crudos",
    "in_path":"tmp/",
    "in_date": false,
    "in_file_name":"test.csv",
    "format":"csv",
    "read_options":{
      "delimiter":"|",
      "encoding": "UTF-16"
    },
    "rename_columns":[
      ["Fecha_Documento","fecha_documento","string"],
      ["Fecha_de_entrega","fecha_entrega", "string"],
      ["Codigo_Cliente","codigo_cliente", "string"],
      ["Nombre_Cliente","nombre_cliente", "string"]
    ],
    "estructure":["First item_product_attributes","Quantity","Combo name"],      
    "out_container":"zona-procesados",
    "out_path":"tmp/",
    "out_date":false,
    "out_name":"out.parquet",      
    "required_columns":true,
    "table":"beliv_dev.catalogs.dic1",
    "write_mode":"append"    
  },
  {
    "in_container":"zona-crudos",
    "in_path":"tmp/",
    "in_date": false,
    "in_file_name":"tstClientes.xlsx",
    "format":"xlsx",
    "sheet":"DATA",
    "rename_columns":[
      ["Código_SAP","codigo_sap","string"],
      ["Nombre SAP","nombre_sap", "string"],
      ["Cliente","cliente", "string"],
      ["C. Unico","codigo_unico", "string"]
    ],
    "estructure":["First item_product_attributes","Quantity","Combo name"],      
    "out_container":"zona-procesados",
    "out_path":"tmp/",
    "out_date":false,
    "out_name":"out_xlsx.parquet",      
    "required_columns":true,
    "table":"beliv_dev.catalogs.dic2",
    "write_mode":"append"   
  }
]
'''

# COMMAND ----------

transformData()
