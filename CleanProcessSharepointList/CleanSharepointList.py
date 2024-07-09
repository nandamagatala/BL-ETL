# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install Office365-REST-Python-Client
%pip install office365
%pip install pandas
%pip install azure-storage-blob
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}
%pip install fsspec

# COMMAND ----------

import os
import fsspec
import pandas as pd
from datetime import datetime
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog

# COMMAND ----------

column_names = [
    #nombre en db, nombre en lista
    ["id_sku","id_sku"],
    ["source","source"],
    ["country","country"],
    ["base","base"],
    ["channel","channel"],
    ["chain","chain"],
    ["region","region"],
    ["category","category"],
    ["producer","producer"],
    ["brand","brand"],
    ["size","size"],
    ["container","container"],
    ["occasion","occasion"],
    ["volume_liters_000","volume_liters_000"],
    ["revenue_usd_000","revenue_usd_000"],
    ["dp","dp"],
    ["dn","dn"],
    ["ptc_reading_unit","ptc_reading_unit"],
    ["price_reading_x_liter","price_reading_x_liter"],
    ["period","period"],
    ["size_adhoc","size_adhoc"],
    ["units_per_case","units_per_case"],
    ["ptc_suggested_per_unit","ptc_suggested_per_unit"],
    ["price_suggested_per_liter","price_suggested_per_liter"],
    ["ptr_case","ptr_case"],
    ["ptc_promo","ptc_promo"]
]

# COMMAND ----------

class CleanProcess():
    def __init__(self, url:str, client_id:str, client_secret:str, dl_connection:str, out_container:str, path_data:str, ingest_date:str, file_name:str):
        context_auth = AuthenticationContext(url=url)
        context_auth.acquire_token_for_app(client_id=client_id, client_secret=client_secret)
        self.ctx = ClientContext(url, context_auth)
        self.dl_connection = dl_connection
        self.out_container = out_container
        self.path_data = path_data
        self.ingest_date = ingest_date
        self.file_name = file_name

    def print_progress(self, items):
        print("Items read: {0}".format(len(items)))
    

    def retrieve_items(self, list_name:str):
        lista = self.ctx.web.lists.get_by_title(list_name)
        return lista.items.get_all().execute_query()

    def convert_df(self, items):
        print(len(items))
        result = []
        for i in items:
            tmp={name[0]: i.properties[name[1]] for name in column_names}
            result.append(tmp)
        self.df = pd.DataFrame(result)


    def save_file(self):
        print(self.df.shape)
        print(self.df.columns)
        print(self.df.head(10))
        blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)

        blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=f"{self.path_data}{self.ingest_date}/{self.file_name}")
        self.df.to_parquet("memory://temp.parquet",index=False)
        with fsspec.open("memory://temp.parquet", 'rb') as file:
            df_parquet = file.read()
            blob_client.upload_blob(df_parquet, overwrite=True)


# COMMAND ----------

def transformData():
    env_mode = dbutils.widgets.get('ENV_MODE') if dbutils.widgets.get('ENV_MODE') else "kvBelivDataProd"
    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    client_id = dbutils.secrets.get(scope="kvBelivDataProd", key="SHAREPOINT-BELIV-DATA-CLIENT-ID")
    client_secret = dbutils.secrets.get(scope="kvBelivDataProd", key="SHAREPOINT-BELIV-DATA-CLIENT-SECRET")
    
    path_data = os.environ.get('BLOB_BASE_LISTA')
    url = os.environ.get('URL_SHAREPOINT_BELIV')
    out_container = os.environ.get('ZONA_PROCESADOS')
    file_name = os.environ.get('FILE_NAME')
    list_name = os.environ.get('LIST_NAME')
    
    # path_data = "test_list/"
    # url = "https://mariposacbc.sharepoint.com/sites/BelivData/"
    # out_container = "zona-procesados"
    # file_name = "test.parquet"
    # list_name = "Test-list"

    ingest_date = datetime.today().strftime('%Y/%m/%d')
    
    clean_process = CleanProcess(url, client_id, client_secret, dl_connection, out_container, path_data, ingest_date, file_name)

    items = clean_process.retrieve_items(list_name)
    clean_process.convert_df(items)
    clean_process.save_file()


# COMMAND ----------

transformData()
