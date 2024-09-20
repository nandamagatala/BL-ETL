# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install beautifulsoup4
%pip install lxml
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import io
import os
import sys
import time
import logging
import pandas as pd

from bs4 import BeautifulSoup as bs
from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient
from librarytools import GlobalLog
from azureconnection import AzureConnection

# COMMAND ----------

class CleanProcess():
    def __init__(self, path, connection_string, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog

    def extractFile(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            self.file.seek(0)
            soup = bs(self.file,'lxml')
            unordered_list = soup.find("div", {"class": "reportOuter"})
            children = unordered_list.findChildren()
            data_frame = pd.read_html(str(children[0]))[0]
            columns = {
                'PO Date':'po_date',
                'Purchase Order':'purchase_order',
                'Created By':'created_by',
                'Comments':'comments',
                'Status':'status',
                'Brewery':'brewery',
                'Site':'site',
                'Vendor':'vendor',
                'Item':'item',
                'Item Number':'item_number',
                'Quantity Ordered':'quantity_ordered',
                'Expected Delivery Date':'expected_delivery_date',
                'Received Date':'received_date',
                'Reference Number':'reference_number',
                'Quantity Received':'quantity_received',
                'UOM':'uom',
                'Item Weight':'item_weight',
                'Total Weight':'total_weight',
                'Item Weight UOM':'item_weight_uom',
                'Shipping Cost':'shipping_cost',
                'Other Charges':'other_charges',
                'Cost Per':'cost_per',
                'Total Item Cost':'total_item',
                'Total Cost':'total_cost',
                'Bill Status':'bill_status',
                'Bill Amount':'bill_amount',
            }
            data_frame = data_frame.rename(columns=columns)
            df = data_frame.iloc[:-1 , :]
            
            azureConn = AzureConnection(self.dl_connection)
            azureConn.connect()
            full_path = f'{self.path}{self.actual_date}/PROCUREMENT_DASHBOARD'
            azureConn.upload_dataframe(df, full_path, self.out_container)            
        except Exception as e:
            self.globallog.error(
                f'Error al procesar procurement dashboard', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"

    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')

    path = os.environ.get('BLOB_BASE_GOEKOS_PROCUREMENT_DASHBOARD_BELIV')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file = f'{in_container}/{path}{actual_date}/procurement_dashboard.xls'
    log = GlobalLog('Procurement Dashboard', 'Big Easy', dl_connection, log_container, log_file, 'zona-procesados', 'Big Easy')
    
    clean_process = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Big Easy', ignore=False)
    clean_process.extractFile(path_file)
    clean_process.processData()
    log.info('Fin de Procesamiento Big Easy', ignore=False)

# COMMAND ----------

transformData()
