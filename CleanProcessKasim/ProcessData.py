import openpyxl
import pandas as pd
import sys
import io

from azure.storage.blob import BlobClient, BlobServiceClient
from datetime import date

class CleanProcess():
    def __init__(self, path, connection_string, in_container, out_container, actual_date, data_dictionary, data_aop_fcst, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.data_dictionary = data_dictionary
        self.data_aop_fcst = data_aop_fcst
        self.file = ""
        self.globallog = globallog
    
    def extractFileSharepoint(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'),'')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name = self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(f'Error al obtener el documento del container zona-crudos', optExcInfo = sys.exc_info())
    
    def processDataKasim(self):
        try:
            # revisar los datos de la hoja extra
            df_trend = pd.read_excel(self.file, sheet_name=0, usecols='D:Q', names=['sku','sku_description','january','february','march','april','may','june','july','august','september','october','november','december'])
            df_input = pd.read_excel(self.file, sheet_name=2, usecols='A:C', names=['sku','sku_description','january','february','march','april','may','june','july','august','september','october','november','december'])
            df_trend = pd.concat([df_trend, df_input], axis=0)
            df_trend = df_trend.dropna(subset=["sku"])
            df_trend['ingest_date'] = pd.to_datetime(self.actual_date)
            df_str = df_trend.to_string()
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'kasim/' + str(date.today().year) + '/9/1' + '/' + 'Kasim.csv'))
            blob_client.upload_blob(df_str, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Kasim', optExcInfo = sys.exc_info())
        
    def processDictionary(self):
        try:
            df_dictionary = pd.read_excel(self.data_dictionary, sheet_name=1, usecols="A:F")
            df_str = df_dictionary.to_string()
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'dictionary/' + str(date.today().year) + '/9/1' + '/' + 'Dictionary.csv'))
            blob_client.upload_blob(df_str, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Dictionary', optExcInfo = sys.exc_info())
            
    def processAOP(self):
        try:
            df_aop = pd.read_excel(self.data_dictionary, sheet_name=0, names=['sku_description', 'jan','feb','mar','apr','may','jun','jul','aug','sep','oct','nov','dec'])
            df_str = df_aop.to_string()
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'aop/' + str(date.today().year) + '/9/1' + '/' + 'AOP.csv'))
            blob_client.upload_blob(df_str, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla AOP', optExcInfo = sys.exc_info())
        
    def processFCST(self):
        try:
            df_fcst = pd.read_excel(self.data_aop_fcst, sheet_name=1, names=['sku_description', 'jan','feb','mar','apr','may','jun','jul','aug','sep','oct','nov','dec'])
            df_str = df_fcst.to_string()
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'fcst/' + str(date.today().year) + '/9/1' + '/' + 'FCST.csv'))
            blob_client.upload_blob(df_str, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla FCST', optExcInfo = sys.exc_info())
