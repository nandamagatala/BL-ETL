import pandas as pd
import io
import sys

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient

class CleanProcess():
    def __init__(self, path, connection_string, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ''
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
    
    def processDailySales(self):
        try:
            df = pd.read_excel('Product_attributes.xlsm', sheet_name=4, usecols='A:Q', names=['dates','customer','business_unit','business_segment','brand','product_brand','product_family','pack_group','division','channel','national_group','group_to','cases','draft_posted','shipped_order','upc','gtin'])
            df.sort_values(by=['dates'])
            df = df[df['dates']>=(str(date.today().year) + '-'  + str(date.today().month) + "-1")]
            df = df.reset_index(drop=True)
            
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df_str = df.to_string()
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'daily_sales/' + str(date.today().year) + '/'  + str(date.today().month) + "/1/" + 'DailySales' + '.csv'))
            blob_client.upload_blob(df_str, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Daily Sales', optExcInfo = sys.exc_info())
        
    def processProductAttributes(self):
        try:
            df = pd.read_excel(self.file, sheet_name=6, names=['product','material_number','brand','vendor','category','product_segment_group','format','product_group','unit','packaging','individual_selling_unit_size','unit_of_measure','no_of_selling_units_per_case','gallons_per_case','description','item_flavor','upc_12','gtin','case_price_effective','unit_price_effective','cogs'])
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            df = df.drop(labels=0, axis=0)
            
            df_str = df.to_string()
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'product_attributes/' + str(date.today().year) + "/8/10/" + 'ProductAttributes' + '.csv'))
            blob_client.upload_blob(df_str, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Product Attributes', optExcInfo = sys.exc_info())
        
        
    def processAOPFCSTCases(self):
        try:
            df = pd.read_excel(self.file, sheet_name=3, header=20, usecols='Q:AD', skipfooter=13, names=['pack_group','january','february','march','april','may','june','july','august','september','october','november','december','total'])
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            df_str = df.to_string()
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'aop_fcst_cases/' + str(date.today().year) + "/8/10/" + 'AOP_FCST_Cases' + '.csv'))
            blob_client.upload_blob(df_str, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla AOPFCSTCases', optExcInfo = sys.exc_info())
        
    def processAOPFCSTGS(self):
        try:
            df = pd.read_excel(self.file, sheet_name=5, header=19, usecols='Q:AE', skipfooter=12, names=['pack_group','gs_usd_per_case','january','february','march','april','may','june','july','august','september','october','november','december','total'])
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            df_str = df.to_string()
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'aop_fcst_usd/' + str(date.today().year) + "/8/10/" + 'AOP_FCST_GS_USD' + '.csv'))
            blob_client.upload_blob(df_str, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla AOPFCSTGS', optExcInfo = sys.exc_info())