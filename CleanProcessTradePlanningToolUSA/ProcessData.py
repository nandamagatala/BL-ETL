import openpyxl
import pandas as pd
import sys
import io

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient

class CleanProcess():
    def __init__(self, path, connection_string, in_container, out_container, actual_date, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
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
    
    def processDayVolume(self):
        try:
            df = pd.read_excel(self.file, sheet_name=8, names=['planning_customer','sku','product_group','month','product_cases','day','days_in_month','daily_volume_cases','units_cases','daily_volume_units','refresh_time_stamp'])
            
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            df_str = df.to_string()
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'day_volume/' + str(date.today().year) + '/8/10/' + 'DayVolume' + '.csv'))
            blob_client.upload_blob(df_str, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Day Volume', optExcInfo = sys.exc_info())
        
    def processProduct(self):
        try:
            df = pd.read_excel(self.file, sheet_name=4, usecols='A,B,C,D,E,F,G,H,I,P:Q', skipfooter=1, names=['company','brand','product_group','product','oz_unit','unit_case','gallons_case','case_price','cogs','hierarchy_check','unique_account_check'])
            df = df.dropna(how='all')
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            df = df.drop(labels=0, axis=0)
            
            df_str = df.to_string()
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'product/' + str(date.today().year) + '/8/10/' + + 'Product' + '.csv'))
            blob_client.upload_blob(df_str, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Product', optExcInfo = sys.exc_info())
    
    def processCustomer(self):
        try:
            df = pd.read_excel(self.file, sheet_name=3, usecols='A,B,C,D,E,H,I', skipfooter=1, names=['parent_acount','account','region','channel','manager','hierarchy_check','unique_account_check'])
            df = df.dropna(how='all')
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            df = df.drop(labels=0, axis=0)
            
            df_str = df.to_string()
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'customer/' + str(date.today().year) + '/8/10/' + + 'Customer' + '.csv'))
            blob_client.upload_blob(df_str, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Customer', optExcInfo = sys.exc_info())
    
    def processDealPlan(self):
        try:
            df = pd.read_excel(self.file, sheet_name=2, skipfooter=1, names=['contract_id_no','contract_line_id_no','contract_description','status','submitted_by','approved_by','start_date','end_date','duration_weeks','planning_customer','product_group','deal_type','offer_method','payment','allowance','cases','units','lift','spend','comments','aproval_comments','promo_offer','contract_reference'])
            df = df.dropna(how='all')
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            df = df.drop(labels=0, axis=0)
            
            df_str = df.to_string()
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'deal_plan/' + str(date.today().year) + '/8/10/' + + 'DealPlan' + '.csv'))
            blob_client.upload_blob(df_str, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Deal Plan', optExcInfo = sys.exc_info())
        
    def processVolumePlanning(self):
        try:
            df = pd.read_excel(self.file, sheet_name=1, usecols='A,B,D:AB', header=1, skipfooter=1, names=['account ','sku','check','jan_22','feb_22','mar_22','apr_22','may_22','jun_22','jul_22','aug_22','sep_22','oct_22','nov_22','dec_22','jan_23','feb_23','mar_23','apr_23','may_23','jun_23','jul_23','aug_23','sep_23','oct_23','nov_23','dec_23'])
            df = df.dropna(how='all')
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            df_str = df.to_string()
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'volume_planning/' + str(date.today().year) + '/8/10/' + + 'VolumePlanning' + '.csv'))
            blob_client.upload_blob(df_str, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Volume Planning', optExcInfo = sys.exc_info())