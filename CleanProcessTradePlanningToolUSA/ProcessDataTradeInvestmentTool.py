import pandas as pd
import io
import os
import sys
import time
import logging

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient

class GlobalLog:

    def __init__(self, filename, actual_date, fuente, dl_connection, log_container, log_file):
        self.filename = filename
        self.log = self.get_logger_debug(f'Inicio de Función CleanProcess {filename}')
        self.dl_connection = dl_connection
        self.log_container = log_container
        self.log_file = log_file + str(int(time.time())) + ".csv"
        self.path = actual_date + "/" + self.log_file
        blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
        self.blob_client = blob_service_client.get_blob_client(container=self.log_container, blob=self.path)
        self.df = pd.DataFrame(columns=['timestamp', 'zona', 'origen', 'fuente', 'tipo', 'archivo', 'codigo_fuente', 'linea', 'excepcion', 'mensaje', 'contenido'])
        self.fuente = fuente

    def get_logger_debug(self, msg):
        logger = logging.getLogger(msg)
        
        logger.setLevel(logging.INFO)
        
        return logger

    def add_log(self, msg, exit, tipo, optExcInfo = None):
        filename = None
        line_number = None
        exception_type = None
        exception_object = None
        exception_traceback = None
        if optExcInfo:
            exception_type, exception_object, exception_traceback = sys.exc_info()
            filename = exception_traceback.tb_frame.f_code.co_filename
            line_number = exception_traceback.tb_lineno
        self.df = pd.concat([self.df, pd.DataFrame({
                "timestamp":[str(int(time.time()))],
                "zona": ["zona-procesados"],
                "origen": ["Sharepoint"],
                "fuente":[self.fuente],
                "tipo":[tipo],
                "archivo":[self.filename if self.filename else "N/A"],
                "codigo_fuente": [filename if filename else "N/A"],
                "linea":[line_number if line_number else "N/A"],
                "excepcion": [exception_type.__name__ if exception_type else "N/A"],
                "mensaje": [msg],
                "contenido":[str(exception_object)[:200] if exception_object else "N/A"],
            })], ignore_index=True)
        self.blob_client.upload_blob(self.df.to_csv(sep="|", header=True, index=False, encoding = 'utf-8'), overwrite=True)
        if exit:
            sys.exit()

    def error(self, msg, ignore=False, exit=True, optExcInfo=None):
        self.log.error(msg)
        if ignore:
            return
        self.add_log(msg, exit, "error", optExcInfo)
    
    def info(self, msg, ignore=True, optExcInfo=None):
        self.log.info(msg)
        if ignore:
            return
        self.add_log(msg, False, "info", optExcInfo)
        
class CleanProcess():
    def __init__(self, path, connection_string, in_container, out_container, result_container, actual_date, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.result_container = result_container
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
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
        
            # Process to save data in zona-procesados
            print(df)
            df_csv = df.to_csv(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'day_volume/' + str(date.today().year) + '/8/10/' + 'DayVolume' + '.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
            
            # Process to save data in zona-resultados
            
            df_csv = df.to_csv(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.result_container, blob=(self.path + 'day_volume/' + str(date.today().year) + '/8/10/' + 'DayVolume' + '.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Day Volume', optExcInfo = sys.exc_info())
        
    def processProduct(self):
        try:
            df = pd.read_excel(self.file, sheet_name=4, usecols='A,B,C,D,E,F,G,H,I,P:Q', skipfooter=1, names=['company','brand','product_group','product','oz_unit','unit_case','gallons_case','case_price','cogs','hierarchy_check','unique_account_check'])
            df = df.dropna(how='all')
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            df = df.drop(labels=0, axis=0)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            
            # Process to save data in zona-procesados
            
            df_csv = df.to_csv(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'product/' + str(date.today().year) + '/8/10/' + + 'Product' + '.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
            
            # Process to save data in zona-resultados
            
            df_csv = df.to_csv(index=False)
            blob_client = blob_service_client.get_blob_client(container=self.result_container, blob=(self.path + 'product/' + str(date.today().year) + '/8/10/' + + 'Product' + '.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Product', optExcInfo = sys.exc_info())
    
    def processCustomer(self):
        try:
            df = pd.read_excel(self.file, sheet_name=3, usecols='A,B,C,D,E,H,I', skipfooter=1, names=['parent_acount','account','region','channel','manager','hierarchy_check','unique_account_check'])
            df = df.dropna(how='all')
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            df = df.drop(labels=0, axis=0)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            
            # Process to save data in zona-procesados
            
            df_csv = df.to_csv(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'customer/' + str(date.today().year) + '/8/10/' + + 'Customer' + '.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
            
            # Process to save data in zona-resultados
            
            df_csv = df.to_csv(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.result_container, blob=(self.path + 'customer/' + str(date.today().year) + '/8/10/' + + 'Customer' + '.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Customer', optExcInfo = sys.exc_info())
    
    def processDealPlan(self):
        try:
            df = pd.read_excel(self.file, sheet_name=2, skipfooter=1, names=['contract_id_no','contract_line_id_no','contract_description','status','submitted_by','approved_by','start_date','end_date','duration_weeks','planning_customer','product_group','deal_type','offer_method','payment','allowance','cases','units','lift','spend','comments','aproval_comments','promo_offer','contract_reference'])
            df = df.dropna(how='all')
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            df = df.drop(labels=0, axis=0)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            
            # Process to save data in zona-procesados
            
            df_csv = df.to_csv(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'deal_plan/' + str(date.today().year) + '/8/10/' + + 'DealPlan' + '.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
            
            # Process to save data in zona-resultados
            
            df_csv = df.to_csv(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.result_container, blob=(self.path + 'deal_plan/' + str(date.today().year) + '/8/10/' + + 'DealPlan' + '.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Deal Plan', optExcInfo = sys.exc_info())
        
    def processVolumePlanning(self):
        try:
            df = pd.read_excel(self.file, sheet_name=1, usecols='A,B,D:AB', header=1, skipfooter=1, names=['account ','sku','check','jan_22','feb_22','mar_22','apr_22','may_22','jun_22','jul_22','aug_22','sep_22','oct_22','nov_22','dec_22','jan_23','feb_23','mar_23','apr_23','may_23','jun_23','jul_23','aug_23','sep_23','oct_23','nov_23','dec_23'])
            df = df.dropna(how='all')
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            
            # Process to save data in zona-procesados
            
            df_csv = df.to_csv(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'volume_planning/' + str(date.today().year) + '/8/10/' + + 'VolumePlanning' + '.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
            
            # Process to save data in zona-resultados
            
            df_csv = df.to_csv(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.result_container, blob=(self.path + 'volume_planning/' + str(date.today().year) + '/8/10/' + + 'VolumePlanning' + '.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Volume Planning', optExcInfo = sys.exc_info())
            
def transformData():
    path = os.environ.get('BLOB_BASE_TRADE_PLANNING_TOOL_USA') 
    dl_connection = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('IN_CONTAINER')
    out_container = os.environ.get('OUT_CONTAINER')
    result_container = os.environ.get('RESULT_CONTAINER')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file =  os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file =  in_container + '/' + path + str(date.today().year) + '/' + str(date.today().month) + '/Trade Investment Tool.xlsx'
    log = GlobalLog(path_file, actual_date, 'Trade Investment Tool', dl_connection, log_container, log_file)

    clean_process = CleanProcess(path, dl_connection, in_container, out_container, result_container, actual_date, log)
    
    clean_process.extractFileSharepoint(path_file)
    clean_process.processDayVolume()
    clean_process.processProduct()
    clean_process.processCustomer()
    clean_process.processDealPlan()
    clean_process.processVolumePlanning()
    
transformData()