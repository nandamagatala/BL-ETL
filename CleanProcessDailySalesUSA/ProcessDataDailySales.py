import pandas as pd
import pyarrow as pa
import io
import os
import sys
import time
import logging

from datetime import date, datetime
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
            print(path_file)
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
            df = pd.read_excel(self.file, sheet_name="Base Data", usecols='A:Q', names=['dates','customer','business_unit','business_segment','brand','product_brand','product_family','pack_group','division','channel','national_group','group_to','cases','draft_posted','shipped_order','upc','gtin'])
            print(df.head())
            df = df.astype({'dates': 'datetime64'})
            df.sort_values(by=['dates'])
            df = df[(df['dates'].dt.year == date.today().year) & (df['dates'].dt.month==date.today().month)]
            df = df.astype({'business_segment': 'string'})
            df = df.astype({'product_family': 'string'})
            df = df.astype({'pack_group': 'string'})
            df = df.astype({'product_brand': 'string'})
            df = df.astype({'shipped_order': 'string'})
            df = df.astype({'upc': 'string'})
            df = df.astype({'gtin': 'string'})
            df = df.astype({'division': 'string'})
            df = df.astype({'channel': 'string'})
            df = df.astype({'national_group': 'string'})
            df = df.astype({'group_to': 'string'})
            df = df.astype({'draft_posted': 'string'})
            df = df.astype({'customer': 'string'})
            df = df.astype({'business_unit': 'string'})
            df = df.astype({'brand': 'string'})
            df = df.reset_index(drop=True)
                               
            df['year'] = [pd.to_datetime(x).year for x in list(df['dates'])]
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df = df.astype({'year': 'int64'})

            print(df.dtypes)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            # Process to save data in zona-procesados
            
            df_parquet = df.to_parquet(index=False)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'daily_sales/' + str(date.today().year) +'/' + 'DailySales_' + str(date.today().month) + '.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Daily Sales', optExcInfo = sys.exc_info())
        
    def processProductAttributes(self):
        try:
            df = pd.read_excel(self.file, sheet_name="Prorduct - Attributes", names=['product','sku_description','brand','vendor','category','product_segment_group','format','product_group','unit','packaging','individual_selling_unit_size','unit_of_measure','no_of_selling_units_per_case','gallons_per_case','description','item_flavor','upc_12','gtin','case_price_effective','unit_price_effective','cogs']) 
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            
            df = df.drop(labels=0, axis=0)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            
            # Process to save data in zona-procesados
            
            df_parquet = df.to_parquet(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'product_attributes/' + str(date.today().year) + "/" + 'ProductAttributes' + '.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
              
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Product Attributes', optExcInfo = sys.exc_info())
        
        
    def processAOPFCST(self):
        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            
            # Process to save data from AOP - FCST Cases (zona-procesados)
            
            df_cases = pd.read_excel(self.file, sheet_name="AOP-FCST Cases 23", header=22, usecols='Q:AD', skipfooter=27, names=['pack_group','january','february','march','april','may','june','july','august','september','october','november','december','total'])
            df_cases['ingest_date'] = pd.to_datetime(self.actual_date)
            df_cases = df_cases.astype({'january': 'float'})
            df_parquet = df_cases.to_parquet(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'aop_fcst_cases/' + str(date.today().year) + "/" + 'AOP_FCST_Cases' + '.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            
            # Process to save data from AOP - FCST GS USD (zona-procesados)
            
            df_gs_usd = pd.read_excel(self.file, sheet_name="AOP-FCST GS$", header=19, usecols='Q:AE', skipfooter=12, names=['pack_group','gs_usd_per_case','january','february','march','april','may','june','july','august','september','october','november','december','total'])
            df_gs_usd['ingest_date'] = pd.to_datetime(self.actual_date)
            #print(df_gs_usd)
            df_parquet = df_gs_usd.to_parquet(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'aop_fcst_usd/' + str(date.today().year) + "/" + 'AOP_FCST_GS_USD' + '.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            
            self.processFusionAOPFCST(df_cases, df_gs_usd)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla AOPFCSTCases', optExcInfo = sys.exc_info())
    
    def processFusionAOPFCST(self, df_cases_, df_gs_usd):
        df_cases = df_cases_
        df_cases = df_cases.drop(['total', 'ingest_date'], axis=1)
        df_cases.drop(df_cases.tail(1).index,inplace=True)
        df_cases = df_cases.melt(id_vars=['pack_group'], var_name = 'date', value_name = 'cases')
        df_cases['date'] = pd.to_datetime(df_cases['date'] + '/' + str(date.today().year), format='%B/%Y')

        df_usd = df_gs_usd
        df_usd = df_usd.drop(['gs_usd_per_case','total', 'ingest_date'], axis=1)
        df_usd = df_usd.melt(id_vars=['pack_group'], var_name = 'date', value_name = 'usd')
        df_usd['date'] = pd.to_datetime(df_usd['date'] + '/' + str(date.today().year), format='%B/%Y')

        df_fusion = pd.merge(df_cases, df_usd, how='outer', on=['pack_group', 'date'])
        df_fusion['ingest_date'] = pd.to_datetime(self.actual_date)
        
        df_parquet = df_fusion.to_parquet(index=False)
        
        blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
        
        blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'aop_fcst/' + str(date.today().year) + "/" + 'AOP_FCST' + '.parquet'))
        blob_client.upload_blob(df_parquet, overwrite=True)
                
def transformData():
        path = os.environ.get('BLOB_BASE_DAILY_SALES_USA')
        dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
        in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
        out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
        log_container = os.environ.get('LOG_CONTAINER')
        log_file = os.environ.get('LOG_FILE')
        
        actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
        path_file =   in_container + '/' + path + str(date.today().year) + '/' + str(date.today().month) + '/Product_attributes.xlsm'
        log = GlobalLog(path_file, actual_date, 'Daily Sales', dl_connection, log_container, log_file)
           
        process_data = CleanProcess(path, dl_connection, in_container, out_container, actual_date, log)
        process_data.extractFileSharepoint(path_file)
        process_data.processDailySales()
        process_data.processProductAttributes()
        process_data.processAOPFCST()
        
transformData()