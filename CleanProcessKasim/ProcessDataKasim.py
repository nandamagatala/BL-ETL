# Databricks notebook source
import pandas as pd
import numpy as np
import io
import os
import sys
import time
import logging

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File

# COMMAND ----------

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
                "origen": ["Correo"],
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

# COMMAND ----------

class GetDictionary():
    def __init__(self, url, client_id, client_secret, file_url, file_name, globallog):
        self.url = url
        self.client_id = client_id
        self.client_secret = client_secret
        self.file_url = file_url
        self.file_name = file_name
        self.GLOBALLOG = globallog
        
    def connectSharepoint(self):
        try:
            self.GLOBALLOG.info('Credenciales de sharepoint')
            auth = AuthenticationContext(self.url)
            auth.acquire_token_for_app(client_id=self.client_id, client_secret=self.client_secret)
            return auth
        except Exception as e:
            self.GLOBALLOG.error(f'Error credenciales de sharepoint', optExcInfo = sys.exc_info())

    def getFile(self, auth):
        try:
            self.GLOBALLOG.info(f'Obtener documento {self.file_name}')
            client = ClientContext(self.url, auth)
            data = File.open_binary(client, self.file_url)
            if data.status_code != 200:
                self.GLOBALLOG.error(f'Error no se encontró documento {self.file_name}', exit=False)
                return
            return data
        except Exception as e:
            self.GLOBALLOG.error(f'Error obtener documento de sharepoint', optExcInfo = sys.exc_info())

def get_file_sharepoint(url, client_id, client_secret, file_url, file_name, log):
    get_dictionary = GetDictionary(url, client_id, client_secret, file_url, file_name, log)
    auth = get_dictionary.connectSharepoint()
    if not auth:
        return
    data = get_dictionary.getFile(auth)
    if not data:
        return

    bytes_data = io.BytesIO()
    bytes_data.write(data.content)
    bytes_data.seek(0) #set file object to start

    return bytes_data
        

# COMMAND ----------

class CleanProcess():
    def __init__(self, path, connection_string, in_container, out_container, actual_date, data_dictionary, data_aop_fcst_hist, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.data_dictionary = data_dictionary
        self.data_aop_fcst_hist = data_aop_fcst_hist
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
            df_trend = pd.read_excel(self.file, sheet_name=0, usecols='D:Q', names=['sku','sku_description','january','february','march','april','may','june','july','august','september','october','november','december'])
            df_input = pd.read_excel(self.file, sheet_name=2, usecols='A:C', names=['month','days_elapsed','business_days'])
            
            df_trend['year'] = date.today().year
            df_trend['month'] = df_input['month'][0]
            df_trend['days_elapsed'] = df_input['days_elapsed'][0]
            df_trend['business_days'] = df_input['business_days'][0]
            
            df_trend = df_trend.dropna(subset=["sku"])
            df_trend['year'] = date.today().year
            df_trend = df_trend.reset_index(drop=True)
            
            return df_trend
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Kasim', optExcInfo = sys.exc_info())
        
    def processDictionary(self):
        try:
            df_dictionary = pd.read_excel(self.data_dictionary, sheet_name=1, usecols="A:J")
            
            return df_dictionary
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Dictionary', optExcInfo = sys.exc_info())
            
    def processHistorical(self):
        try:
            df_aux = pd.read_excel(self.data_aop_fcst_hist, None)
            keysList = list(df_aux.keys())
            
            df_hist = pd.DataFrame(columns=['sku_description','january','february','march','april','may','june','july','august','september','october','november','december'])
            for i in range(3,len(keysList)):
                df_aux = pd.read_excel(self.data_aop_fcst_hist, sheet_name=i, usecols="A:M", names=['sku_description','january','february','march','april','may','june','july','august','september','october','november','december'])
                df_aux['year'] = int(keysList[i])
                df_hist = pd.concat([df_hist, df_aux], ignore_index=True)
                
            return df_hist
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Dictionary', optExcInfo = sys.exc_info())
            
    def processAOP(self):
        try:
            df_aop = pd.read_excel(self.data_aop_fcst_hist, sheet_name=0, names=['sku_description', 'january','february','march','april','may','june','july','august','september','october','november','december'])
            df_aop['year'] = date.today().year
            return df_aop
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla AOP', optExcInfo = sys.exc_info())
        
    def processFCST1(self):
        try:
            df_fcst = pd.read_excel(self.data_aop_fcst_hist, sheet_name=1, names=['sku_description', 'january','february','march','april','may','june','july','august','september','october','november','december'])
            df_fcst['year'] = date.today().year
            
            return df_fcst
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla FCST', optExcInfo = sys.exc_info())
            
    def processFCST2(self):
        try:
            df_fcst = pd.read_excel(self.data_aop_fcst_hist, sheet_name=2, names=['sku_description', 'january','february','march','april','may','june','july','august','september','october','november','december'])
            df_fcst['year'] = date.today().year
            
            return df_fcst
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla FCST', optExcInfo = sys.exc_info())
    
    def divisionNumber(self, x, y):
        if y == 0:
            return 0
        return x/y
    
    def convesionStandardFormat(self, df_kasim):
        df_kasim['year2'] = [str(x).split('.')[0] for x in list(df_kasim['year'])]
        df_kasim = df_kasim.melt(id_vars=['external_sku', 'external_sku_description', 'internal_sku_description', 'internal_sku', 'size', 'flavor', 'package', 'brand', 'ml_per_unit', 'units_per_box', 'year', 'year2','month','days_elapsed','business_days'], var_name = 'sales_date', value_name = 'sales_units')
        df_kasim['sales_date'] = pd.to_datetime('01/' + df_kasim['sales_date'] + '/' + df_kasim['year2'], format='%d/%B/%Y')
        df_kasim['sales_cases'] = df_kasim.apply(lambda x: self.divisionNumber(x['sales_units'], x['units_per_box']), axis = 1) 
        df_kasim['distributor'] = "Kasim"
        df_kasim['client_code'] = ""
        df_kasim['client_name'] = ""
        df_kasim['channel'] = ""
        df_kasim['category'] = ""
        df_kasim['sales_cases_c'] = ""
        df_kasim['relation'] = ""
        df_kasim['sales'] = np.nan
        df_kasim['sales_cases_c'] = np.nan
        df_kasim['location'] = "USA"
        
        # Date of data processing
        df_kasim['report_date'] = pd.to_datetime(self.actual_date)
        # Reordering the dataframe columns
        df_kasim = df_kasim[['report_date','distributor','client_code','client_name','channel','category', 'external_sku', 'external_sku_description', 'internal_sku', 'internal_sku_description','location','brand', 'ml_per_unit', 'package', 'flavor', 'units_per_box', 'relation', 'sales', 'sales_units', 'sales_cases', 'sales_cases_c', 'sales_date', 'year']]
        df_kasim.to_excel('TestNoCBC.xlsx', index=False)
        return df_kasim
    
    def finalTable(self, data_kasim, dictionary, aop, fcst1, fcst2, historical):
        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            # Save the data of AOP Kasim
            df_parquet = aop.to_parquet(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'aop_kasim/' + str(date.today().year) + "/" + 'aop_kasim' + '.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            
            # Save the data of FCST1 Kasim
            df_parquet = fcst1.to_parquet(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'fcst1_kasim/' + str(date.today().year) + "/" + 'fcst1_kasim' + '.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            
            # Save the data of FCST2 Kasim
            df_parquet = fcst2.to_parquet(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'fcst2_kasim/' + str(date.today().year) + "/" + 'fcst1_kasim' + '.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            
            
            # Fusion between Kasim actual year with dictionary about Beliv structure
            df_fusion = data_kasim.merge(dictionary, how='left', left_on=['sku_description'], right_on=['SKU'])
            df_fusion = df_fusion.drop(['Codigo', 'SKU'], axis=1)
            
            # Processing the historical information
            historical[['month','days_elapsed','business_days']] = np.nan 
            
            historical = historical.merge(dictionary, how='left', left_on=['sku_description'], right_on=['SKU'])
            historical = historical.drop(['SKU'], axis=1)
            historical.rename(columns={'Codigo': 'sku'}, inplace=True)
            
            # Fusion between the previous fusion with historical data Kasim
            df_fusion = pd.concat([df_fusion, historical], ignore_index=True)
            
            df_fusion.rename(columns={'sku_description':'external_sku_description', 'sku':'external_sku', 'Trade Investment Tool':'internal_sku_description', 'SKU_Beliv':'internal_sku', 'Empaque':'package', 'Sabor':'flavor', 'Tamaño':'size'}, inplace=True)
            
            # Reordering the dataframe columns
            df_fusion = df_fusion[['external_sku','external_sku_description','internal_sku','internal_sku_description','size','flavor', 'package', 'brand','ml_per_unit','units_per_box','january','february','march','april','may','june','july','august','september','october','november','december','year','month','days_elapsed','business_days']]
            
            # Process to save data in zona-procesados
            
            df_nocbc_sales = self.convesionStandardFormat(df_fusion)
            
            df_parquet = df_fusion.to_parquet(index=False)
            df_nocbc_sales = df_nocbc_sales.to_parquet(index=False)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'kasim_view/' + str(date.today().year) + "/" + 'kasim' + '.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
            
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'kasim_table/' + str(date.today().year) + "/" + 'kasim' + '.parquet'))
            blob_client.upload_blob(df_nocbc_sales, overwrite=True)
            
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla final', optExcInfo = sys.exc_info())

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_KASIM') 
    dl_connection = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('IN_CONTAINER')
    out_container = os.environ.get('OUT_CONTAINER')
    result_container = os.environ.get('RESULT_CONTAINER')
    url = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
    client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
    client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
    file_dictionary_url = os.environ.get('DICTIONARY_URL_SHAREPOINT_DASHBOARD_USA')
    file_aop_fcst_url = os.environ.get('AOP_FCST_URL_SHAREPOINT_DASHBOARD_USA')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file =  os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file =  in_container + '/' + path + str(date.today().year) + '/' + date.today().strftime("%m") + '/' + '27' + '/dlk-reporte_de_ventas_kasim.xlsx'
    log = GlobalLog(path_file, actual_date, 'Kasim', dl_connection, log_container, log_file)
    print(path_file)
    data_dictionary = get_file_sharepoint(url, client_id, client_secret, file_dictionary_url, 'Diccionario.xlsx', log)
    data_aop_fcst_hist = get_file_sharepoint(url, client_id, client_secret, file_aop_fcst_url, 'AOP_FCST_HIST.xlsx', log)
    
    # Process to save data in zona-procesados
    log.info('Inicio del procesamiento en zona procesados de Kasim', ignore=False)
    process_data = CleanProcess(path, dl_connection, in_container, out_container, actual_date, data_dictionary, data_aop_fcst_hist, log)
    process_data.extractFileSharepoint(path_file)
    data_kasim = process_data.processDataKasim()
    dictionary = process_data.processDictionary()
    aop = process_data.processAOP()
    fcst1 = process_data.processFCST1()
    fcst2 = process_data.processFCST2()
    historical = process_data.processHistorical()
    process_data.finalTable(data_kasim, dictionary, aop, fcst1, fcst2, historical)
    log.info('Fin del procesamiento en zona procesados de Kasim', ignore=False)
    # Process to save data in zona-resultados
    print("ResultProcess")


# COMMAND ----------

transformData()
