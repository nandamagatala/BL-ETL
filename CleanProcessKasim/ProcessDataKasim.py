import pandas as pd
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
    def __init__(self, path, connection_string, in_container, out_container, result_container, actual_date, data_dictionary, data_aop_fcst, globallog):
        self.path = path
        self.dl_connection = connection_string
        self.in_container = in_container
        self.out_container = out_container
        self.result_container = result_container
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
            
            df_csv = df_trend.to_csv(index=False)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'kasim/' + str(date.today().year) + '/9/1' + '/' + 'Kasim.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Kasim', optExcInfo = sys.exc_info())
        
    def processDictionary(self):
        try:
            df_dictionary = pd.read_excel(self.data_dictionary, sheet_name=1, usecols="A:F")
            
            df_csv = df_dictionary.to_csv(index=False)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'dictionary/' + str(date.today().year) + '/9/1' + '/' + 'Dictionary.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Dictionary', optExcInfo = sys.exc_info())
            
    def processAOP(self):
        try:
            df_aop = pd.read_excel(self.data_dictionary, sheet_name=0, names=['sku_description', 'jan','feb','mar','apr','may','jun','jul','aug','sep','oct','nov','dec'])
            
            df_csv = df_aop.to_csv(index=False)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'aop/' + str(date.today().year) + '/9/1' + '/' + 'AOP.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla AOP', optExcInfo = sys.exc_info())
        
    def processFCST(self):
        try:
            df_fcst = pd.read_excel(self.data_aop_fcst, sheet_name=1, names=['sku_description', 'jan','feb','mar','apr','may','jun','jul','aug','sep','oct','nov','dec'])
            
            df_csv = df_fcst.to_csv(index=False)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path + 'fcst/' + str(date.today().year) + '/9/1' + '/' + 'FCST.csv'))
            blob_client.upload_blob(df_csv, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla FCST', optExcInfo = sys.exc_info())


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
            auth = AuthenticationContext(authority_url=self.url)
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
    path_file =  in_container + '/' + path + str(date.today().year) + '/' + str(date.today().month) + '/dlk-reporte_de_ventas_kasim.xlsx'
    log = GlobalLog(path_file, actual_date, 'Kasim', dl_connection, log_container, log_file)
    
    data_dictionary = get_file_sharepoint(url, client_id, client_secret, file_dictionary_url, 'Diccionario.xlsx', log)
    data_aop_fcst = get_file_sharepoint(url, client_id, client_secret, file_aop_fcst_url, 'AOP_FCST.xlsx', log)
    
    # Process to save data in zona-procesados
    
    process_data = CleanProcess(path, dl_connection, in_container, out_container, result_container, actual_date, data_dictionary, data_aop_fcst, log)
    process_data.extractFileSharepoint(path_file)
    process_data.processDataKasim()
    process_data.processDictionary()
    process_data.processAOP()
    process_data.processFCST()
    
    # Process to save data in zona-resultados
    print("ResultProcess")
    
transformData()