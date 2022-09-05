import os
import io
import azure.functions as func

from datetime import date

from .ProcessData import CleanProcess
from .GetDictionaries import GetDictionary
from .GlobalLog import GlobalLog

class ProcessDataClass():
    def __init__(self):
        ACTUAL_DATE = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
        
        self.path = os.environ.get('BLOB_BASE_KASIM') 
        self.dl_connection = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
        self.in_container = os.environ.get('IN_CONTAINER')
        self.out_container = os.environ.get('OUT_CONTAINER')
        
        self.url = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
        self.client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
        self.client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
        self.file_dictionary_url = os.environ.get('DICTIONARY_URL_SHAREPOINT_DASHBOARD_USA')
        self.file_aop_fcst_url = os.environ.get('AOP_FCST_URL_SHAREPOINT_DASHBOARD_USA')
        self.actual_date = ACTUAL_DATE
        self.log = GlobalLog('Kasim.xlsx', self.actual_date, 'Kasim')

    def valuesValidation(self):
        if not self.path:
            self.log.error('Error hace falta valor de propiedad path', exit=False)
        if not self.dl_connection:
            self.log.error('Error hace falta valor de propiedad dl_connection', exit=False)
        if not self.in_container:
            self.log.error('Error hace falta valor de propiedad container de entrada', exit=False)
        if not self.out_container:
            self.log.error('Error hace falta valor de propiedad container de salida', exit=False)
        if not self.actual_date:
            self.log.error('Error hace falta valor de propiedad fecha actual', exit=False)
        return True
    
    def get_file_sharepoint(self, file_url, file_name):
        get_dictionary = GetDictionary(self.url, self.client_id, self.client_secret, file_url, file_name, self.log)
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
        
    
    def transformData(self, path_file):
        validation = self.valuesValidation()
        if not validation:
            return

        data_dictionary = self.get_file_sharepoint(self.file_dictionary_url, 'Diccionario.xlsx')
        data_aop_fcst = self.get_file_sharepoint(self.file_aop_fcst_url, 'AOP_FCST.xlsx')
        
        process_data = CleanProcess(self.path, self.dl_connection, self.in_container, self.out_container, self.actual_date, data_dictionary, data_aop_fcst, self.log)
        process_data.extractFileSharepoint(path_file)
        process_data.processDataKasim()
        process_data.processDictionary()
        process_data.processAOP()
        process_data.processFCST()
        
def main(myblob: func.InputStream):
    runCleanProcess = ProcessDataClass()
    runCleanProcess.log.info(f'Inicio de Función CleanProcess {myblob.name}', ignore=False)
    runCleanProcess.transformData(myblob.name)
    runCleanProcess.log.info(f'Fin de Función Sharepoint {myblob.name}', ignore=False)
