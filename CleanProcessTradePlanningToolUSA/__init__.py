import os
import azure.functions as func

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient

from CleanProcessTradePlanningToolUSA.ProcessData import CleanProcess
from CleanProcessTradePlanningToolUSA.GlobalLog import GlobalLog

class Settings():
    ACTUAL_DATE = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    PATH = os.environ.get('BLOB_BASE_TRADE_PLANNING_TOOL_USA') 
    DL_CONNECTION = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
    IN_CONTAINER = os.environ.get('IN_CONTAINER')
    OUT_CONTAINER = os.environ.get('OUT_CONTAINER')
    
class ProcessDataClass():
    def __init__(self, filename):
        self.path = Settings.PATH
        self.dl_connection = Settings.DL_CONNECTION
        self.in_container = Settings.IN_CONTAINER
        self.out_container = Settings.OUT_CONTAINER
        self.actual_date = Settings.ACTUAL_DATE
        self.log = GlobalLog(filename, self.actual_date, 'Trade Investment Tool')
        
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
            
    def transformData(self, path_file):
        validation = self.valuesValidation()
        if not validation:
            return
        
        # Creacion de la clase encargada del procesamiento de la informacion
        clean_process = CleanProcess(self.path, self.dl_connection, self.in_container, self.out_container, self.actual_date, self.log)
        
        clean_process.extractFileSharepoint(path_file)
        clean_process.processDayVolume()
        clean_process.processProduct()
        clean_process.processCustomer()
        clean_process.processDealPlan()
        clean_process.processVolumePlanning()
        
        
def main(myblob: func.InputStream):
    runCleanProcess = ProcessDataClass(myblob.name)
    runCleanProcess.log.info(f'Inicio de Función CleanProcess {myblob.name}', ignore=False)
    runCleanProcess.transformData(myblob.name)
    runCleanProcess.log.info(f'Fin de Función Sharepoint {myblob.name}', ignore=False)
