import logging
import os
import azure.functions as func

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient

from CleanProcessTradePlanningToolUSA.ProcessData import CleanProcess

def get_logger_debug():
    logger = logging.getLogger('Extracción Sharepoint')
    
    logger.setLevel(logging.INFO)
    
    return logger

GLOBALLOG = get_logger_debug()

class Settings():
    ACTUAL_DATE = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    PATH = os.environ.get('BLOB_BASE_TRADE_PLANNING_TOOL_USA') + ACTUAL_DATE + "/" 
    DL_CONNECTION = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
    IN_CONTAINER = os.environ.get('IN_CONTAINER')
    OUT_CONTAINER = os.environ.get('OUT_CONTAINER')
    
class ProcessDataClass():
    def __init__(self):
        self.path = Settings.PATH
        self.dl_connection = Settings.DL_CONNECTION
        self.in_container = Settings.IN_CONTAINER
        self.out_container = Settings.OUT_CONTAINER
        self.actual_date = Settings.ACTUAL_DATE
        
    def valuesValidation(self):
        if not self.path:
            GLOBALLOG.error('Error hace falta valor de propiedad path')
            return False
        if not self.dl_connection:
            GLOBALLOG.error('Error hace falta valor de propiedad dl_connection')
            return False
        if not self.in_container:
            GLOBALLOG.error('Error hace falta valor de propiedad container de entrada')
            return False
        if not self.out_container:
            GLOBALLOG.error('Error hace falta valor de propiedad container de salida')
            return False
        if not self.actual_date:
            GLOBALLOG.error('Error hace falta valor de propiedad fecha actual')
            return False
        return True
            
    def transformData(self, path_file):
        validation = self.valuesValidation()
        if not validation:
            return
        
        # Creacion de la clase encargada del procesamiento de la informacion
        clean_process = CleanProcess(self.path, self.dl_connection, self.in_container, self.out_container, self.actual_date, GLOBALLOG)
        
        clean_process.extractFileSharepoint(path_file)
        clean_process.processDayVolume()
        clean_process.processProduct()
        clean_process.processCustomer()
        clean_process.processDealPlan()
        clean_process.processVolumePlanning()
        
        
def main(myblob: func.InputStream):
    GLOBALLOG.info(f'Inicio de Función CleanProcess {myblob.name}')
    runCleanProcess = ProcessDataClass()
    runCleanProcess.transformData(myblob.name)
    GLOBALLOG.info(f'Fin de Función Sharepoint {myblob.name}')
