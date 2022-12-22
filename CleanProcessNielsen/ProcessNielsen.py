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
    def __init__(self):
        self.path = 'nielsen/'
        self.dl_connection = 'DefaultEndpointsProtocol=https;AccountName=dlbelivdataprod;AccountKey=RvATTFM6WOKosdVRYx6750rySSj/zbsCKnyPULftDECHzO+WLofKo8Dez8tN0BOXLlzqliSEUBhR+AStIW7Rwg==;EndpointSuffix=core.windows.net'
        self.raw_container = 'zona-crudos'
        self.process_container = 'zona-procesados'
        self.result_container = 'zona-resultados'
        self.log_container = 'logs'
        self.log_file = 'log_'
        self.actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
        self.path_files = [
            self.raw_container + '/' + self.path + '/beliv_centro_america/aguas/dim/' + self.actual_date + '/',
            self.raw_container + '/' + self.path + '/beliv_centro_america/aguas/fact_data/' + self.actual_date + '/',
            self.raw_container + '/' + self.path + '/beliv_centro_america/aguas/fct/' + self.actual_date + '/',
            self.raw_container + '/' + self.path + '/beliv_centro_america/aguas/mkt/' + self.actual_date + '/',
            self.raw_container + '/' + self.path + '/beliv_centro_america/aguas/per/' + self.actual_date + '/',
            self.raw_container + '/' + self.path + '/beliv_centro_america/aguas/prod/' + self.actual_date + '/',

            self.raw_container + '/' + self.path + '/beliv_centro_america/jugos_nectares/dim/' + self.actual_date + '/',
            self.raw_container + '/' + self.path + '/beliv_centro_america/jugos_nectares/fact_data/' + self.actual_date + '/',
            self.raw_container + '/' + self.path + '/beliv_centro_america/jugos_nectares/fct/' + self.actual_date + '/',
            self.raw_container + '/' + self.path + '/beliv_centro_america/jugos_nectares/mkt/' + self.actual_date + '/',
            self.raw_container + '/' + self.path + '/beliv_centro_america/jugos_nectares/per/' + self.actual_date + '/',
            self.raw_container + '/' + self.path + '/beliv_centro_america/jugos_nectares/prod/' + self.actual_date + '/',
            ]