from azure.storage.blob import BlobServiceClient
import time
import pandas as pd
import logging
import sys

class GlobalLog:
    def __init__(self,STORAGE_DLBELIVDATA_CONNECTION=None,LOG_CONTAINER=None,LOG_FILE=None, filename=None, actual_date=None, fuente=None):
        self.filename = filename
        self.log = self.get_logger_debug(fuente)

        self.STORAGE_DLBELIVDATA_CONNECTION  =STORAGE_DLBELIVDATA_CONNECTION
        self.log_container  =LOG_CONTAINER
        self.log_file       =LOG_FILE + str(int(time.time())) + ".csv"

        self.path = actual_date + "/" + self.log_file
        blob_service_client = BlobServiceClient.from_connection_string(self.STORAGE_DLBELIVDATA_CONNECTION)
        print(self.path)
        self.blob_client = blob_service_client.get_blob_client(container=self.log_container, blob=self.path)
        self.df = pd.DataFrame(columns=['timestamp', 'zona', 'origen', 'fuente', 'tipo', 'archivo', 'codigo_fuente', 'linea', 'excepcion', 'mensaje', 'contenido'])
        self.fuente = fuente

    def get_logger_debug(self, msg):
        logger = logging.getLogger(msg)
        logger.setLevel(logging.INFO)
        return logger

    def add_log(self,msg, exit, tipo, optExcInfo = None,zona_destino=None,origen=None):
        filename = None
        line_number = None
        exception_type = None
        exception_object = None
        exception_traceback = None
        if optExcInfo:
            exception_type, exception_object, exception_traceback = sys.exc_info()
            #filename = exception_traceback.tb_frame.f_code.co_filename
            #line_number = exception_traceback.tb_lineno
        self.df = pd.concat([self.df, pd.DataFrame({
                "timestamp":[str(int(time.time()))],
                "zona": [zona_destino],
                "origen": [origen],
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

    def error(self, msg, ignore=False, exit=True, optExcInfo=None,zona_destino=None,origen=None):
        self.log.error(msg)
        if ignore:
            return
        self.add_log(msg, exit, "error", optExcInfo,zona_destino=zona_destino,origen=origen)

    def info(self, msg, ignore=True, optExcInfo=None,zonaDestino=None,origen=None):
        self.log.info(msg)
        if ignore:
            return
        self.add_log(msg, False, "info", optExcInfo,zona_destino=zonaDestino,origen=origen)