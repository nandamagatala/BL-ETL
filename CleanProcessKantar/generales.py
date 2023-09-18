from azure.storage.blob import BlobServiceClient
from datetime import datetime, timedelta
import pandas as pd
import logging
import time
import sys
import io

def nombresDeHojas(tabs):
    if 'diccionario' in str(tabs[0]).lower():
        indice_diccionario = tabs[0]
        if 'base' in str(tabs[1]).lower():
            indice_base = tabs[1]
            indice_definition=tabs[2]
        else:
            indice_definition=tabs[1]
            indice_base = tabs[2]
    elif ('base' in str(tabs[0]).lower()) or ('nabs' in str(tabs[0]).lower()):
        indice_base = tabs[0]
        if 'diccionario' in str(tabs[1]).lower():
            indice_diccionario = tabs[1]
            indice_definition=tabs[2]
        else:
            indice_diccionario = tabs[2]
            indice_definition=tabs[1]
    elif 'variable' in str(tabs[0]).lower():
        indice_definition=tabs[0]
        if 'diccionario' in str(tabs[1]).lower():
            indice_diccionario = tabs[1]
            indice_base=tabs[2]
        else:
            indice_diccionario = tabs[2]
            indice_base=tabs[1]
    return indice_definition,indice_diccionario,indice_base

class AzureConnection:
    def __init__(self, STORAGE_DLBELIVDATA_CONNECTION):
        self.STORAGE_DLBELIVDATA_CONNECTION = STORAGE_DLBELIVDATA_CONNECTION


    def connect(self):
        self.blob_service_client=BlobServiceClient.from_connection_string(self.STORAGE_DLBELIVDATA_CONNECTION)


    def upload_dataframe(self,file_name,dataframe,basePath,container_zone):
        pathInsert=f"{basePath}{file_name}.parquet"
        output = dataframe.to_parquet(index=False)
        blob_client = self.blob_service_client.get_blob_client(container=container_zone, blob=pathInsert)
        blob_client.upload_blob(output, overwrite=True, connection_timeout=18000)


    def days_loader(self,days,historical):
        if days == -1:
            return ['']
        days_before = datetime.today() - timedelta(days=days)
        date_list = [days_before + timedelta(days=x+1) for x in range(0, (datetime.today() - days_before).days)]
        date_str = [x.strftime("%Y/%m/%d/") for x in date_list]
        if historical:
            date_str.append('historico/')
        return date_str


    def lista_blobs(self,container,basePath,extension):
        container_client=self.blob_service_client.get_container_client(container)
        blob_list = container_client.list_blobs(name_starts_with=basePath)
        files = [blob.name for blob in blob_list if blob.name.endswith(extension)]
        return files


    def blobs_from(self,dias=30,container=None,basePath=None,extension='csv',historical=False):
        list_days=self.days_loader(dias,historical)
        list_path=[basePath+day for day in list_days]
        files=[]
        for path in list_path:
            files.extend(self.lista_blobs(container,path,extension))
        return files


    def download_file_to_dataframe(self,container,path,spark=None,sheet_name=None):
        try:
            tipo=str(path.split('.')[-1]).lower()
            if tipo == 'parquet' and spark is not None:
                dataF = spark.read.format('parquet').option("inferSchema","false").load(container+'/'+path)
                return dataF
            else:
                file_client = self.blob_service_client.get_blob_client(container=container, blob=path)
                with io.BytesIO() as f:
                    downloader =file_client.download_blob()
                    b=downloader.readinto(f)
                    if tipo == 'excel' or tipo == 'xlsx' or tipo == 'xls':
                        if sheet_name == None:
                            tabs = pd.ExcelFile(f).sheet_names
                            indice_definition,indice_diccionario,indice_base = nombresDeHojas(tabs)
                            sheet_definition=pd.read_excel(f,sheet_name=indice_definition).astype(str)
                            sheet_dictionary=pd.read_excel(f,sheet_name=indice_diccionario).astype(str)
                            sheet_base_o=pd.read_excel(f,sheet_name=indice_base)
                            return sheet_definition,sheet_dictionary,sheet_base_o
                        else:
                            dataF=pd.read_excel(f,sheet_name=sheet_name).astype(str)
                    if tipo == 'csv':
                        csv=f.getvalue().decode('utf-8')
                        dataF=pd.read_csv(io.StringIO(csv),escapechar='\n', encoding='utf-8')
                    if tipo == 'parquet':
                        dataF=pd.read_parquet(f)
                        #dataF=spark.read.parquet(f)
            return dataF
        except Exception as e:
            print('Error de Exception: '+str(e))
        return None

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