from azure.storage.blob import BlobServiceClient
from datetime import datetime, timedelta
import msoffcrypto
import pandas as pd
import logging
import fsspec
import time
import sys
import io

class AzureConnection:
    def __init__(self, STORAGE_DLBELIVDATA_CONNECTION):
        self.STORAGE_DLBELIVDATA_CONNECTION = STORAGE_DLBELIVDATA_CONNECTION

    def connect(self):
        self.blob_service_client=BlobServiceClient.from_connection_string(self.STORAGE_DLBELIVDATA_CONNECTION)

    def upload_dataframe(self,dataframe,filePath,container_zone):
        pathInsert=f"{filePath}.parquet"
        dataframe.to_parquet("memory://temp.parquet",index=False)
        with fsspec.open("memory://temp.parquet", 'rb') as file:
            output = file.read()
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

    def download_file_to_dataframe(self,container,path,spark=None,sheet_name=None,encoding="utf-8",password=None,sep=",",skiprows=0):
        try:
            tipo=str(path.split('.')[-1]).lower()
            if tipo == 'parquet' and spark is not None:
                dataF = spark.read.format('parquet').option("inferSchema","false").load(container+'/'+path)
                return dataF
            else:
                print("|-> Inicio de lectura del archivo")
                file_client = self.blob_service_client.get_blob_client(container=container, blob=path)
                with io.BytesIO() as f:
                    downloader =file_client.download_blob()
                    b=downloader.readinto(f)
                    if tipo == 'excel' or tipo == 'xlsx' or tipo == 'xls' or tipo == 'xlsm':
                        if password is not None:
                            try:
                                office_file = msoffcrypto.OfficeFile(f)
                                office_file.load_key(password=password)
                                office_file.decrypt(f)
                            except Exception as e:
                                print("    Error de desencriptacion:",e)
                        if sheet_name is None:
                            try:
                                dataF=pd.read_excel(f,engine='openpyxl',dtype=str)
                            except:
                                dataF=pd.read_excel(f,dtype=str)
                        else:
                            try:
                                sheet_names=pd.ExcelFile(f).sheet_names
                                for sheet in sheet_names:
                                    if sheet_name.lower() in sheet.lower():
                                        try:
                                            dataF=pd.read_excel(f,sheet_name=sheet,engine='openpyxl',dtype=str)
                                        except:
                                            dataF=pd.read_excel(f,sheet_name=sheet,dtype=str)
                            except Exception as e:
                                print(">>>>>  Entrando a la exception!  <<<<<<")
                                dataF=pd.read_excel(f,dtype=str)
                    if tipo == 'csv':
                        try:
                            csv=f.getvalue().decode(encoding)
                            dataF=pd.read_csv(io.StringIO(csv),escapechar='\n', encoding=encoding,sep=sep,skiprows=skiprows)
                        except:
                            csv=f.getvalue().decode('utf-16')
                            dataF=pd.read_csv(io.StringIO(csv),escapechar='\n', encoding=encoding,sep='\t',skiprows=skiprows)
                    if tipo == 'parquet':
                        dataF=pd.read_parquet(f)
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
        # Transformar la fecha a formato yyyy/mm/dd
        month = actual_date.split("/")[1]
        day = actual_date.split("/")[2]
        if len(month) == 1:
            month = "0" + month
        if len(day) == 1:
            day = "0" + day
        actual_date = actual_date.split("/")[0] + "/" + month + "/" + day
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