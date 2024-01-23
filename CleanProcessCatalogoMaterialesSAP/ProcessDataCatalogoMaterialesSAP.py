# Databricks notebook source
# MAGIC %pip install pandas==2.1.0
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pyarrow
# MAGIC %pip install Office365-REST-Python-Client

# COMMAND ----------

import pandas as pd
import io
import os
import sys
import time
import logging
import re

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File


# COMMAND ----------

sql = f'select lock_status_code, lock_status_description from beliv_prd.catalogs_private.lock_status;'
df_spark = spark.sql(sql)
df_lock_status = df_spark.toPandas()

# COMMAND ----------

class GlobalLog:

    def __init__(self, filename, actual_date, fuente, dl_connection, log_container, log_file):
        self.filename = filename
        self.log = self.get_logger_debug(
            f'Inicio de Función CleanProcess {filename}')
        self.dl_connection = dl_connection
        self.log_container = log_container
        self.log_file = log_file + str(int(time.time())) + ".csv"
        self.path = actual_date + "/" + self.log_file
        blob_service_client = BlobServiceClient.from_connection_string(
            self.dl_connection)
        self.blob_client = blob_service_client.get_blob_client(
            container=self.log_container, blob=self.path)
        self.df = pd.DataFrame(columns=['timestamp', 'zona', 'origen', 'fuente', 'tipo',
                               'archivo', 'codigo_fuente', 'linea', 'excepcion', 'mensaje', 'contenido'])
        self.fuente = fuente

    def get_logger_debug(self, msg):
        logger = logging.getLogger(msg)

        logger.setLevel(logging.INFO)

        return logger

    def add_log(self, msg, exit, tipo, optExcInfo=None):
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
            "timestamp": [str(int(time.time()))],
            "zona": ["zona-procesados"],
            "origen": ["Catálogo de materiales SAP"],
            "fuente":[self.fuente],
            "tipo":[tipo],
            "archivo":[self.filename if self.filename else "N/A"],
            "codigo_fuente": [filename if filename else "N/A"],
            "linea":[line_number if line_number else "N/A"],
            "excepcion": [exception_type.__name__ if exception_type else "N/A"],
            "mensaje": [msg],
            "contenido":[str(exception_object)[:200] if exception_object else "N/A"],
        })], ignore_index=True)
        self.blob_client.upload_blob(self.df.to_csv(
            sep="|", header=True, index=False, encoding='utf-8'), overwrite=True)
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
    def __init__(self, path_data, connection_string_apex, connection_string_data, in_container, out_container, actual_date, globallog):
        self.path_data = path_data
        self.dl_connection_apex = connection_string_apex
        self.dl_connection_data = connection_string_data
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog

    def extractFile(self, path_file, dl_connection):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=dl_connection, container_name=self.in_container,  blob_name=path_file)
            #print(path_file,dl_connection,self.in_container)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            return bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())

    def processData(self, file_mara, file_t023t, file_zmm_skus, file_brand_ext, file_content, file_zskus, file_makt, file_twewt, file_t179t, file_int_classification):
        global df_lock_status
        try:
            # Lectura de Parquets 
            df_mara = pd.read_parquet(file_mara)
            df_t023t = pd.read_parquet(file_t023t)
            df_zmm_skus = pd.read_parquet(file_zmm_skus)
            df_brand_ext = pd.read_parquet(file_brand_ext)
            df_content = pd.read_parquet(file_content)
            df_zskus = pd.read_parquet(file_zskus)
            df_makt = pd.read_parquet(file_makt)
            df_twewt = pd.read_parquet(file_twewt)
            df_t179t = pd.read_parquet(file_t179t)
            
            #Lectura de excel
            df_int_classification = pd.read_excel(file_int_classification, names=['Clasificación interna', 'Tipo de material', 'Denominacion'])
            
            # Filtrado de dataframes a idioma español
            df_t023t = self.languageFilter(df_t023t, 'MATKL')
            df_makt = self.languageFilter(df_makt, 'MATNR')
            df_twewt = self.languageFilter(df_twewt, 'EXTWG')
            df_t179t = self.languageFilter(df_t179t, 'PRODH')
            
            # Filtrado de campos necesarios para el catálogo
            df_mara = df_mara[['MATNR', 'MTART', 'MATKL', 'EXTWG', 'PRDHA', 'MEINS', 'NTGEW', 'GEWEI', 'VOLUM', 'VOLEH', 'ERSDA'
                               , 'LVORM', 'MSTAE'
                               ]]
            df_t023t = df_t023t[['MATKL', 'WGBEZ']]
            df_zmm_skus = df_zmm_skus[['COD_MAT', 'COD_EMPAQ', 'COD_SABOR', 'COD_SEG', 'COD_CATFRAN', 'COD_CATBELIV', 'COD_EXT', 'COD_VOLUMEN', 'COD_ADIC1', 'COD_COMBOS']]
            df_brand_ext = df_brand_ext[['COD_EXT', 'DES_EXT']]
            df_content = df_content[['COD_VOLUMEN', 'DES_VOLUMEN']]
            df_zskus = df_zskus[['MATNR', 'CONV_A_BOTELLAS']]
            df_makt = df_makt[['MATNR', 'MAKTX']]
            df_twewt = df_twewt[['EXTWG', 'EWBEZ']]
            df_t179t = df_t179t[['PRODH', 'VTEXT']]

            df_mara['LVORM'] = ["true" if str(item).lower() == "x" else "false" for item in list(df_mara['LVORM'])]
            
            # Traer los registros con la fecha máxima de ingreso(Eliminación de duplicados)
            df_makt = df_makt.drop_duplicates(subset=['MATNR'], keep='last')
            df_makt = df_makt.reset_index(drop=True)
            
            df_mara = df_mara.sort_values(by=['MATNR', 'ERSDA'])
            df_mara = df_mara.drop_duplicates(subset=['MATNR'], keep='last')
            df_mara = df_mara.reset_index(drop=True)
            # Creación de campo personalizado sobre la tabla MARA
            df_mara["MATNR_CUSTOM"]=[x[re.search("[^0]", x).start():] for x in df_mara["MATNR"]]
            
            # Join entre las tablas previamente trabajadas
            df_material_catalog = self.fusionTables(df_mara, df_t023t, df_zmm_skus, df_brand_ext, df_content, df_zskus, df_makt, df_twewt, df_t179t, df_int_classification) 
            # Ajuste de los nombres en las columnas
            df_material_catalog = self.columnsRename(df_material_catalog)

            df_material_catalog['lock_status_description'] = df_material_catalog['lock_status_code'].map(df_lock_status.set_index("lock_status_code")["lock_status_description"])
            
            # Columnas para partición y manejo de fechas
            df_material_catalog['ingest_date'] = pd.to_datetime(self.actual_date)
            df_material_catalog['year'] = pd.to_datetime(self.actual_date).year
            
            # Almacenamiento de información final
            self.saveCatalog(df_material_catalog)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo de materiales SAP', optExcInfo=sys.exc_info())

    def languageFilter(self, dataframe, key):
        try:
            dataframe['prioridad'] = [2 if i == 'S' else (1 if i == 'E' else 0) for i in dataframe['SPRAS']]
            
            dataframe = dataframe.sort_values(by=['prioridad'], ascending=False)
            
            dataframe = dataframe.drop_duplicates(subset=[key])
            
            del dataframe['prioridad']
            
            dataframe.reset_index(drop=True)
            return dataframe
        except Exception as e:
            self.globallog.error(
                f'Error al filtrar idioma en el catálogo de materiales SAP', optExcInfo=sys.exc_info())
    
    def fusionTables(self, df_mara, df_t023t, df_zmm_skus, df_brand_ext, df_content, df_zskus, df_makt, df_twewt, df_t179t, df_int_classification):
        try:
            df_fusion = df_mara.merge(df_zmm_skus, how='left', left_on=['MATNR'], right_on=['COD_MAT'])
            df_fusion = df_fusion.merge(df_int_classification, how='left', left_on=['MTART'], right_on=['Tipo de material'])
            df_fusion = df_fusion.merge(df_t023t, how='left', on='MATKL')
            df_fusion = df_fusion.merge(df_brand_ext, how='left', on='COD_EXT')
            df_fusion = df_fusion.merge(df_content, how='left', on='COD_VOLUMEN')
            df_fusion = df_fusion.merge(df_zskus, how='left', on='MATNR')
            df_fusion = df_fusion.merge(df_makt, how='left',  on='MATNR')
            df_fusion = df_fusion.merge(df_twewt, how='left', on='EXTWG')
            df_fusion = df_fusion.merge(df_t179t, how='left', left_on=['PRDHA'], right_on=['PRODH'])
            
            df_fusion = df_fusion[['MATNR', 'MATNR_CUSTOM', 'MAKTX', 'Clasificación interna', 'MTART', 'MATKL', 'WGBEZ', 'EXTWG','EWBEZ', 'PRDHA', 'VTEXT', 'MEINS', 'NTGEW', 'GEWEI', 'VOLUM', 'VOLEH', 'COD_ADIC1', 'COD_CATBELIV', 'COD_CATFRAN', 'COD_EXT', 'DES_EXT', 'COD_SABOR', 'COD_VOLUMEN', 'DES_VOLUMEN', 'COD_EMPAQ', 'COD_SEG', 'COD_COMBOS', 'CONV_A_BOTELLAS'
                                   ,'MSTAE','LVORM'
                                   ]]
            
            return df_fusion
        except Exception as e:
            self.globallog.error(
                f'Error al fusionar las tablas en el catálogo de materiales SAP', optExcInfo=sys.exc_info())
            
    def columnsRename(self, dataframe):
        try:
            columns = {
                "MATNR":"sku_code",
                "MATNR_CUSTOM":"sku_code_custom",
                "MAKTX":"sku_description",
                "Clasificación interna": "internal_classification",
                "MTART":"sku_category_code",
                "MATKL":"sku_subcategory_code",
                "WGBEZ":"sku_subcategory_description",
                "EXTWG":"sku_family_code",
                "EWBEZ":"sku_family_description",
                "PRDHA":"sku_subfamily_code",
                "VTEXT":"sku_subfamily_description",
                "MEINS":"sku_base_unit_measure",
                "NTGEW":"sku_net_weight",
                "GEWEI":"sku_weight_unit",
                "VOLUM":"sku_volumen",
                "VOLEH":"sku_volumen_unit",
                "COD_ADIC1":"sku_line_business_code",
                "COD_CATBELIV":"sku_category_group_code",
                "COD_CATFRAN":"sku_franchise_code",
                "COD_EXT":"sku_brand_extension_code",
                "DES_EXT":"sku_brand_extension_description",
                "COD_SABOR":"sku_flavor_code",
                "COD_VOLUMEN":"sku_quantity_code",
                "DES_VOLUMEN":"sku_quantity_description",
                "COD_EMPAQ":"sku_packaging_type_code",
                "COD_SEG":"sku_segment_code",
                "COD_COMBOS":"sku_combo_code",
                "CONV_A_BOTELLAS":"sku_conversion_bottles",
                "MSTAE":"lock_status_code",
                "LVORM":"deletion_flag",
            }
            
            dataframe = dataframe.rename(columns=columns)
            return dataframe
        except Exception as e:
            self.globallog.error(
                f'Error al cambiar nombres en columnas en el catálogo de materiales SAP', optExcInfo=sys.exc_info())
            
    def saveCatalog(self, dataframe):
        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            df_parquet = dataframe.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_MATERIALES_SAP.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al guardar el catálogo de materiales SAP', optExcInfo=sys.exc_info())
                

# COMMAND ----------

def transformData():
    # Variables de entorno para localización de origen de tablas
    path_origin_apex = os.environ.get('BLOB_BASE_APEX')
    
    path_makt_beliv = os.environ.get('BLOB_BASE_MAKT_BELIV')
    path_twewt_beliv = os.environ.get('BLOB_BASE_TWEWT_BELIV')
    path_t179t_beliv = os.environ.get('BLOB_BASE_T179T_BELIV')
    
    # Variable de entorno para localización del destino del catálogo
    path_data = os.environ.get('BLOB_BASE_CATALOGO_MATERIALES_SAP_BELIV')
    
    # Variables de entorno para almacenamiento de configuraciones
    dl_connection_apex = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVAPEX-CONNECTION')
    dl_connection_data = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    url = dbutils.secrets.get(scope='kvBelivDataProd', key='SHAREPOINT-BELIV-DATA-URL')
    client_id = dbutils.secrets.get(scope='kvBelivDataProd', key='SHAREPOINT-BELIV-DATA-CLIENT-ID')
    client_secret = dbutils.secrets.get(scope='kvBelivDataProd', key='SHAREPOINT-BELIV-DATA-CLIENT-SECRET')
    file_internal_classification_url = os.environ.get('ClASSIFICATION_URL_SHAREPOINT_SUPPLY')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    
    # Variables para almacenar el path origen
    path_file_mara_apex = in_container + '/' + path_origin_apex + 'bf_mara.parquet'
    path_file_t023t_apex = in_container + '/' + path_origin_apex + 'bf_t023t.parquet'
    path_file_zmm_skus_apex = in_container + '/' + path_origin_apex + 'bf_zmm_skus.parquet'
    path_file_content_apex = in_container + '/' + path_origin_apex + 'bf_ymmtbact0000896.parquet'
    path_file_brand_ext_apex = in_container + '/' + path_origin_apex + 'bf_ymmtbact0000900.parquet'
    path_file_zskus_apex = in_container + '/' + path_origin_apex + 'bf_zskus.parquet'
    path_file_makt_beliv = in_container + '/' + path_makt_beliv + str(date.today().year) + '/' + date.today().strftime("%m") + '/' +  date.today().strftime("%d") + '/MAKT.parquet'
    path_file_twewt_beliv = in_container + '/' + path_twewt_beliv + str(date.today().year) + '/' + date.today().strftime("%m") + '/' +  date.today().strftime("%d") + '/TWEWT.parquet'
    path_file_t179t_beliv = in_container + '/' + path_t179t_beliv + str(date.today().year) + '/' + date.today().strftime("%m") + '/' +  date.today().strftime("%d") + '/T179T.parquet'
    
    log = GlobalLog('CatalogoMaterialesSAP.parquet', actual_date, 'Catálogo de materiales SAP', dl_connection_data, log_container, log_file)

    clean_process = CleanProcess(path_data, dl_connection_apex, dl_connection_data, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento catálogo de materiales SAP', ignore=False)
    
    # Extracción de información de las tablas fuentes
    file_mara = clean_process.extractFile(path_file_mara_apex, dl_connection_apex)
    file_t023t = clean_process.extractFile(path_file_t023t_apex, dl_connection_apex)
    file_zmm_skus = clean_process.extractFile(path_file_zmm_skus_apex, dl_connection_apex)
    file_brand_ext = clean_process.extractFile(path_file_brand_ext_apex, dl_connection_apex)
    file_content = clean_process.extractFile(path_file_content_apex, dl_connection_apex)
    file_zskus = clean_process.extractFile(path_file_zskus_apex, dl_connection_apex)
    
    file_makt = clean_process.extractFile(path_file_makt_beliv, dl_connection_data)
    file_twewt = clean_process.extractFile(path_file_twewt_beliv, dl_connection_data)
    file_t179t = clean_process.extractFile(path_file_t179t_beliv, dl_connection_data)
    
    file_internal_classification = get_file_sharepoint(url, client_id, client_secret, file_internal_classification_url, 'Diccionario.xlsx', log)
    
    # Procesamiento de la información del catálogo
    clean_process.processData(file_mara, file_t023t, file_zmm_skus, file_brand_ext, file_content, file_zskus, file_makt, file_twewt, file_t179t, file_internal_classification)
    
    log.info('Fin de Procesamiento catálogo de materiales SAP', ignore=False)

# COMMAND ----------

transformData()
