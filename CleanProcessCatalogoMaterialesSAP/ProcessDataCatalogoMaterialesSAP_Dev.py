# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install fsspec
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install Office365-REST-Python-Client
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import pandas as pd
import io
import os
import sys
import time
import logging
import re
import fsspec

from datetime import date
from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File
from librarytools import GlobalLog
from pyspark.sql.functions import col,when,row_number
from pyspark.sql import Window

# COMMAND ----------

sql = f'''SELECT lock_status_code, lock_status_description
            FROM (
                SELECT SPRAS,
                    MMSTA AS lock_status_code,
                    MTSTB AS lock_status_description,
                    ROW_NUMBER() OVER (PARTITION BY MMSTA ORDER BY CASE WHEN SPRAS = 'S' THEN 2 WHEN SPRAS = 'E' THEN 1 ELSE 0 END DESC) AS row_num
                FROM beliv_dev.sap_ecc.tbl_mm_t141t
            ) sorted_and_numbered
            WHERE row_num = 1;'''
df_spark = spark.sql(sql)
df_lock_status = df_spark.toPandas()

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
    def __init__(self, dl_connection: str, in_container: str, out_container: str, actual_date: str, globallog: GlobalLog):
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog
        self.dl_connection = dl_connection

    def languageFilter(self, dataframe, key):
        try:
            dataframe['prioridad'] = [2 if i == 'S' else (1 if i == 'E' else 0) for i in dataframe['SPRAS']]
            
            dataframe = dataframe.sort_values(by=['prioridad'], ascending=False)
            
            dataframe = dataframe.drop_duplicates(subset=[key])
            
            del dataframe['prioridad']
            del dataframe['SPRAS']
            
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
            
    def saveCatalog(self, dataframe,path_data):
        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)            
            dataframe.to_parquet("memory://temp.parquet",index=False)
            with fsspec.open("memory://temp.parquet", 'rb') as file:
                df_parquet = file.read()

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(path_data + self.actual_date + '/CATALOGO_MATERIALES_SAP_Dev.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al guardar el catálogo de materiales SAP', optExcInfo=sys.exc_info())
                
            



# COMMAND ----------

def transformData():
        
    # Variable de entorno para localización del destino del catálogo
    path_data = os.environ.get('BLOB_BASE_CATALOGO_MATERIALES_SAP_BELIV')
    
    # Variables de entorno para almacenamiento de configuraciones
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    dl_connection_data = dbutils.secrets.get(scope='kvBelivDataProd', key='DLBELIVDATA-CONNECTION')
    
    url = dbutils.secrets.get(scope='kvBelivDataProd', key='SHAREPOINT-BELIV-DATA-URL')
    client_id = dbutils.secrets.get(scope='kvBelivDataProd', key='SHAREPOINT-BELIV-DATA-CLIENT-ID')
    client_secret = dbutils.secrets.get(scope='kvBelivDataProd', key='SHAREPOINT-BELIV-DATA-CLIENT-SECRET')
    file_internal_classification_url = os.environ.get('ClASSIFICATION_URL_SHAREPOINT_SUPPLY')
    global df_lock_status
    

    log = GlobalLog('CatalogoMaterialesSAP.parquet', 'Catalogo Materiales SAP', dl_connection, log_container, log_file, out_container, in_container)
    actual_date = datetime.today().strftime('%Y/%m/%d')
    
    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)
    

    log.info('Inicio de Procesamiento catálogo de materiales SAP', ignore=False)
    
    # Extracción de información de las tablas fuentes

    df_mara = spark.sql("""SELECT MATNR, MTART, MATKL, EXTWG, PRDHA, MEINS, NTGEW, GEWEI, VOLUM, VOLEH, ERSDA,
                           LVORM, MSTAE FROM bronze_prd.sap_ecc.mara""")    
    df_mara = df_mara.toPandas()   
    df_mara['LVORM'] = ["true" if str(item).lower() == "x" else "false" for item in list(df_mara['LVORM'])]
    df_mara = df_mara.sort_values(by=['MATNR', 'ERSDA'])
    df_mara = df_mara.drop_duplicates(subset=['MATNR'], keep='last')
    df_mara = df_mara.reset_index(drop=True)
    df_mara["MATNR_CUSTOM"]=[x[re.search("[^0]", x).start():] for x in df_mara["MATNR"]] 


    df_t023t = spark.sql("""SELECT MATKL, WGBEZ, SPRAS FROM bronze_prd.sap_ecc.t023t""")
    df_t023t = df_t023t.toPandas()
    df_t023t = clean_process.languageFilter(df_t023t, 'MATKL')


    df_zmm_skus = spark.sql("""SELECT COD_MAT, COD_EMPAQ, COD_SABOR, COD_SEG, COD_CATFRAN, COD_CATBELIV, COD_EXT, 
                                    COD_VOLUMEN, COD_ADIC1, COD_COMBOS FROM bronze_prd.sap_ecc.tbl_sd_zmm_skus""")
    df_zmm_skus = df_zmm_skus.toPandas()


    df_brand_ext = spark.sql("""SELECT COD_EXT, DES_EXT FROM beliv_dev.sap_ecc.tbl_sd_ymmtbact0000900""")
    df_brand_ext = df_brand_ext.toPandas()


    df_content = spark.sql("""SELECT COD_VOLUMEN, DES_VOLUMEN FROM beliv_dev.sap_ecc.tbl_sd_ymmtbact0000896""")
    df_content = df_content.toPandas()


    #df_zskus = spark.sql("""SELECT MATNR, CONV_A_BOTELLAS FROM bronze_prd.sap_ecc.tbl_gn_zskus""")
    df_zskus = spark.sql("""SELECT MATNR, CONV_A_BOTELLAS FROM bw_migracion_prd.bronze.tbl_sd_zskus""")
    df_zskus = df_zskus.toPandas()


    df_makt = spark.sql("""SELECT MATNR, MAKTX, SPRAS FROM bronze_prd.sap_ecc.makt""")
    df_makt = df_makt.toPandas()
    df_makt = clean_process.languageFilter(df_makt, 'MATNR')
    df_makt = df_makt.drop_duplicates(subset=['MATNR'], keep='last')
    df_makt = df_makt.reset_index(drop=True)


    df_twewt = spark.sql("""SELECT EXTWG, EWBEZ, SPRAS FROM bronze_prd.sap_ecc.twewt""")
    df_twewt = df_twewt.toPandas()
    df_twewt = clean_process.languageFilter(df_twewt, 'EXTWG')


    df_t179t = spark.sql("""SELECT PRODH, VTEXT, SPRAS FROM beliv_dev.sap_ecc.tbl_fi_t179t""")
    df_t179t = df_t179t.toPandas()
    df_t179t = clean_process.languageFilter(df_t179t, 'PRODH')
    
    file_internal_classification = get_file_sharepoint(url, client_id, client_secret, file_internal_classification_url, 'Diccionario.xlsx', log)
    df_int_classification = pd.read_excel(file_internal_classification, names=['Clasificación interna', 'Tipo de material', 'Denominacion'])

    # Join entre las tablas previamente trabajadas
    df_material_catalog = clean_process.fusionTables(df_mara, df_t023t, df_zmm_skus, df_brand_ext, df_content, df_zskus, df_makt, df_twewt, df_t179t, df_int_classification) 
    # Ajuste de los nombres en las columnas
    df_material_catalog = clean_process.columnsRename(df_material_catalog)

    df_material_catalog['lock_status_description'] = df_material_catalog['lock_status_code'].map(df_lock_status.set_index("lock_status_code")["lock_status_description"])
    
    df_material_catalog['lock_status_description'] = df_material_catalog['lock_status_code'].map(df_lock_status.set_index("lock_status_code")["lock_status_description"])
            
    # Columnas para partición y manejo de fechas
    df_material_catalog['ingest_date'] = pd.to_datetime(actual_date)
    df_material_catalog['year'] = pd.to_datetime(actual_date).year
    
    # Almacenamiento de información final
    clean_process.saveCatalog(df_material_catalog,path_data)
    
    log.info('Fin de Procesamiento catálogo de materiales SAP', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


