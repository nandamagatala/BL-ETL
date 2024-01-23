# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas==2.1.0
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import pandas as pd
import io
import os
import sys
import time
import logging
import re

from datetime import date
from datetime import datetime
from azure.storage.blob import BlobClient, BlobServiceClient
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File
from librarytools import GlobalLog
from pyspark.sql.functions import col

# COMMAND ----------

sql = f'select lock_status_code, lock_status_description from beliv_prd.catalogs_private.lock_status;'
df_spark = spark.sql(sql)
df_lock_status = df_spark.toPandas()

# COMMAND ----------



# COMMAND ----------

class CleanProcess():
    def __init__(self, dl_connection: str, in_container: str, out_container: str, actual_date: str, globallog: GlobalLog):
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog

    def languageFilter(self, dataframe, key):
        try:
            # Agregar columna 'prioridad' según la lógica dada
            dataframe = dataframe.withColumn('prioridad', 
                                        (2 * (col('SPRAS') == 'S').cast('int') +
                                            1 * (col('SPRAS') == 'E').cast('int')).alias('prioridad'))

            # Ordenar por 'prioridad' de forma descendente
            dataframe = dataframe.sort(col('prioridad').desc())

            # Eliminar duplicados basados en la columna 'key'
            dataframe = dataframe.dropDuplicates(subset=[key])

            # Eliminar la columna 'prioridad'
            dataframe = dataframe.drop('prioridad')
            dataframe = dataframe.drop('SPRAS')

            

            return dataframe
        except Exception as e:
            self.globallog.error(
                f'Error al filtrar idioma en el catálogo de materiales SAP', optExcInfo=sys.exc_info())
    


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
    
    url = dbutils.secrets.get(scope='kvBelivDataProd', key='SHAREPOINT-BELIV-DATA-URL')
    client_id = dbutils.secrets.get(scope='kvBelivDataProd', key='SHAREPOINT-BELIV-DATA-CLIENT-ID')
    client_secret = dbutils.secrets.get(scope='kvBelivDataProd', key='SHAREPOINT-BELIV-DATA-CLIENT-SECRET')
    file_internal_classification_url = os.environ.get('ClASSIFICATION_URL_SHAREPOINT_SUPPLY')
    
    

    log = GlobalLog('CatalogoMaterialesSAP.parquet', 'Catalogo Materiales SAP', dl_connection, log_container, log_file, out_container, in_container)
    actual_date = datetime.today().strftime('%Y/%m/%d')
    
    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)
    

    log.info('Inicio de Procesamiento catálogo de materiales SAP', ignore=False)
    
    # Extracción de información de las tablas fuentes
    df_mara = spark.sql("""select MATNR, MTART, MATKL, EXTWG, PRDHA, MEINS, NTGEW, GEWEI, VOLUM, VOLEH, ERSDA,
                             LVORM, MSTAE from bronze_prd.sap_ecc.mara""")    
    
    df_t023t = spark.sql("""SELECT MATKL, WGBEZ, SPRAS FROM bronze_prd.sap_ecc.t023t""") 
    df_t023t = clean_process.languageFilter(df_t023t, 'MATKL') 
    
    df_zmm_skus = spark.sql("""select COD_MAT, COD_EMPAQ, COD_SABOR, COD_SEG, COD_CATFRAN, COD_CATBELIV, COD_EXT, 
                                COD_VOLUMEN, COD_ADIC1, COD_COMBOS from bronze_prd.sap_ecc.tbl_sd_zmm_skus""")
    
    # df_brand_ext = clean_process.extractFile(path_file_brand_ext_apex, dl_connection_apex)
    # df_content = clean_process.extractFile(path_file_content_apex, dl_connection_apex)
    df_zskus = spark.sql("""select MATNR, CONV_A_BOTELLAS from bronze_prd.sap_ecc.tbl_gn_zskus""")  

    df_makt = spark.sql("""select MATNR, MAKTX,SPRAS from bronze_prd.sap_ecc.makt""") 
    df_makt = clean_process.languageFilter(df_makt, 'MATNR') 
    
    df_twewt = spark.sql("""select EXTWG, EWBEZ,SPRAS from bronze_prd.sap_ecc.twewt """)
    df_twewt = clean_process.languageFilter(df_twewt, 'EXTWG') 
    
    #df_t179t = spark.sql("""SELECT PRODH, VTEXT, SPRAS FROM bronze_prd.sap_ecc.tbl_sd_t179""")
    #df_t179t = clean_process.languageFilter(df_t179t, 'PRODH') 
    
    # file_internal_classification = get_file_sharepoint(url, client_id, client_secret, file_internal_classification_url, 'Diccionario.xlsx', log)
    
    # # Procesamiento de la información del catálogo
    # clean_process.processData(file_mara, file_t023t, file_zmm_skus, file_brand_ext, file_content, file_zskus, file_makt, file_twewt, file_t179t, file_internal_classification)
    
    log.info('Fin de Procesamiento catálogo de materiales SAP', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


