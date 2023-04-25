# Databricks notebook source
import os

token = os.environ.get('TOKEN')
repo = os.environ.get('REPO')
branch = os.environ.get('BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import io
import sys
import time
import logging
import os
import pandas as pd
import numpy as np

from azure.storage.blob import BlobServiceClient, BlobClient
from librarytools import GlobalLog
from datetime import datetime, date

# COMMAND ----------

class CleanProcess():
    def __init__(self, connection_string_beliv, connection_string_apex, in_container, out_container, bronze_container, actual_date, globallog):
        self.dl_connection = connection_string_beliv
        self.dl_connection_apex = connection_string_apex
        self.in_container = in_container
        self.out_container = out_container
        self.bronze_container = bronze_container
        self.actual_date = actual_date
        self.globallog = globallog
        
    def extractFile(self, path_file_in, container, dl_connection):
        print('Direccion: ', path_file_in, "\nContainer: ", container)
        blob_client = BlobClient.from_connection_string(conn_str=dl_connection, container_name=container,  blob_name=path_file_in)
        blob_data = blob_client.download_blob()
        bytes_data = io.BytesIO()
        blob_data.download_to_stream(bytes_data)
        return bytes_data
    
    def process_sap_tables(self, path_mkol_apex, path_marc_apex, path_mard_apex, path_mchb_apex, path_data):
        try:
            #Extract information from SAP Table
            try:
                df_mkol = pd.read_parquet(self.extractFile(path_mkol_apex, self.bronze_container, self.dl_connection_apex))
                # Actualizar parquet en zona de crudos
                self.upload_blob(df_mkol.to_parquet(index=False), os.environ.get('BLOB_BASE_MKOL_BELIV'), self.in_container)
            except Exception as e:
                # Validar que excepción es "no encontró blob"
                exception_type, exception_object, exception_traceback = sys.exc_info()
                if "The specified blob does not exist" not in str(exception_object):
                    self.globallog.error(f'Error al procesar la fuente en zona-procesados de MSKU', optExcInfo = sys.exc_info())
                df_mkol = pd.read_parquet(self.extractFile(os.environ.get('BLOB_BASE_MKOL_BELIV'), self.in_container, self.dl_connection))                    
            
            try:
                df_marc = pd.read_parquet(self.extractFile(path_marc_apex, self.bronze_container, self.dl_connection_apex))
                # Actualizar parquet en zona de crudos
                self.upload_blob(df_marc.to_parquet(index=False), os.environ.get('BLOB_BASE_MARC_BELIV'), self.in_container)
            except Exception as e:
                # Validar que excepción es "no encontró blob"
                exception_type, exception_object, exception_traceback = sys.exc_info()
                if "The specified blob does not exist" not in str(exception_object):
                    self.globallog.error(f'Error al procesar la fuente en zona-procesados de MSKU', optExcInfo = sys.exc_info())
                df_marc = pd.read_parquet(self.extractFile(os.environ.get('BLOB_BASE_MARC_BELIV'), self.in_container, self.dl_connection))                    
            
            # Son datos de contego de registros de inventario
            df_mard = pd.read_parquet(self.extractFile(path_mard_apex, self.bronze_container, self.dl_connection_apex))
            df_mchb = pd.read_parquet(self.extractFile(path_mchb_apex, self.bronze_container, self.dl_connection_apex))
            
            df_t001w = spark.sql('select location_code, country_code from beliv_prd.catalogs.vw_location_beliv_latest;').toPandas()
            df_mara = spark.sql('select sku_code, sku_subcategory_code, sku_category_code from beliv_prd.catalogs.vw_sku_beliv_latest;').toPandas()
            df_marm = spark.sql('select sku_code, measure_name, conversion_numerator, conversion_denominator from beliv_prd.catalogs.vw_conversion_factor_beliv_latest;').toPandas()
            
            #Table processing
            df_t001w = self.t001w_process(df_t001w)
            print('t001w completed', df_t001w.count())
            df_mara = self.mara_process(df_mara)
            print('mara completed', df_mara.count())
            df_marm = self.marm_process(df_marm)
            print('marm completed', df_marm.count())
            df_mkol = self.mkol_process(df_mkol)
            print('mkol completed', df_mkol.count())
            df_marc_vacio = self.marc_process(df_marc, df_mara, 'empty')
            print('marc_vacio completed', df_marc_vacio.count())
            df_marc_no_vacio = self.marc_process(df_marc, df_mara, 'no_empty')
            print('marc_no_vacio completed', df_marc_no_vacio.count())
            df_mard = self.mard_process(df_mard, df_marc_vacio, df_t001w, df_mara, df_marm)
            print('mard completed', df_mard.count())
            df_mchb = self.mchb_process(df_mchb, df_marc_no_vacio, df_t001w, df_mara, df_marm)
            print('mchb completed', df_mchb.count())
            df_no_msku = self.union_datasets(df_mchb, df_mard, df_mkol)
            print('no_msku completed', df_no_msku.count())
            
            #Save file in Datalake
            self.save_data(df_no_msku, path_data)
        except Exception as e:
            self.globallog.error(f'Error al procesar la fuente en zona-procesados de MSKU', optExcInfo = sys.exc_info())
            
    def t001w_process(self, dataframe):
        try:
            columns = {
                "location_code":"WERKS",
                "country_code":"LAND1"
            }
            dataframe = dataframe.rename(columns=columns)
            dataframe = dataframe.drop_duplicates()
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla T001W en zona-procesados', optExcInfo = sys.exc_info())
            
    def mara_process(self, dataframe):
        try:
            columns = {
                "sku_code":"MATNR",
                "sku_subcategory_code":"MATKL",
                "sku_category_code":"MTART"
            }
            dataframe = dataframe.rename(columns=columns)
            dataframe = dataframe.drop_duplicates()
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla MARA en zona-procesados', optExcInfo = sys.exc_info())
            
    def marm_process(self, dataframe):
        try:
            columns = {
                "sku_code":"MATNR",
                "measure_name":"MEINH",
                "conversion_numerator":"UMREZ",
                "conversion_denominator":"UMREN"
            }
            dataframe = dataframe.rename(columns=columns)
            dataframe = dataframe.drop_duplicates()
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla MARM en zona-procesados', optExcInfo = sys.exc_info())
            
    def mkol_process(self, dataframe):
        try:
            dataframe = dataframe[['MATNR', 'WERKS', 'LGORT', 'SOBKZ']]
            
            print('1. mkol ', dataframe.count())
            dataframe = dataframe[dataframe.SOBKZ != '']
            print('2. mkol ', dataframe.count())
            
            columns = {
            'WERKS': 'werks',
            'MATNR': 'matnr',
            'LGORT': 'lgort',
            'SOBKZ': 'sobkz'
            }
            dataframe = dataframe.rename(columns=columns)
            dataframe = dataframe.drop_duplicates()
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla MKOL en zona-procesados', optExcInfo = sys.exc_info())
            
    def marc_process(self, df_marc, df_mara, option):
        try:
            print('3. marc ', df_marc.count())
            dataframe = df_marc.merge(df_mara, on='MATNR', how='inner')
            print('4. marc ', dataframe.count())
            dataframe = dataframe[['MATNR', 'WERKS', 'XCHAR']]
            
            if option == 'empty':
                print('5. marc ', dataframe.count())
                dataframe = dataframe[(dataframe['XCHAR'].isnull())|(dataframe['XCHAR']=='')]
                dataframe = dataframe[['MATNR', 'WERKS']]
                print('6. marc ', dataframe.count())
                dataframe = dataframe.drop_duplicates()
            else:
                print('7. marc ', dataframe.count())
                dataframe = dataframe[dataframe.XCHAR=='X']
                print('8. marc ', dataframe.count())
                dataframe = dataframe[['MATNR', 'WERKS']]
                dataframe = dataframe.drop_duplicates()
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla MARC en zona-procesados', optExcInfo = sys.exc_info())
            
    def mard_process(self, df_mard, df_marc_vacio, df_t001w, df_mara, df_marm):
        try:
            dataframe = df_mard[['MANDT', 'MATNR', 'WERKS', 'LGORT', 'PSTAT', 'LVORM', 'LFGJA', 'LFMON', 'SPERR', 'LABST', 'UMLME', 'INSME', 'EINME', 'SPEME', 'RETME', 'VMLAB', 'VMUML', 'VMINS', 'VMEIN', 'VMSPE', 'VMRET', 'LMINB', 'LBSTF', 'KLABS', 'KINSM', 'KEINM', 'KSPEM', 'VKLAB', 'VKUML']]
            
            dataframe = dataframe.drop_duplicates()
            
            print('9. mard ', dataframe.count())
            dataframe = dataframe.merge(df_marc_vacio, on=['MATNR', 'WERKS'], how='inner')
            print('10. mard ', dataframe.count())
            dataframe = dataframe.merge(df_t001w, on='WERKS', how='inner')
            print('11. mard ', dataframe.count())
            dataframe = dataframe.merge(df_mara, on='MATNR', how='inner')
            print('12. mard ', dataframe.count())
            dataframe = dataframe.merge(df_marm, on='MATNR', how='inner')
            print('13. mard ', dataframe.count())
            
            dataframe = dataframe[['LGORT', 'LABST', 'UMLME', 'INSME', 'EINME', 'SPEME', 'RETME', 'WERKS', 'LAND1', 'MATNR', 
                   'MATKL', 'MTART', 'MEINH', 'UMREZ', 'UMREN']]

            columns = {
                'LGORT': 'lgort',
                'LABST': 'labst',
                'UMLME': 'umlme',
                'INSME': 'insme',
                'EINME': 'einme',
                'SPEME': 'speme',
                'RETME': 'retme',
                'WERKS': 'werks',
                'LAND1': 'land1',
                'MATNR': 'matnr',
                'MATKL': 'matkl',
                'MTART': 'mtart',
                'MEINH': 'meinh',
                'UMREZ': 'umrez',
                'UMREN': 'umren'
            }
            dataframe = dataframe.rename(columns=columns)
            
            dataframe['charg'] = np.NaN
            dataframe = dataframe[['matnr', 'werks', 'lgort', 'charg', 'labst', 'umlme', 'insme', 'einme', 'speme', 'retme', 'matkl', 'mtart', 'meinh', 'umren', 'umrez', 'land1']]
            
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla MARD en zona-procesados', optExcInfo = sys.exc_info())
            
    def mchb_process(self, df_mchb, df_marc_no_vacio, df_t001w, df_mara, df_marm):
        try:
            dataframe = df_mchb[['MANDT', 'MATNR', 'WERKS', 'LGORT', 'CHARG', 'LVORM', 'ERSDA', 'ERNAM', 'LAEDA', 'AENAM', 
                   'LFGJA', 'LFMON', 'SPERC', 'CLABS', 'CUMLM', 'CINSM', 'CEINM', 'CSPEM', 'CRETM', 'CVMLA', 
                   'CVMUM', 'CVMIN', 'CVMEI', 'CVMSP', 'CVMRE']]
            dataframe = dataframe.drop_duplicates()
            
            print('14. mchb ', dataframe.count())
            dataframe = dataframe.merge(df_marc_no_vacio, on=['MATNR', 'WERKS'], how='inner')
            print('15. mchb ', dataframe.count())
            dataframe = dataframe.merge(df_t001w, on='WERKS', how='inner')
            print('16. mchb ', dataframe.count())
            dataframe = dataframe.merge(df_mara, on='MATNR', how='inner')
            print('17. mchb ', dataframe.count())
            dataframe = dataframe.merge(df_marm, on='MATNR', how='inner')
            print('18. mchb ', dataframe.count())
            dataframe = dataframe[['MATNR', 'WERKS', 'LGORT', 'CHARG', 'CLABS', 'CUMLM', 'CINSM', 'CEINM', 'CSPEM', 'CRETM', 'MATKL', 'MTART', 'MEINH', 'UMREN', 'UMREZ', 'LAND1']]

            columns = {
                'MATNR': 'matnr',
                'WERKS': 'werks',
                'LGORT': 'lgort',
                'CHARG': 'charg',
                'CLABS': 'labst',
                'CUMLM': 'umlme',
                'CINSM': 'insme',
                'CEINM': 'einme',
                'CSPEM': 'speme',
                'CRETM': 'retme',
                'MATKL': 'matkl',
                'MTART': 'mtart',
                'MEINH': 'meinh',
                'UMREN': 'umren',
                'UMREZ': 'umrez',
                'LAND1': 'land1'
            }
            dataframe = dataframe.rename(columns=columns)
            
            dataframe['charg'] = dataframe['charg'].str.replace(r'[^a-zA-Z0-9 -]', '', regex=True).replace('[',"").replace(']',"").replace('.',"")
            dataframe['charg'] = dataframe['charg'].str.strip()
            dataframe['charg'] = dataframe['charg'].str.upper()
            
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla MCHB en zona-procesados', optExcInfo = sys.exc_info())
            
    def union_datasets(self, df_mchb, df_mard, df_mkol):
        try:
            print('19. union ', df_mchb.count())
            dataframe = pd.concat([df_mchb, df_mard])
            print('20. union ', dataframe.count())
            
            dataframe = dataframe.astype({'labst': float})
            dataframe = dataframe.astype({'umlme': float})
            dataframe = dataframe.astype({'insme': float})
            dataframe = dataframe.astype({'speme': float})
            dataframe = dataframe.astype({'einme': float})
            dataframe = dataframe.astype({'retme': float})
            
            dataframe['stock_in_cases'] = dataframe['labst'] / dataframe['umrez'] * dataframe['umren']
            dataframe['stock_in_transfer_in_cases'] = dataframe['umlme'] / dataframe['umrez'] * dataframe['umren']
            dataframe['stock_in_quality_inspection_in_cases'] = dataframe['insme'] / dataframe['umrez'] * dataframe['umren']
            dataframe['blocked_stock_in_cases'] = dataframe['speme'] / dataframe['umrez'] * dataframe['umren']
            dataframe['total_stock_of_all_restricted_batches_in_cases'] = dataframe['einme'] / dataframe['umrez'] * dataframe['umren']
            dataframe['blocked_stock_returns_in_cases'] = dataframe['retme'] / dataframe['umrez'] * dataframe['umren']
            
            dataframe['stock_date'] = datetime.strptime(str(date.today().year) + "/" + date.today().strftime("%m") + "/" +  date.today().strftime("%d"), '%Y/%m/%d')
            
            dataframe.sort_values(by=['matnr', 'werks', 'lgort'])
            print('21. union ', dataframe.count())
            dataframe = dataframe.merge(df_mkol, on=['matnr', 'werks', 'lgort'], how='left')
            print('22. union ', dataframe.count())
            df_temporal = dataframe.groupby([x for x in list(dataframe.columns)])['matnr'].count().reset_index(name='count').sort_values(['count'], ascending=False)
            pd.set_option("display.max_rows", None)
            df_temporal = df_temporal[df_temporal['count']>1]
            print(df_temporal.sort_values(['matnr', 'count'], ascending=False))
            #dataframe = dataframe.drop_duplicates()
            
            columns = {
                'matnr':'sku_code'
                ,'werks':'location_code'
                ,'lgort':'warehouse_code'
                ,'charg':'batch_number'
                ,'sobkz':'special_stock_indicatior'
                ,'labst':'stock_in_units'#'labst'
                ,'umlme':'stock_in_transfer_in_units'#umlme
                ,'insme':'stock_in_quality_inspection_in_units'#'insme'
                ,'einme':'total_stock_of_all_restricted_batches_in_units'#einme
                ,'speme':'blocked_stock_in_units'#speme
                ,'retme':'blocked_stock_returns_in_units'#retme
                ,'land1':'country_code'
                ,'meinh':'measure_name'
            }
            
            dataframe = dataframe.rename(columns=columns)
            print('23. union ', dataframe.count())
            print(dataframe.columns)
            dataframe = dataframe[['sku_code', 'location_code', 'warehouse_code', 'batch_number', 'measure_name', 'stock_date', 'stock_in_units', 'stock_in_cases', 'stock_in_transfer_in_units', 'stock_in_transfer_in_cases', 'stock_in_quality_inspection_in_units', 'stock_in_quality_inspection_in_cases', 'total_stock_of_all_restricted_batches_in_units', 'total_stock_of_all_restricted_batches_in_cases', 'blocked_stock_in_units', 'blocked_stock_in_cases', 'blocked_stock_returns_in_units', 'blocked_stock_returns_in_cases']]
            print('24. union ', dataframe.count())
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla Union de Datasets en zona-procesados', optExcInfo = sys.exc_info())
            
    def upload_blob(self, parquet, path_data, container):
        try:
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=container, blob=(path_data))
            blob_client.upload_blob(parquet, overwrite=True)
        except:
            self.globallog.error(f'Error al cargar la información en {container}', optExcInfo = sys.exc_info())
        
            
    def save_data(self, dataframe, path_data):
        try:
            dataframe['ingest_date'] = pd.to_datetime(self.actual_date)
            dataframe['year'] = pd.to_datetime(self.actual_date).year

            # Process to save data in zona-procesados
            df_parquet = dataframe.to_parquet(index=False)
            
            self.upload_blob(df_parquet, path_data + self.actual_date + '/NO_MSKU.parquet', self.out_container)
        except Exception as e:
            self.globallog.error(f'Error al guardar la información en zona-procesados', optExcInfo = sys.exc_info())

# COMMAND ----------

def transformData():
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    dl_connection_apex = os.environ.get('STORAGE_DLBELIVAPEX_CONNECTION')
    path_mkol_apex = os.environ.get('BLOB_BASE_MKOL_APEX')
    path_marc_apex = os.environ.get('BLOB_BASE_MARC_APEX')
    path_mard_apex = os.environ.get('BLOB_BASE_MARD_APEX')
    path_mchb_apex = os.environ.get('BLOB_BASE_MCHB_APEX')
    path_data = os.environ.get('BLOB_BASE_INVENTARIOS_NO_MSKU_BELIV')
    bronze_container = os.environ.get('BRONZE_CONTAINER')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    log_container = os.environ.get('LOG_CONTAINER')
    log_file =  os.environ.get('LOG_FILE')
    log = GlobalLog('NO_MSKU.parquet', 'NO_MSKU', dl_connection, log_container, log_file, 'zona-procesados', 'SAP')
    
    path_mkol_apex_file = path_mkol_apex + str(date.today().year) + "/" + date.today().strftime("%m") + "/" + date.today().strftime("%d") + '/MKOL.parquet'
    path_marc_apex_file = path_marc_apex + str(date.today().year) + "/" + date.today().strftime("%m") + "/" + date.today().strftime("%d") + '/MARC.parquet'
    path_mard_apex_file = path_mard_apex + str(date.today().year) + "/" + date.today().strftime("%m") + "/" + date.today().strftime("%d") + '/MARD.parquet'
    path_mchb_apex_file = path_mchb_apex + str(date.today().year) + "/" + date.today().strftime("%m") + "/" + date.today().strftime("%d") + '/MCHB.parquet'
    
    clean_process = CleanProcess(dl_connection, dl_connection_apex, in_container, out_container, bronze_container, actual_date, log)

    log.info('Inicio de Procesamiento de Inventarios CBC - NO MSKU', ignore=False)
    clean_process.process_sap_tables(path_mkol_apex_file, path_marc_apex_file, path_mard_apex_file, path_mchb_apex_file, path_data)
    log.info('Fin de Procesamiento de Inventarios CBC - NO MSKU', ignore=False)

# COMMAND ----------

transformData()
