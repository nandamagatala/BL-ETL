# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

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
from pyspark.sql.functions import lit, trim, regexp_replace, upper, to_date, col, desc
from pyspark.sql.types import DoubleType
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
    
    def process_sap_tables(self, tables_name):
        try:
            today = datetime.today().strftime('%Y-%m-%d')

            table_mkol = tables_name['mkol']
            df_mkol = spark.sql(f"select MATNR as werks, WERKS as matnr, LGORT as lgort, SOBKZ as sobkz from {table_mkol} where SOBKZ != '' ;")

            table_marc = tables_name["marc"]
            df_marc = spark.sql(f'select MATNR, WERKS, XCHAR from {table_marc};')
            
            table_mard = tables_name["mard"]
            df_mard = spark.sql(f"SELECT MANDT,MATNR,WERKS,LGORT,PSTAT,LVORM,LFGJA,LFMON,SPERR,LABST,UMLME,INSME,EINME,SPEME,RETME,VMLAB,VMUML,VMINS,VMEIN,VMSPE,VMRET,LMINB,LBSTF,KLABS,KINSM,KEINM,KSPEM,VKLAB,VKUML FROM {table_mard} WHERE fecha_ingesta_dt = '{today}' ")
            df_mard = df_mard.dropDuplicates()

            table_mchb = tables_name["mchb"]
            df_mchb = spark.sql(f"select MATNR,WERKS,LGORT,CHARG,LVORM,ERSDA,ERNAM,LAEDA,AENAM,LFGJA,LFMON,SPERC,CLABS,CUMLM,CINSM,CEINM,CSPEM,CRETM,CVMLA,CVMUM,CVMIN,CVMEI,CVMSP,CVMRE from {table_mchb}")
            
            table_t001 = tables_name["t001"]
            df_t001w = spark.sql(f'select WERKS, LAND1 from {table_t001};')

            table_mara = tables_name["mara"]
            df_mara = spark.sql(f'select MATNR,MATKL,MTART from {table_mara}')

            table_marm = tables_name["marm"]
            df_marm = spark.sql(f'select MATNR, MEINH, UMREZ, UMREN from {table_marm};')

            df_t001w = df_t001w.dropDuplicates()
            print('t001w completed', df_t001w.count())
            
            df_mara = df_mara.dropDuplicates()
            print('mara completed', df_mara.count())
            
            df_marm = df_marm.dropDuplicates()
            print('marm completed', df_marm.count())
            
            df_mkol = df_mkol.dropDuplicates()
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
            
            table_no_msku = tables_name["no_msku"]
            self.save_data(df_no_msku, table_no_msku)
        except Exception as e:
            self.globallog.error(f'Error al procesar la fuente en zona-procesados de MSKU', optExcInfo = sys.exc_info())
            
    def marc_process(self, df_marc, df_mara, option):
        try:
            print('3. marc ', df_marc.count())
            dataframe = df_marc.join(df_mara, ['MATNR'], 'inner')
            print('4. marc ', dataframe.count())
            dataframe = dataframe.select('MATNR', 'WERKS', 'XCHAR')
            
            if option == 'empty':
                print('5. marc ', dataframe.count())
                dataframe = dataframe.filter(col("XCHAR").isNull() | (col("XCHAR") == ''))
                print('6. marc ', dataframe.count())
            else:
                print('7. marc ', dataframe.count())
                dataframe = dataframe.filter("XCHAR == 'X'")
                print('8. marc ', dataframe.count())
            dataframe = dataframe.select('MATNR', 'WERKS')
            dataframe = dataframe.dropDuplicates()
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla MARC en zona-procesados', optExcInfo = sys.exc_info())
            
    def mard_process(self, df_mard, df_marc_vacio, df_t001w, df_mara, df_marm):
        try:
            dataframe = df_mard
            print('9. mard ', dataframe.count())
            dataframe = dataframe.join(df_marc_vacio, ['MATNR', 'WERKS'], 'inner')
            print('10. mard ', dataframe.count())
            dataframe = dataframe.join(df_t001w, ['WERKS'], 'inner')
            print('11. mard ', dataframe.count())
            dataframe = dataframe.join(df_mara, ['MATNR'], 'inner')
            print('12. mard ', dataframe.count())
            dataframe = dataframe.join(df_marm, ['MATNR'], 'inner')
            print('13. mard ', dataframe.count())
            
            dataframe = dataframe.select('LGORT', 'LABST', 'UMLME', 'INSME', 'EINME', 'SPEME', 'RETME', 'WERKS', 'LAND1', 'MATNR', 
                   'MATKL', 'MTART', 'MEINH', 'UMREZ', 'UMREN')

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
            for old_name, new_name in columns.items():
                dataframe = dataframe.withColumnRenamed(old_name, new_name)
            
            dataframe = dataframe.withColumn('charg', lit(np.NaN))
            dataframe = dataframe.select('matnr', 'werks', 'lgort', 'charg', 'labst', 'umlme', 'insme', 'einme', 'speme', 'retme', 'matkl', 'mtart', 'meinh', 'umren', 'umrez', 'land1')
            
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla MARD en zona-procesados', optExcInfo = sys.exc_info())
            
    def mchb_process(self, df_mchb, df_marc_no_vacio, df_t001w, df_mara, df_marm):
        try:
            
            dataframe = df_mchb.dropDuplicates()
            
            print('14. mchb ', dataframe.count())
            dataframe = dataframe.join(df_marc_no_vacio, ['MATNR', 'WERKS'], 'inner')
            print('15. mchb ', dataframe.count())
            dataframe = dataframe.join(df_t001w, ['WERKS'], 'inner')
            print('16. mchb ', dataframe.count())
            dataframe = dataframe.join(df_mara, ['MATNR'], 'inner')
            print('17. mchb ', dataframe.count())
            dataframe = dataframe.join(df_marm, ['MATNR'], 'inner')
            print('18. mchb ', dataframe.count())
            dataframe = dataframe.select('MATNR', 'WERKS', 'LGORT', 'CHARG', 'CLABS', 'CUMLM', 'CINSM', 'CEINM', 'CSPEM', 'CRETM', 'MATKL', 'MTART', 'MEINH', 'UMREN', 'UMREZ', 'LAND1')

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
            for old_name, new_name in columns.items():
                dataframe = dataframe.withColumnRenamed(old_name, new_name)
            
            dataframe = dataframe.withColumn('charg', regexp_replace('charg', '[^a-zA-Z0-9 -]', ''))
            dataframe = dataframe.withColumn('charg', regexp_replace('charg', '\\[', ''))
            dataframe = dataframe.withColumn('charg', regexp_replace('charg', '\\]', ''))
            dataframe = dataframe.withColumn('charg', regexp_replace('charg', '\\.', ''))
            
            dataframe = dataframe.withColumn('charg', trim(dataframe.charg))
            
            dataframe = dataframe.withColumn('charg', upper(dataframe.charg))
            return dataframe
        except Exception as e:
            self.globallog.error(f'Error al procesar la tabla MCHB en zona-procesados', optExcInfo = sys.exc_info())
            
    def union_datasets(self, df_mchb, df_mard, df_mkol):
        try:
            print('19. union ', df_mchb.count())
            dataframe = df_mchb.union(df_mard)
            print('20. union ', dataframe.count())
            
            dataframe = dataframe.withColumn("labst",dataframe.labst.cast(DoubleType()))
            dataframe = dataframe.withColumn("umlme",dataframe.umlme.cast(DoubleType()))
            dataframe = dataframe.withColumn("insme",dataframe.insme.cast(DoubleType()))
            dataframe = dataframe.withColumn("speme",dataframe.speme.cast(DoubleType()))
            dataframe = dataframe.withColumn("einme",dataframe.einme.cast(DoubleType()))
            dataframe = dataframe.withColumn("retme",dataframe.retme.cast(DoubleType()))
            
            dataframe = dataframe.withColumn("stock_in_cases", dataframe.labst / dataframe.umrez * dataframe.umren)
            dataframe = dataframe.withColumn("stock_in_transfer_in_cases", dataframe.umlme / dataframe.umrez * dataframe.umren)
            dataframe = dataframe.withColumn("stock_in_quality_inspection_in_cases", dataframe.insme / dataframe.umrez * dataframe.umren)
            dataframe = dataframe.withColumn("blocked_stock_in_cases", dataframe.speme / dataframe.umrez * dataframe.umren)
            dataframe = dataframe.withColumn("total_stock_of_all_restricted_batches_in_cases", dataframe.einme / dataframe.umrez * dataframe.umren)
            dataframe = dataframe.withColumn("blocked_stock_returns_in_cases", dataframe.retme / dataframe.umrez * dataframe.umren)
            
            dataframe = dataframe.withColumn("stock_date", lit(str(date.today().year) + "/" + date.today().strftime("%m") + "/" + date.today().strftime("%d")))
            
            dataframe = dataframe.withColumn("stock_date", to_date(dataframe.stock_date, "yyyy/MM/dd"))
            
            dataframe = dataframe.sort('matnr', 'werks', 'lgort')
            print('21. union ', dataframe.count())
            dataframe = dataframe.join(df_mkol, ['matnr','werks','lgort'], 'left')
            
            print('22. union ', dataframe.count())
            
            dataframe = dataframe.dropDuplicates()
            
            columns = {
                'matnr':'sku_code'
                ,'werks':'location_code'
                ,'lgort':'warehouse_code'
                ,'charg':'batch_number'
                ,'sobkz':'special_stock_indicatior'
                ,'labst':'stock_in_units'
                ,'umlme':'stock_in_transfer_in_units'
                ,'insme':'stock_in_quality_inspection_in_units'
                ,'einme':'total_stock_of_all_restricted_batches_in_units'
                ,'speme':'blocked_stock_in_units'
                ,'retme':'blocked_stock_returns_in_units'
                ,'land1':'country_code'
                ,'meinh':'measure_name'
            }
            
            for old_name, new_name in columns.items():
                dataframe = dataframe.withColumnRenamed(old_name, new_name)
            print('23. union ', dataframe.count())
            dataframe = dataframe.select('sku_code', 'location_code', 'warehouse_code', 'batch_number', 'measure_name', 'stock_date', 'stock_in_units', 'stock_in_cases', 'stock_in_transfer_in_units', 'stock_in_transfer_in_cases', 'stock_in_quality_inspection_in_units', 'stock_in_quality_inspection_in_cases', 'total_stock_of_all_restricted_batches_in_units', 'total_stock_of_all_restricted_batches_in_cases', 'blocked_stock_in_units', 'blocked_stock_in_cases', 'blocked_stock_returns_in_units', 'blocked_stock_returns_in_cases')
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
        
            
    def save_data(self, dataframe, table_name):
        try:
    
            dataframe = dataframe.withColumn("ingest_date", to_date(lit(self.actual_date), "yyyy/MM/dd"))
            dataframe = dataframe.withColumn("year", lit(date.today().year))

            dataframe.write.format("delta").mode("append").saveAsTable(table_name)
        except Exception as e:
            self.globallog.error(f'Error al guardar la información en zona-procesados', optExcInfo = sys.exc_info())

# COMMAND ----------

def transformData():
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    dl_connection_apex = os.environ.get('STORAGE_DLBELIVAPEX_CONNECTION')
    path_data = os.environ.get('BLOB_BASE_INVENTARIOS_NO_MSKU_BELIV')
    bronze_container = os.environ.get('BRONZE_CONTAINER')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file =  os.environ.get('LOG_FILE')

    tables_name = {
        "no_msku": os.environ.get('no_msku_table'),
        "mkol" : os.environ.get('mkol_table'),
        "mchb" : os.environ.get('mchb_table'),
        "marc" : os.environ.get('marc_table'),
        "mard" : os.environ.get('mard_table'),
        "t001" : os.environ.get('t001_table'),
        "mara" : os.environ.get('mara_table'),
        "marm" : os.environ.get('marm_table')"
    }
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('NO_MSKU.parquet', 'NO_MSKU', dl_connection, log_container, log_file, 'zona-procesados', 'SAP')
    
    clean_process = CleanProcess(dl_connection, dl_connection_apex, in_container, out_container, bronze_container, actual_date, log)

    log.info('Inicio de Procesamiento de Inventarios CBC - NO MSKU', ignore=False)
    clean_process.process_sap_tables(tables_name)
    log.info('Fin de Procesamiento de Inventarios CBC - NO MSKU', ignore=False)

# COMMAND ----------

transformData()
