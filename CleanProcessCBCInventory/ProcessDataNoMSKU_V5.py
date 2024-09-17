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
    def __init__(self, connection_string_beliv, in_container, out_container, actual_date, globallog):
        self.dl_connection = connection_string_beliv
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog
    
    def process_sap_tables(self, tables_name):
        try:
            table_mkol = tables_name['mkol']
            df_mkol = spark.sql(f"select MATNR as werks, WERKS as matnr, LGORT as lgort, SOBKZ as sobkz from {table_mkol} where SOBKZ != '' ;")

            table_marc = tables_name["marc"] 
            table_mard = tables_name["mard"] 
            table_mchb = tables_name["mchb"]
            table_t001 = tables_name["t001w"]
            table_mara = tables_name["mara"]
            table_marm = tables_name["marm"]
            
            df_mkol = df_mkol.dropDuplicates().cache()
            print('mkol completed', df_mkol.count())
            
            df_mard = self.mard_process(table_mard, table_marc, table_t001, table_mara, table_marm)
            print('mard completed', df_mard.count())
            
            df_mchb = self.mchb_process(table_mchb, table_marc, table_t001, table_mara, table_marm)
            print('mchb completed', df_mchb.count())
            
            df_no_msku = self.union_datasets(df_mchb, df_mard, df_mkol)
            print('no_msku completed', df_no_msku.count())
            
            table_no_msku = tables_name["no_msku"]
            self.save_data(df_no_msku, table_no_msku)
        except Exception as e:
            spark.catalog.clearCache()
            self.globallog.error(f'Error al procesar la fuente en zona-procesados de MSKU', optExcInfo = sys.exc_info())
    
    def mard_process(self, mard_table, marc_table, t001w_table, mara_table, marm_table):
        try:
            today = datetime.today().strftime('%Y-%m-%d')
            dataframe = spark.sql(f"""
                    SELECT 
                    mard.LGORT lgort
                    , mard.LABST labst
                    , mard.UMLME umlme
                    , mard.INSME insme
                    , mard.EINME einme
                    , mard.SPEME speme
                    , mard.RETME retme
                    , mard.WERKS werks
                    , t001w.LAND1 land1
                    , mard.MATNR matnr
                    , mara.MATKL matkl
                    , mara.MTART mtart
                    , marm.MEINH meinh
                    , marm.UMREZ umrez
                    , marm.UMREN umren
                FROM {mard_table} mard 
                inner join {marc_table} marc on marc.MATNR = mard.MATNR and marc.WERKS = mard.WERKS
                inner join {t001w_table} t001w on t001w.WERKS = mard.WERKS
                inner join {mara_table} mara on mard.MATNR = mara.MATNR
                inner join {marm_table} on marm.MATNR = mard.MATNR
                where mard.fecha_ingesta_dt = '{today}' and (marc.xchar ='' or marc.XCHAR is null)
            """)
            dataframe = dataframe.dropDuplicates()
            dataframe = dataframe.withColumn('charg', lit(np.NaN))
            dataframe = dataframe.select('matnr', 'werks', 'lgort', 'charg', 'labst', 'umlme', 'insme', 'einme', 'speme', 'retme', 'matkl', 'mtart', 'meinh', 'umren', 'umrez', 'land1').cache()
            return dataframe
        except Exception as e:
            spark.catalog.clearCache()
            self.globallog.error(f'Error al procesar la tabla MARD en zona-procesados', optExcInfo = sys.exc_info())
            
    def mchb_process(self, mchb_table, marc_table, t001w_table, mara_table, marm_table):
        try:
            dataframe = spark.sql(f"""
                        select 
                            mchb.MATNR matnr
                            , mchb.WERKS werks
                            , mchb.LGORT lgort
                            , mchb.CHARG charg
                            , mchb.CLABS labst
                            , mchb.CUMLM umlme 
                            , mchb.CINSM insme 
                            , mchb.CEINM einme
                            , mchb.CSPEM speme
                            , mchb.CRETM retme
                            , mara.MATKL matkl
                            , mara.MTART mtart
                            , marm.MEINH meinh
                            , marm.UMREN umren
                            , marm.UMREZ umrez
                            ,t001w.LAND1 land1
                        from {mchb_table} mchb 
                        inner join {marc_table} marc on marc.MATNR = mchb.MATNR and marc.WERKS = mchb.WERKS
                        inner join {t001w_table} t001w on t001w.WERKS = mchb.WERKS
                        inner join {mara_table} mara on mchb.MATNR = mara.MATNR
                        inner join {marm_table} marm on marm.MATNR = mchb.MATNR
                        where marc.XCHAR = 'X' """)
            dataframe = dataframe.dropDuplicates()
            
            dataframe = dataframe.withColumn('charg', regexp_replace('charg', '[^a-zA-Z0-9 -]', ''))
            dataframe = dataframe.withColumn('charg', regexp_replace('charg', '\\[', ''))
            dataframe = dataframe.withColumn('charg', regexp_replace('charg', '\\]', ''))
            dataframe = dataframe.withColumn('charg', regexp_replace('charg', '\\.', ''))
            dataframe = dataframe.withColumn('charg', trim(dataframe.charg))
            dataframe = dataframe.withColumn('charg', upper(dataframe.charg)).cache()
            return dataframe
        except Exception as e:
            spark.catalog.clearCache()
            self.globallog.error(f'Error al procesar la tabla MCHB en zona-procesados', optExcInfo = sys.exc_info())
  
    def union_datasets(self, df_mchb, df_mard, df_mkol):
        try:
            print('1. union ', df_mchb.count())
            dataframe = df_mchb.union(df_mard)
            print('2. union ', dataframe.count())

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
            print('3. union -> sort ', dataframe.count())
            dataframe = dataframe.join(df_mkol, ['matnr','werks','lgort'], 'left')
            
            print('4. union -> left join ', dataframe.count())
            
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
            print('5. union -> new column names ', dataframe.count())
            
            dataframe = dataframe.select('sku_code', 'location_code', 'warehouse_code', 'batch_number', 'measure_name', 'stock_date', 'stock_in_units', 'stock_in_cases', 'stock_in_transfer_in_units', 'stock_in_transfer_in_cases', 'stock_in_quality_inspection_in_units', 'stock_in_quality_inspection_in_cases', 'total_stock_of_all_restricted_batches_in_units', 'total_stock_of_all_restricted_batches_in_cases', 'blocked_stock_in_units', 'blocked_stock_in_cases', 'blocked_stock_returns_in_units', 'blocked_stock_returns_in_cases')
            print('6. union -> select columns ', dataframe.count())
            return dataframe
        except Exception as e:
            spark.catalog.clearCache()
            self.globallog.error(f'Error al procesar la tabla Union de Datasets en zona-procesados', optExcInfo = sys.exc_info())
            
    def save_data(self, dataframe, table_name):
        try:
            dataframe = dataframe.withColumn("ingest_date", to_date(lit(self.actual_date), "yyyy/MM/dd"))
            dataframe = dataframe.withColumn("year", lit(date.today().year))

            dataframe.write.format("delta").mode("append").saveAsTable(table_name)
        except Exception as e:
            spark.catalog.clearCache()
            self.globallog.error(f'Error al guardar la información en zona-procesados', optExcInfo = sys.exc_info())

# COMMAND ----------

def transformData():
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"

    tables_name = {
        "no_msku": os.environ.get('no_msku_table'),
        "mkol" : os.environ.get('mkol_table'),
        "mchb" : os.environ.get('mchb_table'),
        "marc" : os.environ.get('marc_table'),
        "mard" : os.environ.get('mard_table'),
        "t001w" : os.environ.get('t001_table'),
        "mara" : os.environ.get('mara_table'),
        "marm" : os.environ.get('marm_table')
    }

    if env_mode != "kvBelivDataProd":
        tables_name["no_msku"] = tables_name["no_msku"].replace("_prd", "_dev")

    print(tables_name)

    dl_connection = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    path_data = os.environ.get('BLOB_BASE_INVENTARIOS_NO_MSKU_BELIV')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file =  os.environ.get('LOG_FILE')

    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('NO_MSKU.parquet', 'NO_MSKU', dl_connection, log_container, log_file, 'zona-procesados', 'SAP')
    
    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento de Inventarios CBC - NO MSKU', ignore=False)
    clean_process.process_sap_tables(tables_name)
    spark.catalog.clearCache()
    log.info('Fin de Procesamiento de Inventarios CBC - NO MSKU', ignore=False)

# COMMAND ----------

transformData()
