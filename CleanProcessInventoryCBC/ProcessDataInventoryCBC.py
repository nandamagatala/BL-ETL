# Databricks notebook source
from datetime import date, timedelta, datetime
from pyspark.sql.functions import col, lit, when
from random import randint

import io
import os
import sys
import time
import logging
import pandas as pd

from azure.storage.blob import BlobServiceClient, BlobClient

# COMMAND ----------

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

    def add_log(self, msg, zone, exit, tipo, optExcInfo = None):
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
                "zona": [zone],
                "origen": ["SAP"],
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

    def error(self, msg, zone, ignore=False, exit=True, optExcInfo=None):
        self.log.error(msg)
        if ignore:
            return
        self.add_log(msg, zone, exit, "error", optExcInfo)
    
    def info(self, msg, zone, ignore=True, optExcInfo=None):
        self.log.info(msg)
        if ignore:
            return
        self.add_log(msg, zone, False, "info", optExcInfo)

# COMMAND ----------

class CleanProcess():
    def __init__(self, connection_string, connection_string_apex, in_container, actual_date, globallog):
        self.dl_connection = connection_string
        self.dl_connection_apex = connection_string_apex
        self.in_container = in_container
        self.actual_date = actual_date
        self.globallog = globallog
        self.cbc_inventory = 0
    
    def extractFile(self, path_file_in, path_file_out, filename):
        try:
            print(path_file_in)
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection_apex, container_name='zona-crudos',  blob_name=path_file_in)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            sap_file = bytes_data
            df_sap = pd.read_parquet(sap_file)
            df_sap = df_sap.to_parquet(index=False)
            
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.in_container, blob=(path_file_out + filename))
            blob_client.upload_blob(df_sap, overwrite=True)
        except Exception as e:
            self.globallog.error(f'Error al obtener el documento del container zona-crudos', 'zona-procesados', optExcInfo = sys.exc_info())
    
    def process_sap_tables(self):
        try:
            #Extract information from SAP Table
            #log.info('Inicio de la extracción de la tabla MAKT', 'zona-crudos', ignore=False)
            df_makt = spark.read.load(MAKTTableOrigin, format='parquet', header=True)
            #log.info('Fin de de la extracción de la tabla MAKT', 'zona-crudos', ignore=False)
            
            #log.info('Inicio de la extracción de la tabla MARA', 'zona-crudos', ignore=False)
            df_mara = spark.read.load(MARATableOrigin, format='parquet', header=True)
            #log.info('Fin de la extracción de la tabla MARA', 'zona-crudos', ignore=False)
            
            #log.info('Inicio de la extracción de la tabla MBEW', 'zona-crudos', ignore=False)
            df_mbew = spark.read.load(MBEWTableOrigin, format='parquet', header=True)
            #log.info('Fin de la extracción de la tabla MBEW', 'zona-crudos', ignore=False)
            
            #log.info('Inicio de la extracción de la tabla T001W', 'zona-crudos', ignore=False)
            df_t001w = spark.read.load(T001WTableOrigin, format='parquet', header=True)
            #log.info('Fin de la extracción de la tabla T001W', 'zona-crudos', ignore=False)
            
            #log.info('Inicio de la extracción de la tabla T001', 'zona-crudos', ignore=False)
            df_t001 = spark.read.load(T001TableOrigin, format='parquet', header=True)
            #log.info('Fin de la extracción de la tabla T001', 'zona-crudos', ignore=False)
            
            #log.info('Inicio de la extracción de la tabla T001K', 'zona-crudos', ignore=False)
            df_t001k = spark.read.load(T001KTableOrigin, format='parquet', header=True)
            #log.info('Fin de la extracción de la tabla T001K', 'zona-crudos', ignore=False)
            
        except Exception as e:
            self.globallog.error(f'Error al leer la información de Zona Crudos', 'zona-procesados', optExcInfo = sys.exc_info())
        
        try:
            #Select the necessary columns
            df_mara = df_mara.select(col("MATNR"), col("MTART"))
            df_mbew = df_mbew.select(col("BWKEY"), col("MATNR"), col("LBKUM"))
            df_makt = df_makt.select(col("MATNR"), col("MAKTX"))
            df_t001k = df_t001k.select(col("BWKEY"), col("BUKRS"))
            df_t001 = df_t001.select(col("BUKRS"), col("BUTXT"), col("LAND1"))
            df_t001w = df_t001w.select(col("BWKEY"), col("WERKS"), col("NAME1"))
        except Exception as e:
            self.globallog.error(f'Error al realizar un select sobre las columnas necesitadas', 'zona-procesados', optExcInfo = sys.exc_info())
        
        try:
            # Making joins between SAP tables
            self.cbc_inventory = df_mbew.join(df_makt, on="MATNR", how="left")
            self.cbc_inventory = self.cbc_inventory.join(df_mara, on="MATNR", how="left")
            self.cbc_inventory = self.cbc_inventory.join(df_t001k, on="BWKEY", how="left")
            self.cbc_inventory = self.cbc_inventory.join(df_t001, on="BUKRS", how="left")
            #self.cbc_inventory.write.format("delta").mode("overwrite").save(InventariosCBCTable2)
            self.cbc_inventory = self.cbc_inventory.join(df_t001w, on="BWKEY", how="left")
        except Exception as e:
            self.globallog.error(f'Error al realizar los joins entre las tablas que conforman Inventario CBC', 'zona-procesados', optExcInfo = sys.exc_info())
        
    def get_groupby_columns(self, df_cbc_inventory):
        df_cbc_inventory_grou_displacement = df_cbc_inventory.groupBy("country", "sku").sum("average_displacement")
        df_cbc_inventory_grou_floor_days = df_cbc_inventory.groupBy("country", "sku").sum("floor_days")
        df_cbc_inventory_grou_inventory = df_cbc_inventory.groupBy("country", "sku").sum("inventory")
        df_cbc_inventory = df_cbc_inventory.join(df_cbc_inventory_grou_displacement, on=["country", "sku"], how="inner")
        df_cbc_inventory = df_cbc_inventory.join(df_cbc_inventory_grou_floor_days, on=["country", "sku"], how="inner")
        df_cbc_inventory = df_cbc_inventory.join(df_cbc_inventory_grou_inventory, on=["country", "sku"], how="inner")
        return df_cbc_inventory
    
    def realing_sap_tables(self):
        try:
            self.cbc_inventory = self.cbc_inventory.withColumnRenamed("BWKEY", "center").withColumnRenamed("MTART", "material_type").withColumnRenamed("MATNR", "sku").withColumnRenamed("MAKTX", "sku_description").withColumnRenamed("LBKUM", "inventory").withColumnRenamed("WERKS", "agency_code").withColumnRenamed("NAME1", "agency").withColumnRenamed("BUTXT", "company").withColumnRenamed("BUKRS", "company_code").withColumnRenamed("LAND1", "country")
            self.cbc_inventory = self.cbc_inventory.withColumn("year", lit(date.today().year))
            self.cbc_inventory = self.cbc_inventory.withColumn("ingest_date", lit('24/01/2023'))
            print(self.actual_date)
            conditions = when(col("inventory") > 0, (self.cbc_inventory.inventory + randint(1, 100))/21).otherwise(0)
            self.cbc_inventory = self.cbc_inventory.withColumn("average_displacement", conditions)
            conditions = when(col("average_displacement") > 0, col("inventory")/col("average_displacement")).otherwise(0)
            self.cbc_inventory = self.cbc_inventory.withColumn("floor_days", conditions)
            
            self.cbc_inventory = self.cbc_inventory.withColumn("average_displacement",col("average_displacement").cast("float"))
            self.cbc_inventory = self.cbc_inventory.withColumn("floor_days",col("floor_days").cast("float"))
            self.cbc_inventory = self.cbc_inventory.withColumn("inventory",col("inventory").cast("float"))
            
            
            self.cbc_inventory = self.get_groupby_columns(self.cbc_inventory)
            
            self.cbc_inventory = self.cbc_inventory.withColumnRenamed("sum(average_displacement)", "total_average_displacement_by_country").withColumnRenamed("sum(floor_days)", "total_floor_days_by_country").withColumnRenamed("sum(inventory)", "total_inventory_by_country")
            
            self.cbc_inventory = self.cbc_inventory.select(['material_type', 'sku', 'sku_description', 'country', 'agency_code', 'agency', 'inventory', 'average_displacement', 'floor_days', 'total_average_displacement_by_country', 'total_floor_days_by_country', 'total_inventory_by_country', 'year', 'ingest_date'])
        except Exception as e:
            self.globallog.error(f'Error al renombrar y reordenas las columnas de Inventario CBC', 'zona-procesados', optExcInfo = sys.exc_info()) 
    
    def save_delta_table(self):
        try:
            self.cbc_inventory.write.format("delta").mode("overwrite").save(InventariosCBCTable)
        except Exception as e:
            self.globallog.error(f'Error al guardar la tabla Inventario CBC', 'zona-procesados', optExcInfo = sys.exc_info())

# COMMAND ----------

key_connection_datalake = os.environ.get('DLBELIVDATA_KEY_CONNECTION')
actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
yesterday = date.today() - timedelta(days = 1)
t001w_path_beliv = "SAP/SAP_ECC/T001W/" + actual_date + "/"
t001w_path_apex = "/maestros/clientes" + "/bf_t001w.parquet"
dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
dl_connection_apex = os.environ.get('STORAGE_DLBELIVAPEX_CONNECTION')
in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
log_container = os.environ.get('LOG_CONTAINER')
log_file =  os.environ.get('LOG_FILE')
log = GlobalLog('InventoryCBC.parquet', actual_date, 'InventoryCBC', dl_connection, log_container, log_file)

# COMMAND ----------

log.info('Inicio del procesamiento en zona procesados de Inventario CBC', 'zona-procesados', ignore=False)
spark.conf.set("fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net", key_connection_datalake)

# COMMAND ----------

MAKTTableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/MAKT_Descripcion_Materiales/" + str(date.today().year) + "/" + date.today().strftime("%m") + "/01/"
MBEWTableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/MBEW_Valoracion_Materiales/" + str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day) + "/"
MARATableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/MARA_Datos_generales_materiales/" + str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day) + "/"
T001WTableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/T001W/" + str(date.today().year) + "/" + str(date.today().month) + '/' + str(date.today().day) + "/"
T001TableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/T001_Codigos_Empresa/" + str(date.today().year) + "/" + date.today().strftime("%m") + "/01/"
T001KTableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/T001K_Area_Valoracion/" + str(date.today().year) + "/" + date.today().strftime("%m") + "/01/"


InventariosCBCTable = "abfss://zona-procesados@dlbelivdataprod.dfs.core.windows.net/sap/sap_ecc/inventarios_cbc/" + str(date.today().year) + "/" + str(date.today().month) + "/"
InventariosCBCTable2 = "abfss://zona-procesados@dlbelivdataprod.dfs.core.windows.net/sap/sap_ecc/inventarios_cbc2/" + str(date.today().year) + "/"

# COMMAND ----------

def transformData():
    process_data = CleanProcess(dl_connection, dl_connection_apex, in_container, actual_date, log)
    process_data.extractFile(t001w_path_apex, t001w_path_beliv, 'T001W.parquet')
    process_data.process_sap_tables()
    process_data.realing_sap_tables()
    process_data.save_delta_table()
    

# COMMAND ----------

transformData()
log.info('Fin del procesamiento en zona procesados de Inventario CBC', 'zona-procesados', ignore=False)
