# Databricks notebook source
# MAGIC %pip install pandas
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install pyarrow

# COMMAND ----------

from datetime import date
from pyspark.sql.functions import col, lit, when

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

    def add_log(self, msg, exit, tipo, optExcInfo = None):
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
                "zona": ["zona-procesados"],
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

class CleanProcess():
    def __init__(self, connection_string, in_container, actual_date, globallog):
        self.dl_connection = connection_string
        self.in_container = in_container
        self.actual_date = actual_date
        self.globallog = globallog
        self.df_me2ln = 0
    
    def process_sap_tables(self):
        try:
            #Extract information from SAP Table
            df_ekko = spark.read.load(EKKOTableOrigin, format='parquet', header=True)
            df_ekpo = spark.read.load(EKPOTableOrigin, format='parquet', header=True)
            df_lfa1 = spark.read.load(LFA1TableOrigin, format='parquet', header=True)
        except Exception as e:
            self.globallog.error(f'Error al leer la información de Zona Crudos', optExcInfo = sys.exc_info())
        
        try:
            #Select the necessary columns
            #Codigo documento de compras, Proveedor numero, organizacion compras, Fecha del documento
            df_ekko = df_ekko.select(col("EBELN"), col("LIFNR"), col("EKORG"), col("BEDAT"), col("WAERS"))
            #Codigo documento de compras, Posicion, grupo de articulos, Material, texto breve, company_code, plant, storage_location, ump, cantidad del pedido, precio neto del pedido, Valor neto de pedido en moneda de orden de compra 
            df_ekpo = df_ekpo.select(col("EBELN"), col("EBELP"), col("MATKL"), col("MATNR"), col("TXZ01"), col("BUKRS"),col("WERKS"), col("LGORT"), col("MEINS"), col("MENGE"), col("NETPR"), col("NETWR"))
            df_lfa1 = df_lfa1.select(col("LIFNR"), col("NAME1"))
        except Exception as e:
            self.globallog.error(f'Error al realizar un select sobre las columnas necesitadas', optExcInfo = sys.exc_info())
        
        try:
            # Making joins between SAP tables
            self.df_me2ln = df_ekko.join(df_ekpo, on="EBELN", how="left")
            self.df_me2ln = self.df_me2ln.join(df_lfa1, on="LIFNR", how="left")
        except Exception as e:
            self.globallog.error(f'Error al realizar los joins entre las tablas que conforman ME2LNM', optExcInfo = sys.exc_info())
    
    def get_sku_type(self):
        list_values = []
        
    def realing_sap_tables(self):
        try:
            self.df_me2ln = self.df_me2ln.withColumnRenamed("EBELN", "purchase_document").withColumnRenamed("LIFNR", "number_provider").withColumnRenamed("EKORG", "purchase_organization").withColumnRenamed("BEDAT", "document_date").withColumnRenamed("WAERS", "currency").withColumnRenamed("EBELP", "position").withColumnRenamed("MATKL", "material_group").withColumnRenamed("MATNR", "sku").withColumnRenamed("TXZ01", "short_text").withColumnRenamed("WERKS", "center").withColumnRenamed("LGORT", "warehouse").withColumnRenamed("MEINS", "order_unit_measure").withColumnRenamed("MENGE", "order_amount").withColumnRenamed("NETPR", "net_price").withColumnRenamed("NETWR", "net_value").withColumnRenamed("NAME1", "provider").withColumnRenamed("BUKRS", "company_code")
            self.df_me2ln = self.df_me2ln.withColumn("year", lit(date.today().year))
            self.df_me2ln = self.df_me2ln.withColumn("ingest_date", lit(self.actual_date))
            
            self.df_me2ln = self.df_me2ln.select(['purchase_document', 'number_provider', 'provider', 'purchase_organization', 'document_date', 'currency', 'company_code', 'center', 'warehouse', 'sku', 'position', 'material_group', 'short_text', 'order_unit_measure', 'order_amount', 'net_price', 'net_value', 'year', 'ingest_date'])
        except Exception as e:
            self.globallog.error(f'Error al renombrar y reordenas las columnas de ME2LNM', optExcInfo = sys.exc_info()) 
    
    def save_delta_table(self):
        try:
            self.df_me2ln.write.format("delta").mode("overwrite").save(ME2LNMTable)
        except Exception as e:
            self.globallog.error(f'Error al guardar la tabla ME2LNM', optExcInfo = sys.exc_info())

# COMMAND ----------

key_connection_datalake = os.environ.get('DLBELIVDATA_KEY_CONNECTION')
actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
log_container = os.environ.get('LOG_CONTAINER')
log_file =  os.environ.get('LOG_FILE')
log = GlobalLog('ME2LNM.parquet', actual_date, 'ME2LNM', dl_connection, log_container, log_file)

# COMMAND ----------

log.info('Inicio del procesamiento en zona procesados de ME2LNM', ignore=False)
spark.conf.set("fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net", key_connection_datalake)

# COMMAND ----------

EKKOTableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/EKKO_Documentos_de_Compras_Header/" + str(2022) + "/" + "11" + "/24/"
EKPOTableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/EKPO_Documentos_de_Compras_Item/" + str(2022) + "/" + "11" + "/24/"
LFA1TableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/LFA1_Vendor_Master/" + str(2022) + "/" + "11" + "/01/"

ME2LNMTable = "abfss://zona-procesados@dlbelivdataprod.dfs.core.windows.net/sap/sap_ecc/ME2LNM/" + str(date.today().year) + "/"

# COMMAND ----------

def transformData():
    process_data = CleanProcess(dl_connection, in_container, actual_date, log)
    process_data.process_sap_tables()
    #process_data.get_sku_type()
    process_data.realing_sap_tables()
    process_data.save_delta_table()
    

# COMMAND ----------

transformData()
log.info('Fin del procesamiento en zona procesados de ME2LNM', ignore=False)
