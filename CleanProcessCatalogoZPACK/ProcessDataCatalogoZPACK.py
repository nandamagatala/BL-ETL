# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install fastparquet
%pip install openpyxl
%pip install pyarrow
%pip install pandas
%pip install fsspec
%pip install numpy
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobClient, BlobServiceClient
from datetime import date,datetime
import pandas as pd
import numpy as np
import fsspec
import time
import sys
import io
import os
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
from pyspark.sql.functions import col, lit, when

pd.DataFrame.iteritems = pd.DataFrame.items

# COMMAND ----------

class CleanProcess():
    def __init__(self, path_apex, path_data, connection_string_apex, connection_string_data, in_container, out_container, actual_date, globallog):
        self.path_apex = path_apex
        self.path_data = path_data
        self.dl_connection_apex = connection_string_apex
        self.dl_connection_data = connection_string_data
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
        self.globallog = globallog

    def extractFile(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection_apex, container_name=self.in_container,  blob_name=path_file)
            print(path_file,self.dl_connection_apex,self.in_container)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())

    def groupData(self, dataframe):
        try:
            dataframe = dataframe.groupby('sales_organization_code', 'combo_code').sum("quantity_commercial").alias("combo_total")
            return dataframe 
        except Exception as e:
            self.globallog.error(
                f'Error al agrupar el dataframe de ZPACK', optExcInfo=sys.exc_info()) 

    def processData(self):
        try:
            df_raw = pd.read_parquet(self.file)
            df = df_raw[["VKORG", "MATPRINC", "MATEQUIV", "QTYPRINC", "QTYEQUIV", "SPLITAPO", "REGALIA"]]

            columns = {
                "VKORG":"sales_organization_code",
                "MATPRINC":"combo_code",
                "MATEQUIV":"sku_code",
                "QTYPRINC":"combo_quantity",
                "QTYEQUIV":"units_case",
                "SPLITAPO":"split_apo",
                "REGALIA":"royalty",
            }

            df = df.rename(columns=columns)

            df_spark = spark.createDataFrame(df)

            # Columna creada para realizar la agrupación siguiente, así solo se sumara lo que no es regalía
            conditions = when(col("royalty") == 'R', 0).otherwise(col("combo_quantity"))

            df_spark = df_spark.withColumn("quantity_commercial", conditions)

            # Agrupación del combo
            df_group = self.groupData(df_spark)

            # Se agrega el total del combo

            df_group = df_group.withColumnRenamed("sales_organization_code","organization_sales_code_").withColumnRenamed("combo_code","combo_code_").withColumnRenamed("sum(quantity_commercial)","combo_total")
            df_spark = df_spark.join(df_group, (df_spark.sales_organization_code == df_group.organization_sales_code_) & (df_spark.combo_code == df_group.combo_code_), "left")

            conditions = when(col("royalty") == 'R', 0).otherwise(col("combo_quantity")/col("combo_total"))
            df_spark = df_spark.withColumn("commercial_factor", conditions)                                                    
            conditions = when((col("units_case") <= 0) | (col("royalty") == 'R'), 0).otherwise(col("combo_quantity")/col("units_case"))
            df_spark = df_spark.withColumn("invoiced_factor", conditions)
            conditions = when(col("units_case") > 0, col("combo_quantity")/col("units_case")).otherwise(0)
            df_spark = df_spark.withColumn("logistic_factor", conditions)

            df = df_spark.toPandas()

            df = df[["sales_organization_code", "combo_code", "sku_code", "combo_quantity", "units_case", "split_apo", "royalty", "commercial_factor", "invoiced_factor", "logistic_factor"]]

            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            print(df[df['combo_code']=='BA015026'])

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            df.to_parquet("memory://temp.parquet",index=False)
            with fsspec.open("memory://temp.parquet", 'rb') as file:
                df_parquet = file.read()

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CATALOGO_ZPACK.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar catálogo ZPACK', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path_apex = os.environ.get('BLOB_BASE_CATALOGO_ZPACK_APEX')
    path_data = os.environ.get('BLOB_BASE_CATALOGO_ZPACK_BELIV')
    dl_connection_apex = os.environ.get('STORAGE_DLBELIVAPEX_CONNECTION')
    dl_connection_data = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file_apex = in_container + '/' + path_apex + 'bf_zpack.parquet'

    log = GlobalLog(filename="bf_zpack.parquet",
                    fuente='Catálogo ZPACK',
                    dl_connection=dl_connection_data,
                    log_container=log_container,
                    log_file=log_file,
                    zona='zona-procesados',
                    origen='zona-crudos')

    clean_process = CleanProcess(path_apex, path_data, dl_connection_apex, dl_connection_data, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento catálogo ZPACK', ignore=False)
    clean_process.extractFile(path_file_apex)
    clean_process.processData()
    log.info('Fin de Procesamiento catálogo ZPACK', ignore=False)

# COMMAND ----------

transformData()
