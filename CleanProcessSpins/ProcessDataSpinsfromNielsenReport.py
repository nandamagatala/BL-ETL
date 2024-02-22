# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import os
import sys
import io
import pandas as pd

from azure.storage.blob import BlobClient, BlobServiceClient
from io import BytesIO
from typing import Dict, Any, Optional
from datetime import datetime
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, when, split,col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, DateType, LongType
from librarytools import GlobalLog

# COMMAND ----------

class CleanProcess():
    def __init__(self, dl_connection: str, in_container: str, out_container: str, actual_date: str, globallog: GlobalLog):
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in dl_connection.split(';')) }
        self.dl_connection = dl_connection
        self.storage_account_name = dl_connection_dict['AccountName']
        self.storage_account_access_key = dl_connection_dict['AccountKey']
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog
        self.file_daap =""

    def configureSpark(self):
        try:
            spark.conf.set(
                f'fs.azure.account.key.{self.storage_account_name}.dfs.core.windows.net',
                self.storage_account_access_key
            )
        except Exception as e:
            self.globallog.error(
                f'Error al configurar spark', optExcInfo=sys.exc_info())
            
    def extactFilePandas(self,path: str):# -> DataFrame:
        try:
            file_path = f'/{path}/{self.actual_date}'
            file_path =file_path+'/'+'DAAP.xlsx'
            print(file_path)
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection, container_name=self.in_container,  blob_name=file_path)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)            
            self.file_daap =bytes_data
        except Exception as e:
            self.globallog.error(
            f'Error al obtener los documentos del container {self.in_container}: {str(e)}', optExcInfo=sys.exc_info(), exit=False)
    
    def extractFiles(self, path: str, sheet_name: str, schema: str = None, opts: Optional[Dict[str, Any]] = None) -> DataFrame:
        try:
            file_path = f'abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/{self.actual_date}'
            file_path =file_path+'/'+'DAAP_test.xlsx'
            print(file_path)
            #df = spark.read.format("com.crealytics.spark.excel").option("header", "true").option("dateFormat", "M/d/y").load(file_path)
            # Definir el rango de celdas a leer (por ejemplo, de A8 en adelante)
            #range = "A8:ZZ"  # Ajusta el rango según sea necesario
            
           # Cargar el archivo Excel comenzando desde la celda A8
            df = spark.read.format("com.crealytics.spark.excel") \
                     .option("header", "true") \
                     .option("dateFormat", "M/d/y") \
                     .option("startCell", "A12") \
                     .load(file_path)
            
            print("Archivo cargado exitosamente:", file_path)  # Imprimir que el archivo se ha cargado exitosamente
            
            columnas_a_eliminar = df.columns[:7]  # Obtiene los nombres de las primeras 7 columnas
            df_sin_columnas = df.drop(*columnas_a_eliminar)  # Elimina las columnas

            #print("Estructura del DataFrame:")
            #df.printSchema()
            #return spark.read.options(**opts).option("header", "true").option("inferSchema", "true").excel(file_path, sheet_name)
            return df
        except Exception as e:
            self.globallog.error(
            f'Error al obtener los documentos del container {self.in_container}: {str(e)}', optExcInfo=sys.exc_info(), exit=False)
    
    def dfAddRequiredColumns(self, df: DataFrame, year_column: str) -> DataFrame:
        try:
            df = df.select(
                *[c for c in df.columns],
                to_date(lit(self.actual_date), 'yyyy/MM/dd').alias('ingest_date'),
                lit(year(df[year_column])).cast(LongType()).alias('year')
            )
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al agregar los campos requeridos', optExcInfo=sys.exc_info()) 
    
    def dfChangeColumnNames(self, df: DataFrame, new_column_names: str) -> DataFrame:
        try:
            df = df.toDF(*new_column_names)
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al cambiar los nombres de las columnas', optExcInfo=sys.exc_info()) 
            
    def dfLowerColumnNames(self, df: DataFrame) -> DataFrame:
        try:
            df = df.toDF(*[c.lower() for c in df.columns])
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al cambiar los nombres de las columnas a minúscula', optExcInfo=sys.exc_info()) 
            
    def dfCastColumns(self, df: DataFrame, columns: Dict[str, Any]) -> DataFrame:
        try:
            for key, value in columns.items():
                df = df.withColumn(key, df[key].cast(value))
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al castear el dataframe', optExcInfo=sys.exc_info()) 
    
    def saveFile(self, df: DataFrame, path: str):
        try:
            file_path = f'abfss://{self.out_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/{self.actual_date}/'
            print('Path donde escribir el parque ',file_path)
            df.write.parquet(file_path, mode='overwrite')
        except Exception as e:
            self.globallog.error(
                f'Error al guardar {path}', optExcInfo=sys.exc_info())
            
    def processData(self,path: str):
        try:
           df_panda= pd.read_excel(self.file_daap,skiprows=8)
           # Convertir el DataFrame de pandas a DataFrame de Spark
           df = spark.createDataFrame(df_panda)
            # Mostrar el DataFrame de Spark
           #df.printSchema()
           
           if df:
               for field in schema.fields:
                   df = df.withColumn(field.name, col(field.name).cast(field.dataType))
               # Se eliminan las columnas que no tienen match
               df = df.drop('TOTAL STORE')
               df = df.drop('PRODUCT CLAIM')
               df = df.drop('Any Promo Incr $')
               df = df.drop('Any Promo Incr $ YA')
               df = df.drop('Any Promo Incr Units')
               df = df.drop('Any Promo Incr Units YA')
               df = df.drop('First Wk Selling')
               df = self.dfChangeColumnNames(df, new_column_names)
               print('Se cambiaron los nombres')
               #df.printSchema()
               
               df = df.withColumn("geography", lit("Nielsen Report DAAP"))
               df = df.withColumn("Period_ending", to_date(split(col("PERIODS"), ' ').getItem(2), "MM/dd/yy"))

                # Mostrar el resultado
               df.select("Period_ending", "PERIODS").show(10)
                
               # Agregar la columna 'Time_period'
               df = df.withColumn("Time_period", when(split(df['PERIODS'], ' ').getItem(1) == 'w/e', lit('WEEK')).otherwise(None))

               df = df.withColumn("pack_count", 
                        when(col('PACK_TYPE') == 'SINGLE PACK', 1)
                        .when(col('PACK_TYPE') == 'MULTI PACK', 
                                split(col('PACK_SIZE'), ' ').getItem(0))
                        .otherwise(0).cast(IntegerType()))
                        
               df = df.withColumn("data_source", lit('NIELSEN DAAP')) \
            .withColumn("product_universe", lit('TPL'))        

               print('Agregó las columnas ', df.show(1))# .select('Period_ending','pack_count','Time_period','data_source','product_universe').show(5))
                    
               df = df.drop('PACK_TYPE') # Posterior a la trasnformación se elimina 
               df = df.drop('PACK_SIZE') # Posterior a la trasnformación se elimina 
               df = df.drop('PERIODS') # Posterior a la trasnformación se elimina 

               df = self.dfAddRequiredColumns(df, 'period_ending')
               self.saveFile(df, path)
               df.printSchema()

           else:
               msg = f'No hay ningún archivo en {self.in_container} para guardar en {self.out_container}'
               print(msg)
               self.globallog.info(msg, ignore=False)
               
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())

# COMMAND ----------


schema = StructType([
StructField('Markets',StringType(), True),
StructField('Periods',StringType(), True),
StructField('TOTAL STORE',StringType(), True),
StructField('BRAND HIGH - MASKED',StringType(), True),
StructField('UPC',StringType(), True),
StructField('ITEM',StringType(), True),
StructField('BRAND OWNER HIGH - MASKED',StringType(), True),
StructField('FAMILY',StringType(), True),
StructField('CATEGORY',StringType(), True),
StructField('SUBCATEGORY',StringType(), True),
StructField('OUTER PACK SIZE',StringType(), True),
StructField('PACK TYPE',StringType(), True),
StructField('PRODUCT CLAIM',StringType(), True),
StructField('PRODUCT SIZE',FloatType(), True),
StructField('FORM',StringType(), True),
StructField('STRATEGIC INGREDIENT PRSNC CLM',StringType(), True),
StructField('NUTRITIONAL HEALTH CLAIM',StringType(), True),
StructField('ORGANIC CLAIM',StringType(), True),
StructField('FLAVOR',StringType(), True),
StructField('PRODUCT STORAGE AS STATED',StringType(), True),
StructField('PACKAGE GENERAL SHAPE',StringType(), True),
StructField('CLASS',StringType(), True),
StructField('$', FloatType(), True),
StructField('$ YA', FloatType(), True),
StructField('Any Promo $', FloatType(), True),
StructField('Any Promo $ YA', FloatType(), True),
StructField('Base $', FloatType(), True),
StructField('Base $ YA', FloatType(), True),
StructField('Incr $', FloatType(), True),
StructField('Incr $ YA', FloatType(), True),
StructField('Any Promo Base $', FloatType(), True),
StructField('Any Promo Base $ YA', FloatType(), True),
StructField('Any Promo Incr $', FloatType(), True),
StructField('Any Promo Incr $ YA', FloatType(), True),
StructField('No Promo $', FloatType(), True),
StructField('No Promo $ YA', FloatType(), True),
StructField('Feat w/o Disp $', FloatType(), True),
StructField('Feat w/o Disp $ YA', FloatType(), True),
StructField('Disp w/o Feat $', FloatType(), True),
StructField('Disp w/o Feat $ YA', FloatType(), True),
StructField('Feat & Disp $', FloatType(), True),
StructField('Feat & Disp $ YA', FloatType(), True),
StructField('Feat & Disp Base $', FloatType(), True),
StructField('Feat & Disp Base $ YA', FloatType(), True),
StructField('Feat w/o Disp Base $', FloatType(), True),
StructField('Feat w/o Disp Base $ YA', FloatType(), True),
StructField('Disp w/o Feat Base $', FloatType(), True),
StructField('Disp w/o Feat Base $ YA', FloatType(), True),
StructField('Price Decr Only $', FloatType(), True),
StructField('Price Decr Only $ YA', FloatType(), True),
StructField('Price Decr Only Base $', FloatType(), True),
StructField('Price Decr Only Base $ YA', FloatType(), True),
StructField('Price Decr Only Incr $', FloatType(), True),
StructField('Price Decr Only Incr $ YA', FloatType(), True),
StructField('Feat & Disp Incr $', FloatType(), True),
StructField('Feat & Disp Incr $ YA', FloatType(), True),
StructField('Feat w/o Disp Incr $', FloatType(), True),
StructField('Feat w/o Disp Incr $ YA', FloatType(), True),
StructField('Disp w/o Feat Incr $', FloatType(), True),
StructField('Disp w/o Feat Incr $ YA', FloatType(), True),
StructField('$ / Store Wks Selling', FloatType(), True),
StructField('$ / Store Wks Selling YA', FloatType(), True),
StructField('Units', FloatType(), True),
StructField('Units YA', FloatType(), True),
StructField('Base Units', FloatType(), True),
StructField('Base Units YA', FloatType(), True),
StructField('Incr Units YA', FloatType(), True),
StructField('Incr Units', FloatType(), True),
StructField('Any Promo Units', FloatType(), True),
StructField('Any Promo Units YA', FloatType(), True),
StructField('Any Promo Base Units', FloatType(), True),
StructField('Any Promo Base Units YA', FloatType(), True),
StructField('Any Promo Incr Units', FloatType(), True),
StructField('Any Promo Incr Units YA', FloatType(), True),
StructField('No Promo Units', FloatType(), True),
StructField('No Promo Units YA', FloatType(), True),
StructField('Feat & Disp Units', FloatType(), True),
StructField('Feat & Disp Units YA', FloatType(), True),
StructField('Feat w/o Disp Units', FloatType(), True),
StructField('Feat w/o Disp Units YA', FloatType(), True),
StructField('Disp w/o Feat Units', FloatType(), True),
StructField('Disp w/o Feat Units YA', FloatType(), True),
StructField('Price Decr Only Units', FloatType(), True),
StructField('Price Decr Only Units YA', FloatType(), True),
StructField('Feat & Disp Base Units', FloatType(), True),
StructField('Feat & Disp Base Units YA', FloatType(), True),
StructField('Feat w/o Disp Base Units', FloatType(), True),
StructField('Feat w/o Disp Base Units YA', FloatType(), True),
StructField('Disp w/o Feat Base Units', FloatType(), True),
StructField('Disp w/o Feat Base Units YA', FloatType(), True),
StructField('Price Decr Only Base Units', FloatType(), True),
StructField('Price Decr Only Base Units YA', FloatType(), True),
StructField('Price Decr Only Incr Units', FloatType(), True),
StructField('Price Decr Only Incr Units YA', FloatType(), True),
StructField('Feat & Disp Incr Units', FloatType(), True),
StructField('Feat & Disp Incr Units YA', FloatType(), True),
StructField('Feat w/o Disp Incr Units', FloatType(), True),
StructField('Feat w/o Disp Incr Units YA', FloatType(), True),
StructField('Disp w/o Feat Incr Units', FloatType(), True),
StructField('Disp w/o Feat Incr Units YA', FloatType(), True),
StructField('EQ', FloatType(), True),
StructField('EQ YA', FloatType(), True),
StructField('Units / Store Wks Selling', FloatType(), True),
StructField('Units / Store Wks Selling YA', FloatType(), True),
StructField('%ACV', FloatType(), True),
StructField('%ACV YA', FloatType(), True),
StructField('%ACV Reach', FloatType(), True),
StructField('%ACV Reach YA', FloatType(), True),
StructField('Any Promo %ACV Reach', FloatType(), True),
StructField('Any Promo %ACV Reach YA', FloatType(), True),
StructField('Feat w/o Disp %ACV Reach', FloatType(), True),
StructField('Feat w/o Disp %ACV Reach YA', FloatType(), True),
StructField('Disp w/o Feat %ACV Reach', FloatType(), True),
StructField('Disp w/o Feat %ACV Reach YA', FloatType(), True),
StructField('Feat & Disp %ACV Reach', FloatType(), True),
StructField('Feat & Disp %ACV Reach YA', FloatType(), True),
StructField('Price Decr Only %ACV Reach', FloatType(), True),
StructField('Price Decr Only %ACV Reach YA', FloatType(), True),
StructField('Price Decr Only %ACV', FloatType(), True),
StructField('Price Decr Only %ACV Chg YA', FloatType(), True),
StructField('Feat & Disp %ACV', FloatType(), True),
StructField('Feat & Disp %ACV YA', FloatType(), True),
StructField('Feat w/o Disp %ACV', FloatType(), True),
StructField('Feat w/o Disp %ACV YA', FloatType(), True),
StructField('Disp w/o Feat %ACV', FloatType(), True),
StructField('Disp w/o Feat %ACV YA', FloatType(), True),
StructField('No Promo %ACV', FloatType(), True),
StructField('No Promo %ACV YA', FloatType(), True),
StructField('No Promo %ACV Reach', FloatType(), True),
StructField('No Promo %ACV Reach YA', FloatType(), True),
StructField('Any Feat %ACV Reach', FloatType(), True),
StructField('Any Feat %ACV Reach YA', FloatType(), True),
StructField('Any Disp %ACV Reach', FloatType(), True),
StructField('Any Disp %ACV Reach YA', FloatType(), True),
StructField('Any Promo %ACV', FloatType(), True),
StructField('Any Promo %ACV YA', FloatType(), True),
StructField('TDP', FloatType(), True),
StructField('TDP YA', FloatType(), True),
StructField('Disp w/o Feat TDP', FloatType(), True),
StructField('Disp w/o Feat TDP YA', FloatType(), True),
StructField('Feat w/o Disp TDP', FloatType(), True),
StructField('Feat w/o Disp TDP YA', FloatType(), True),
StructField('Feat & Disp TDP', FloatType(), True),
StructField('Feat & Disp TDP YA', FloatType(), True),
StructField('Price Decr Only TDP', FloatType(), True),
StructField('Price Decr Only TDP YA', FloatType(), True),
StructField('Any Promo TDP', FloatType(), True),
StructField('Any Promo TDP YA', FloatType(), True),
StructField('First Wk Selling', FloatType(), True),
StructField('Number of Stores', FloatType(), True),
StructField('Number of Stores YA', FloatType(), True),
StructField('Number of Stores Selling', FloatType(), True),
StructField('Number of Stores Selling YA', FloatType(), True),
StructField('Number of Wks Selling', FloatType(), True),
StructField('Number of Wks Selling YA', FloatType(), True),
StructField('Avg # of Items', FloatType(), True),
StructField('Avg # of Items YA', FloatType(), True),
StructField('CWW of %ACV', FloatType(), True),
StructField('CWW of %ACV YA', FloatType(), True),
StructField('Any Promo CWW of %ACV', FloatType(), True),
StructField('Any Promo CWW of %ACV YA', FloatType(), True),
StructField('No Promo CWW of %ACV', FloatType(), True),
StructField('No Promo CWW of %ACV YA', FloatType(), True),
StructField('Feat w/o Disp CWW of %ACV', FloatType(), True),
StructField('Feat w/o Disp CWW of %ACV YA', FloatType(), True),
StructField('Disp w/o Feat CWW of %ACV', FloatType(), True),
StructField('Disp w/o Feat CWW of %ACV YA', FloatType(), True),
StructField('Feat & Disp CWW of %ACV', FloatType(), True),
StructField('Feat & Disp CWW of %ACV YA', FloatType(), True),
StructField('Price Decr Only CWW of %ACV', FloatType(), True),
StructField('Price Decr Only CWW of %ACV YA', FloatType(), True)
])

# COMMAND ----------

new_column_names = [
    'Geography_Level',
    'PERIODS',
    'Brand',
    'UPC',
    'product_description',
    'Brand_Position',
    'level_3',
    'category',
    'subcategory',
    'PACK_SIZE',
    'PACK_TYPE',
    'size',
    'form',
    'functional_ingredient',
    'health_focus',
    'labeled_organic',
    'Flavor',
    'storage',
    'packaging',
    'product_type',
    'dollars',
    'yago_dollars',
    'dollars_promo_any',
    'yago_dollars_promo_any',
    'dollars_base',
    'yago_dollars_base',
    'dollars_incremental',
    'yago_dollars_incremental',
    'dollars_base_promo_any',
    'yago_dollars_base_promo_any',
    'dollars_promo_no',
    'yago_dollars_promo_no',
    'dollars_feat_only',
    'yago_dollars_feat_only',
    'dollars_disp_only',
    'yago_dollars_disp_only',
    'dollars_feat_disp',
    'yago_dollars_feat_disp',
    'dollars_base_feat_disp',
    'yago_dollars_base_feat_disp',
    'dollars_base_feat_only',
    'yago_dollars_base_feat_only',
    'dollars_base_disp_only',
    'yago_dollars_base_disp_only',
    'dollars_tpr_only',
    'yago_dollars_tpr_only',
    'dollars_base_tpr_only',
    'yago_dollars_base_tpr_only',
    'dollars_incremental_tpr_only',
    'yago_dollars_incremental_tpr_only',
    'dollars_incremental_feat_and_disp',
    'yago_dollars_incremental_feat_and_disp',
    'dollars_incremental_feat_only',
    'yago_dollars_incremental_feat_only',
    'dollars_incremental_disp_only',
    'yago_dollars_incremental_disp_only',
    'average_weekly_dollars_per_store_selling',
    'yago_average_weekly_dollars_per_store_selling',
    'units',
    'yago_units',
    'units_base',
    'yago_units_base',
    'yago_units_incremental',
    'units_incremental',
    'units_promo_any',
    'yago_units_promo_any',
    'units_base_promo_any',
    'yago_units_base_promo_any',
    'units_promo_no',
    'yago_units_promo_no',
    'units_feat_disp',
    'yago_units_feat_disp',
    'units_feat_only',
    'yago_units_feat_only',
    'units_disp_only',
    'yago_units_disp_only',
    'units_tpr_only',
    'yago_units_tpr_only',
    'units_base_feat_disp',
    'yago_units_base_feat_disp',
    'units_base_feat_only',
    'yago_units_base_feat_only',
    'units_base_disp_only',
    'yago_units_base_disp_only',
    'units_base_tpr_only',
    'yago_units_base_tpr_only',
    'units_incremental_tpr_only',
    'yago_units_incremental_tpr_only',
    'units_incremental_feat_and_disp',
    'yago_units_incremental_feat_and_disp',
    'units_incremental_feat_only',
    'yago_units_incremental_feat_only',
    'units_incremental_disp_only',
    'yago_units_incremental_disp_only',
    'eq_units',
    'yago_eq_units',
    'average_weekly_units_per_store_selling',
    'yago_average_weekly_units_per_store_selling',
    'pct_acv_avg',
    'yago_pct_acv_avg',
    'pct_acv_max',
    'yago_pct_acv_max',
    'pct_acv_promo_any',
    'yago_pct_acv_promo_any',
    'pct_acv_max_feat_only',
    'yago_pct_acv_max_feat_only',
    'pct_acv_max_disp_only',
    'yago_pct_acv_max_disp_only',
    'pct_acv_max_feat_disp',
    'yago_pct_acv_max_feat_disp',
    'pct_acv_max_tpr_only',
    'yago_pct_acv_max_tpr_only',
    'pct_acv_tpr_only',
    'yago_pct_acv_tpr_only',
    'pct_acv_feat_disp',
    'yago_pct_acv_feat_disp',
    'pct_acv_feat_only',
    'yago_pct_acv_feat_only',
    'pct_acv_disp_only',
    'yago_pct_acv_disp_only',
    'pct_acv_promo_no',
    'yago_pct_acv_promo_no',
    'pct_acv_max_promo_no',
    'yago_pct_acv_max_promo_no',
    'pct_acv_max_feat_any',
    'yago_pct_acv_max_feat_any',
    'pct_acv_max_disp_any',
    'yago_pct_acv_max_disp_any',
    'pct_acv_max_promo_any',
    'yago_pct_acv_max_promo_any',
    'tdp',
    'yago_tdp',
    'tdp_disp_only',
    'yago_tdp_disp_only',
    'tdp_feat_only',
    'yago_tdp_feat_only',
    'tdp_feat_disp',
    'yago_tdp_feat_disp',
    'tdp_tpr_only',
    'yago_tdp_tpr_only',
    'tdp_promo_any',
    'yago_tdp_promo_any',
    'number_of_stores',
    'yago_number_of_stores',
    'number_of_stores_selling',
    'yago_number_of_stores_selling',
    'weeks_selling',
    'yago_weeks_selling',
    'average_items_carried',
    'yago_average_items_carried',
    'weighted_weeks',
    'yago_weighted_weeks',
    'weighted_weeks_promo_any',
    'yago_weighted_weeks_promo_any',
    'weighted_weeks_promo_no',
    'yago_weighted_weeks_promo_no',
    'weighted_weeks_feat_only',
    'yago_weighted_weeks_feat_only',
    'weighted_weeks_disp_only',
    'yago_weighted_weeks_disp_only',
    'weighted_weeks_feat_disp',
    'yago_weighted_weeks_feat_disp',
    'weighted_weeks_tpr_only',
    'yago_weighted_weeks_tpr_only'
]

# COMMAND ----------


def transformData():
    #path = os.environ.get('BLOB_BASE_SPINS_WEEKLY_WITH_YAGO')
    #dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    #in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    #out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    #log_container = os.environ.get('LOG_CONTAINER')
    #log_file = os.environ.get('LOG_FILE')
    
    path = "spins/DAAP_REPORT"
    dl_connection = "DefaultEndpointsProtocol=https;AccountName=dlbelivdataprod;AccountKey=RvATTFM6WOKosdVRYx6750rySSj/zbsCKnyPULftDECHzO+WLofKo8Dez8tN0BOXLlzqliSEUBhR+AStIW7Rwg==;EndpointSuffix=core.windows.net"
    in_container = "zona-crudos"
    out_container = "zona-procesados"
    log_container = "logs"
    log_file = "log_"

    #actual_date = datetime.today().strftime('%Y/%m/%d')
    actual_date ='2024/02/21'
    print(actual_date)

    log = GlobalLog(None, 'Spins Weekly With Yago from Nielsen Report', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)
    log.info('Inicio de Procesamiento Spins Weekly With Yago', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark() 
    clean_process.extactFilePandas(path)
    clean_process.processData(path) 
   

    log.info('Fin de Procesamiento Spins Weekly With Yago', ignore=False)

# COMMAND ----------

transformData()

# COMMAND ----------


