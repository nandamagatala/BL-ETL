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

from typing import Dict, Any, Optional
from datetime import datetime
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, when
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, DateType, LongType
from librarytools import GlobalLog

# COMMAND ----------

class CleanProcess():
    def __init__(self, dl_connection: str, in_container: str, out_container: str, actual_date: str, globallog: GlobalLog):
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in dl_connection.split(';')) }
        self.storage_account_name = dl_connection_dict['AccountName']
        self.storage_account_access_key = dl_connection_dict['AccountKey']
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.globallog = globallog

    def configureSpark(self):
        try:
            spark.conf.set(
                f'fs.azure.account.key.{self.storage_account_name}.dfs.core.windows.net',
                self.storage_account_access_key
            )
        except Exception as e:
            self.globallog.error(
                f'Error al configurar spark', optExcInfo=sys.exc_info())
            
    def extractFiles(self, path: str, file_type: str, schema: str = None, opts: Optional[Dict[str, Any]] = None) -> DataFrame:
        try:
            file_path = f'abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/{self.actual_date}'
            return spark.read.options(**opts).load(file_path, format=file_type, schema=schema)
        except Exception as e:
            self.globallog.error(
                f'Error al obtener los documentos del container {self.in_container}', optExcInfo=sys.exc_info(), exit=False)
    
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
            df.write.parquet(file_path, mode='overwrite')
        except Exception as e:
            self.globallog.error(
                f'Error al guardar {path}', optExcInfo=sys.exc_info())

# COMMAND ----------

schema = StructType([
    StructField('DATA_SOURCE', StringType(), True),	
    StructField('DAAP_UPC', StringType(), True),	
    StructField('PRODUCT_DESCRIPTION', StringType(), True),	
    StructField('DAAP_BRAND', StringType(), True),	
    StructField('DAAP_PARENT_COMPANY', StringType(), True),	
    StructField('COMPANY', StringType(), True),	
    StructField('FLAVOR', StringType(), True),	
    StructField('LABELED_ORGANIC', StringType(), True),	
    StructField('PACK_COUNT', IntegerType(), True),	
    StructField('PACKAGING', StringType(), True),	
    StructField('POSITIONING_GROUP', StringType(), True),	
    StructField('SPINS_DEPARTMENT', StringType(), True),	
    StructField('SPINS_CATEGORY', StringType(), True),	
    StructField('SPINS_SUBCATEGORY', StringType(), True),	
    StructField('GEOGRAPHY', StringType(), True),	
    StructField('DAAP_GEO_GROUP', StringType(), True),	
    StructField('DAAP_GEO_LEVEL', StringType(), True),	
    StructField('LATEST_WEEK', DateType(), True),	
    StructField('FIRST_WEEK_SOLD', DateType(), True),	
    StructField('LAST_WEEK_SOLD', DateType(), True),	
    StructField('DEPARTMENT', StringType(), True),	
    StructField('CATEGORY', StringType(), True),	
    StructField('SUBCATEGORY', StringType(), True),	
    StructField('BRAND', StringType(), True),	
    StructField('BRAND_POSITION', StringType(), True),	
    StructField('PARENT_COMPANY', StringType(), True),	
    StructField('TOTAL_UNIVERSE', IntegerType(), True),	
    StructField('LEVEL_3', StringType(), True),	
    StructField('SIZE', FloatType(), True),	
    StructField('FORM', StringType(), True),	
    StructField('FUNCTIONAL_INGREDIENT', StringType(), True),	
    StructField('HEALTH_FOCUS', StringType(), True),	
    StructField('WFDS_CATEGORY', StringType(), True),	
    StructField('WFDS_SUBCATEGORY', StringType(), True),	
    StructField('UNIT_OF_MEASURE', StringType(), True),	
    StructField('PRODUCT_TYPE', StringType(), True),	
    StructField('TIME_FRAME', StringType(), True),	
    StructField('DOLLARS', FloatType(), True),	
    StructField('DOLLARS_BASE', FloatType(), True),	
    StructField('DOLLARS_INCREMENTAL', FloatType(), True),	
    StructField('DOLLARS_PROMO_ANY', FloatType(), True),	
    StructField('DOLLARS_PROMO_NO', FloatType(), True),	
    StructField('DOLLARS_FEAT_ONLY', FloatType(), True),	
    StructField('DOLLARS_DISP_ONLY', FloatType(), True),	
    StructField('DOLLARS_FEAT_DISP', FloatType(), True),	
    StructField('DOLLARS_TPR_ONLY', FloatType(), True),	
    StructField('UNITS', FloatType(), True),	
    StructField('UNITS_BASE', FloatType(), True),	
    StructField('UNITS_INCREMENTAL', FloatType(), True),	
    StructField('UNITS_PROMO_ANY', FloatType(), True),	
    StructField('UNITS_PROMO_NO', FloatType(), True),	
    StructField('UNITS_FEAT_ONLY', FloatType(), True),	
    StructField('UNITS_DISP_ONLY', FloatType(), True),	
    StructField('UNITS_FEAT_DISP', FloatType(), True),	
    StructField('UNITS_TPR_ONLY', FloatType(), True),	
    StructField('PCT_ACV_MAX', FloatType(), True),	
    StructField('PCT_ACV_AVG', FloatType(), True),	
    StructField('PCT_ACV_PROMO_ANY', FloatType(), True),	
    StructField('PCT_ACV_FEAT_ONLY', FloatType(), True),	
    StructField('PCT_ACV_DISP_ONLY', FloatType(), True),	
    StructField('PCT_ACV_FEAT_DISP', FloatType(), True),	
    StructField('PCT_ACV_TPR_ONLY', FloatType(), True),	
    StructField('DOLLARS_BASE_PROMO_ANY', FloatType(), True),	
    StructField('UNITS_BASE_PROMO_ANY', FloatType(), True),	
    StructField('DOLLARS_INCREMENTAL_PROMO_ANY', FloatType(), True),	
    StructField('UNITS_INCREMENTAL_PROMO_ANY', FloatType(), True),	
    StructField('DOLLAR_BASE_FEAT_DISP', FloatType(), True),	
    StructField('DOLLAR_BASE_FEAT_ONLY', FloatType(), True),	
    StructField('DOLLAR_BASE_DISP_ONLY', FloatType(), True),	
    StructField('DOLLAR_BASE_TPR_ONLY', FloatType(), True),	
    StructField('DOLLARS_INCREMENTAL_FEAT_AND_DISP', FloatType(), True),	
    StructField('DOLLARS_INCREMENTAL_FEAT_ONLY', FloatType(), True),	
    StructField('DOLLARS_INCREMENTAL_DISP_ONLY', FloatType(), True),	
    StructField('DOLLARS_TPR_ONLY_INCREMENTAL', FloatType(), True),	
    StructField('UNITS_BASE_FEAT_DISP', FloatType(), True),	
    StructField('UNITS_BASE_FEAT_ONLY', FloatType(), True),	
    StructField('UNITS_BASE_DISP_ONLY', FloatType(), True),	
    StructField('UNITS_BASE_TPR_ONLY', FloatType(), True),	
    StructField('UNITS_INCREMENTAL_FEAT_AND_DISP', FloatType(), True),	
    StructField('UNITS_INCREMENTAL_FEAT_ONLY', FloatType(), True),	
    StructField('UNITS_INCREMENTAL_DISP_ONLY', FloatType(), True),	
    StructField('UNITS_INCREMENTAL_TPR_ONLY', FloatType(), True),	
    StructField('DOLLARS_PROMO_ANY_DERIVED', FloatType(), True),	
    StructField('UNITS_PROMO_ANY_DERIVED', FloatType(), True),	
    StructField('DOLLARS_BASE_PROMO_ANY_DERIVED', FloatType(), True),	
    StructField('UNITS_BASE_PROMO_ANY_DERIVED', FloatType(), True),	
    StructField('DOLLARS_INCREMENTAL_DERIVED', FloatType(), True),	
    StructField('UNITS_INCREMENTAL_DERIVED', FloatType(), True),	
    StructField('EQ_UNITS', FloatType(), True),	
    StructField('TDP', FloatType(), True),	
    StructField('TDP_DISP_ONLY', FloatType(), True),	
    StructField('TDP_FEAT_DISP', FloatType(), True),	
    StructField('TDP_FEAT_ONLY', FloatType(), True),	
    StructField('TDP_TPR_ONLY', FloatType(), True),	
    StructField('TDP_QUAL', FloatType(), True),	
    StructField('TDP_PROMO_ANY', FloatType(), True),	
    StructField('PCT_ACV_PROMO_NO', FloatType(), True),	
    StructField('WEIGHTED_WEEKS', FloatType(), True),	
    StructField('WEIGHTED_WEEKS_PROMO_ANY', FloatType(), True),	
    StructField('WEIGHTED_WEEKS_PROMO_NO', FloatType(), True),	
    StructField('WEIGHTED_WEEKS_FEAT_ONLY', FloatType(), True),	
    StructField('WEIGHTED_WEEKS_DISP_ONLY', FloatType(), True),	
    StructField('WEIGHTED_WEEKS_FEAT_DISP', FloatType(), True),	
    StructField('WEIGHTED_WEEKS_TPR_ONLY', FloatType(), True),	
    StructField('NUMBER_OF_STORES', FloatType(), True),	
    StructField('NUMBER_OF_STORES_SELLING', FloatType(), True),	
    StructField('WEEKS_SELLING', IntegerType(), True),	
    StructField('HOUSEHOLD', IntegerType(), True),	
    StructField('POPULATION', IntegerType(), True),	
    StructField('PCT_ACV_MAX_PROMO_NO', FloatType(), True),	
    StructField('AVERAGE_WEEKLY_DOLLARS_PER_STORE_SELLING', FloatType(), True),	
    StructField('AVERAGE_WEEKLY_UNITS_PER_STORE_SELLING', FloatType(), True),	
    StructField('AVERAGE_ITEMS_CARRIED', FloatType(), True),	
    StructField('PCT_ACV_MAX_TPR_ONLY', FloatType(), True),	
    StructField('PCT_ACV_MAX_FEAT_ONLY', FloatType(), True),	
    StructField('PCT_ACV_MAX_DISP_ONLY', FloatType(), True),	
    StructField('PCT_ACV_MAX_FEAT_DISP', FloatType(), True),	
    StructField('PCT_ACV_MAX_FEAT_ANY', FloatType(), True),	
    StructField('PCT_ACV_MAX_DISP_ANY', FloatType(), True),	
    StructField('PCT_ACV_MAX_PROMO_ANY', FloatType(), True),	
    StructField('YAGO_DOLLARS', FloatType(), True),	
    StructField('YAGO_DOLLARS_BASE', FloatType(), True),	
    StructField('YAGO_DOLLARS_INCREMENTAL', FloatType(), True),	
    StructField('YAGO_DOLLARS_PROMO_ANY', FloatType(), True),	
    StructField('YAGO_DOLLARS_PROMO_NO', FloatType(), True),	
    StructField('YAGO_DOLLARS_FEAT_ONLY', FloatType(), True),	
    StructField('YAGO_DOLLARS_DISP_ONLY', FloatType(), True),	
    StructField('YAGO_DOLLARS_FEAT_DISP', FloatType(), True),	
    StructField('YAGO_DOLLARS_TPR_ONLY', FloatType(), True),	
    StructField('YAGO_UNITS', FloatType(), True),	
    StructField('YAGO_UNITS_BASE', FloatType(), True),	
    StructField('YAGO_UNITS_INCREMENTAL', FloatType(), True),	
    StructField('YAGO_UNITS_PROMO_ANY', FloatType(), True),	
    StructField('YAGO_UNITS_PROMO_NO', FloatType(), True),	
    StructField('YAGO_UNITS_FEAT_ONLY', FloatType(), True),	
    StructField('YAGO_UNITS_DISP_ONLY', FloatType(), True),	
    StructField('YAGO_UNITS_FEAT_DISP', FloatType(), True),	
    StructField('YAGO_UNITS_TPR_ONLY', FloatType(), True),	
    StructField('YAGO_PCT_ACV_MAX', FloatType(), True),	
    StructField('YAGO_PCT_ACV_AVG', FloatType(), True),	
    StructField('YAGO_PCT_ACV_PROMO_ANY', FloatType(), True),	
    StructField('YAGO_PCT_ACV_FEAT_ONLY', FloatType(), True),	
    StructField('YAGO_PCT_ACV_DISP_ONLY', FloatType(), True),	
    StructField('YAGO_PCT_ACV_FEAT_DISP', FloatType(), True),	
    StructField('YAGO_PCT_ACV_TPR_ONLY', FloatType(), True),	
    StructField('YAGO_DOLLARS_BASE_PROMO_ANY', FloatType(), True),	
    StructField('YAGO_UNITS_BASE_PROMO_ANY', FloatType(), True),	
    StructField('YAGO_DOLLARS_INCREMENTAL_PROMO_ANY', FloatType(), True),	
    StructField('YAGO_UNITS_INCREMENTAL_PROMO_ANY', FloatType(), True),	
    StructField('YAGO_DOLLAR_BASE_FEAT_DISP', FloatType(), True),	
    StructField('YAGO_DOLLAR_BASE_FEAT_ONLY', FloatType(), True),	
    StructField('YAGO_DOLLAR_BASE_DISP_ONLY', FloatType(), True),	
    StructField('YAGO_DOLLAR_BASE_TPR_ONLY', FloatType(), True),	
    StructField('YAGO_DOLLARS_INCREMENTAL_FEAT_AND_DISP', FloatType(), True),	
    StructField('YAGO_DOLLARS_INCREMENTAL_FEAT_ONLY', FloatType(), True),	
    StructField('YAGO_DOLLARS_INCREMENTAL_DISP_ONLY', FloatType(), True),	
    StructField('YAGO_DOLLARS_TPR_ONLY_INCREMENTAL', FloatType(), True),	
    StructField('YAGO_UNITS_BASE_FEAT_DISP', FloatType(), True),	
    StructField('YAGO_UNITS_BASE_FEAT_ONLY', FloatType(), True),	
    StructField('YAGO_UNITS_BASE_DISP_ONLY', FloatType(), True),	
    StructField('YAGO_UNITS_BASE_TPR_ONLY', FloatType(), True),	
    StructField('YAGO_UNITS_INCREMENTAL_FEAT_AND_DISP', FloatType(), True),	
    StructField('YAGO_UNITS_INCREMENTAL_FEAT_ONLY', FloatType(), True),	
    StructField('YAGO_UNITS_INCREMENTAL_DISP_ONLY', FloatType(), True),	
    StructField('YAGO_UNITS_INCREMENTAL_TPR_ONLY', FloatType(), True),	
    StructField('YAGO_DOLLARS_PROMO_ANY_DERIVED', FloatType(), True),	
    StructField('YAGO_UNITS_PROMO_ANY_DERIVED', FloatType(), True),	
    StructField('YAGO_DOLLARS_BASE_PROMO_ANY_DERIVED', FloatType(), True),	
    StructField('YAGO_UNITS_BASE_PROMO_ANY_DERIVED', FloatType(), True),	
    StructField('YAGO_DOLLARS_INCREMENTAL_DERIVED', FloatType(), True),	
    StructField('YAGO_UNITS_INCREMENTAL_DERIVED', FloatType(), True),	
    StructField('YAGO_EQ_UNITS', FloatType(), True),	
    StructField('YAGO_TDP', FloatType(), True),	
    StructField('YAGO_TDP_DISP_ONLY', FloatType(), True),	
    StructField('YAGO_TDP_FEAT_DISP', FloatType(), True),	
    StructField('YAGO_TDP_FEAT_ONLY', FloatType(), True),	
    StructField('YAGO_TDP_TPR_ONLY', FloatType(), True),	
    StructField('YAGO_TDP_QUAL', FloatType(), True),	
    StructField('YAGO_TDP_PROMO_ANY', FloatType(), True),	
    StructField('YAGO_PCT_ACV_PROMO_NO', FloatType(), True),	
    StructField('YAGO_WEIGHTED_WEEKS', FloatType(), True),	
    StructField('YAGO_WEIGHTED_WEEKS_PROMO_ANY', FloatType(), True),	
    StructField('YAGO_WEIGHTED_WEEKS_PROMO_NO', FloatType(), True),	
    StructField('YAGO_WEIGHTED_WEEKS_FEAT_ONLY', FloatType(), True),	
    StructField('YAGO_WEIGHTED_WEEKS_DISP_ONLY', FloatType(), True),	
    StructField('YAGO_WEIGHTED_WEEKS_FEAT_DISP', FloatType(), True),	
    StructField('YAGO_WEIGHTED_WEEKS_TPR_ONLY', FloatType(), True),	
    StructField('YAGO_NUMBER_OF_STORES', FloatType(), True),	
    StructField('YAGO_NUMBER_OF_STORES_SELLING', FloatType(), True),	
    StructField('YAGO_WEEKS_SELLING', IntegerType(), True),	
    StructField('YAGO_HOUSEHOLD', IntegerType(), True),	
    StructField('YAGO_POPULATION', IntegerType(), True),	
    StructField('YAGO_PCT_ACV_MAX_PROMO_NO', FloatType(), True),	
    StructField('YAGO_AVERAGE_WEEKLY_DOLLARS_PER_STORE_SELLING', FloatType(), True),	
    StructField('YAGO_AVERAGE_WEEKLY_UNITS_PER_STORE_SELLING', FloatType(), True),	
    StructField('YAGO_AVERAGE_ITEMS_CARRIED', FloatType(), True),	
    StructField('YAGO_PCT_ACV_MAX_TPR_ONLY', FloatType(), True),	
    StructField('YAGO_PCT_ACV_MAX_FEAT_ONLY', FloatType(), True),	
    StructField('YAGO_PCT_ACV_MAX_DISP_ONLY', FloatType(), True),	
    StructField('YAGO_PCT_ACV_MAX_FEAT_DISP', FloatType(), True),	
    StructField('YAGO_PCT_ACV_MAX_FEAT_ANY', FloatType(), True),	
    StructField('YAGO_PCT_ACV_MAX_DISP_ANY', FloatType(), True),	
    StructField('YAGO_PCT_ACV_MAX_PROMO_ANY', FloatType(), True),	
    StructField('PP_DOLLARS', FloatType(), True),	
    StructField('PP_DOLLARS_BASE', FloatType(), True),	
    StructField('PP_DOLLARS_INCREMENTAL', FloatType(), True),	
    StructField('PP_DOLLARS_PROMO_ANY', FloatType(), True),	
    StructField('PP_DOLLARS_PROMO_NO', FloatType(), True),	
    StructField('PP_DOLLARS_FEAT_ONLY', FloatType(), True),	
    StructField('PP_DOLLARS_DISP_ONLY', FloatType(), True),	
    StructField('PP_DOLLARS_FEAT_DISP', FloatType(), True),	
    StructField('PP_DOLLARS_TPR_ONLY', FloatType(), True),	
    StructField('PP_UNITS', FloatType(), True),	
    StructField('PP_UNITS_BASE', FloatType(), True),	
    StructField('PP_UNITS_INCREMENTAL', FloatType(), True),	
    StructField('PP_UNITS_PROMO_ANY', FloatType(), True),	
    StructField('PP_UNITS_PROMO_NO', FloatType(), True),	
    StructField('PP_UNITS_FEAT_ONLY', FloatType(), True),	
    StructField('PP_UNITS_DISP_ONLY', FloatType(), True),	
    StructField('PP_UNITS_FEAT_DISP', FloatType(), True),	
    StructField('PP_UNITS_TPR_ONLY', FloatType(), True),	
    StructField('PP_PCT_ACV_MAX', FloatType(), True),	
    StructField('PP_PCT_ACV_AVG', FloatType(), True),	
    StructField('PP_PCT_ACV_PROMO_ANY', FloatType(), True),	
    StructField('PP_PCT_ACV_FEAT_ONLY', FloatType(), True),	
    StructField('PP_PCT_ACV_DISP_ONLY', FloatType(), True),	
    StructField('PP_PCT_ACV_FEAT_DISP', FloatType(), True),	
    StructField('PP_PCT_ACV_TPR_ONLY', FloatType(), True),	
    StructField('PP_DOLLARS_BASE_PROMO_ANY', FloatType(), True),	
    StructField('PP_UNITS_BASE_PROMO_ANY', FloatType(), True),	
    StructField('PP_DOLLARS_INCREMENTAL_PROMO_ANY', FloatType(), True),	
    StructField('PP_UNITS_INCREMENTAL_PROMO_ANY', FloatType(), True),	
    StructField('PP_DOLLAR_BASE_FEAT_DISP', FloatType(), True),	
    StructField('PP_DOLLAR_BASE_FEAT_ONLY', FloatType(), True),	
    StructField('PP_DOLLAR_BASE_DISP_ONLY', FloatType(), True),	
    StructField('PP_DOLLAR_BASE_TPR_ONLY', FloatType(), True),	
    StructField('PP_DOLLARS_INCREMENTAL_FEAT_AND_DISP', FloatType(), True),	
    StructField('PP_DOLLARS_INCREMENTAL_FEAT_ONLY', FloatType(), True),	
    StructField('PP_DOLLARS_INCREMENTAL_DISP_ONLY', FloatType(), True),	
    StructField('PP_DOLLARS_TPR_ONLY_INCREMENTAL', FloatType(), True),	
    StructField('PP_UNITS_BASE_FEAT_DISP', FloatType(), True),	
    StructField('PP_UNITS_BASE_FEAT_ONLY', FloatType(), True),	
    StructField('PP_UNITS_BASE_DISP_ONLY', FloatType(), True),	
    StructField('PP_UNITS_BASE_TPR_ONLY', FloatType(), True),	
    StructField('PP_UNITS_INCREMENTAL_FEAT_AND_DISP', FloatType(), True),	
    StructField('PP_UNITS_INCREMENTAL_FEAT_ONLY', FloatType(), True),	
    StructField('PP_UNITS_INCREMENTAL_DISP_ONLY', FloatType(), True),	
    StructField('PP_UNITS_INCREMENTAL_TPR_ONLY', FloatType(), True),	
    StructField('PP_DOLLARS_PROMO_ANY_DERIVED', FloatType(), True),	
    StructField('PP_UNITS_PROMO_ANY_DERIVED', FloatType(), True),	
    StructField('PP_DOLLARS_BASE_PROMO_ANY_DERIVED', FloatType(), True),	
    StructField('PP_UNITS_BASE_PROMO_ANY_DERIVED', FloatType(), True),	
    StructField('PP_DOLLARS_INCREMENTAL_DERIVED', FloatType(), True),	
    StructField('PP_UNITS_INCREMENTAL_DERIVED', FloatType(), True),	
    StructField('PP_EQ_UNITS', FloatType(), True),	
    StructField('PP_TDP', FloatType(), True),	
    StructField('PP_TDP_DISP_ONLY', FloatType(), True),	
    StructField('PP_TDP_FEAT_DISP', FloatType(), True),	
    StructField('PP_TDP_FEAT_ONLY', FloatType(), True),	
    StructField('PP_TDP_TPR_ONLY', FloatType(), True),	
    StructField('PP_TDP_QUAL', FloatType(), True),	
    StructField('PP_TDP_PROMO_ANY', FloatType(), True),	
    StructField('PP_PCT_ACV_PROMO_NO', FloatType(), True),	
    StructField('PP_WEIGHTED_WEEKS', FloatType(), True),	
    StructField('PP_WEIGHTED_WEEKS_PROMO_ANY', FloatType(), True),	
    StructField('PP_WEIGHTED_WEEKS_PROMO_NO', FloatType(), True),	
    StructField('PP_WEIGHTED_WEEKS_FEAT_ONLY', FloatType(), True),	
    StructField('PP_WEIGHTED_WEEKS_DISP_ONLY', FloatType(), True),	
    StructField('PP_WEIGHTED_WEEKS_FEAT_DISP', FloatType(), True),	
    StructField('PP_WEIGHTED_WEEKS_TPR_ONLY', FloatType(), True),	
    StructField('PP_NUMBER_OF_STORES', FloatType(), True),	
    StructField('PP_NUMBER_OF_STORES_SELLING', FloatType(), True),	
    StructField('PP_WEEKS_SELLING', IntegerType(), True),	
    StructField('PP_HOUSEHOLD', IntegerType(), True),	
    StructField('PP_POPULATION', IntegerType(), True),	
    StructField('PP_PCT_ACV_MAX_PROMO_NO', FloatType(), True),	
    StructField('PP_AVERAGE_WEEKLY_DOLLARS_PER_STORE_SELLING', FloatType(), True),	
    StructField('PP_AVERAGE_WEEKLY_UNITS_PER_STORE_SELLING', FloatType(), True),	
    StructField('PP_AVERAGE_ITEMS_CARRIED', FloatType(), True),	
    StructField('PP_PCT_ACV_MAX_TPR_ONLY', FloatType(), True),	
    StructField('PP_PCT_ACV_MAX_FEAT_ONLY', FloatType(), True),	
    StructField('PP_PCT_ACV_MAX_DISP_ONLY', FloatType(), True),	
    StructField('PP_PCT_ACV_MAX_FEAT_DISP', FloatType(), True),	
    StructField('PP_PCT_ACV_MAX_FEAT_ANY', FloatType(), True),	
    StructField('PP_PCT_ACV_MAX_DISP_ANY', FloatType(), True),	
    StructField('PP_PCT_ACV_MAX_PROMO_ANY', FloatType(), True),	
    StructField('PCT_STORES_SELLING', FloatType(), True),	
    StructField('YAGO_PCT_STORES_SELLING', FloatType(), True),	
    StructField('PP_PCT_STORES_SELLING', FloatType(), True),	
    StructField('MARKDOWN_DOLLARS', FloatType(), True),	
    StructField('MARKDOWN_DOLLARS_FEAT_DISP', FloatType(), True),	
    StructField('MARKDOWN_DOLLARS_FEAT_ONLY', FloatType(), True),	
    StructField('MARKDOWN_DOLLARS_DISP_ONLY', FloatType(), True),	
    StructField('MARKDOWN_DOLLARS_TPR_ONLY', FloatType(), True),	
    StructField('YAGO_MARKDOWN_DOLLARS', FloatType(), True),	
    StructField('YAGO_MARKDOWN_DOLLARS_FEAT_DISP', FloatType(), True),	
    StructField('YAGO_MARKDOWN_DOLLARS_FEAT_ONLY', FloatType(), True),	
    StructField('YAGO_MARKDOWN_DOLLARS_DISP_ONLY', FloatType(), True),	
    StructField('YAGO_MARKDOWN_DOLLARS_TPR_ONLY', FloatType(), True),	
    StructField('PP_MARKDOWN_DOLLARS', FloatType(), True),	
    StructField('PP_MARKDOWN_DOLLARS_FEAT_DISP', FloatType(), True),	
    StructField('PP_MARKDOWN_DOLLARS_FEAT_ONLY', FloatType(), True),	
    StructField('PP_MARKDOWN_DOLLARS_DISP_ONLY', FloatType(), True),	
    StructField('PP_MARKDOWN_DOLLARS_TPR_ONLY', FloatType(), True)
])

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_SPINS_WRK_AGG')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog(None, 'Spins', dl_connection, log_container, log_file, out_container, 'Spins')

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento spins agg', ignore=False)
    
    #Se configura spark
    clean_process.configureSpark()

    #Se extrae, procesa y guarda spins agg
    df = clean_process.extractFiles(path, 'csv', schema, {
        'header': True
    })

    if df:
        df = clean_process.dfLowerColumnNames(df)
        
        # Se agrega la columna calculada product_universe
        df = df.select(
            when(df.positioning_group.isin(
                ['NATURAL - STANDARDS', 'SPECIALTY NATURAL', 'NATURALLY PERCEIVED', 'CONVENTIONAL NATURAL']
                ), 'NPI')
            .when(df.positioning_group.isin(
                ['SPECIALTY GOURMET', 'SPECIALTY CONVENTIONAL', 'CONVENTIONAL FUNCTIONAL', 'CONVENTIONAL NATURAL PERCEIVED']
                ), 'HWI')
            .otherwise('TPL').alias('product_universe'),
            *[c for c in df.columns]
        )

        df = clean_process.dfAddRequiredColumns(df, 'latest_week')
        clean_process.saveFile(df, path)
    else:
        msg = f'No hay ningún archivo en {in_container} para guardar en {out_container}'
        print(msg)
        log.info(msg, ignore=False)

    log.info('Fin de Procesamiento spins agg', ignore=False)

# COMMAND ----------

transformData()
