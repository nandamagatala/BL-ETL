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

from typing import Dict, Any, Optional, List
from datetime import datetime
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, when, concat_ws, col, base64, split, element_at, regexp_replace, upper
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, LongType, ByteType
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

    def extractFiles(self, path: str, file_type: str, schema: str = None, opts: Optional[Dict[str, Any]] = {}) -> DataFrame:
        try:
            file_path = f'abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/{self.actual_date}'
            return spark.read.options(**opts).load(file_path, format=file_type, schema=schema)
        except Exception as e:
            self.globallog.error(
                f'Error al obtener los documentos del container {self.in_container}', optExcInfo=sys.exc_info())

    def extractFilesWithoutDate(self, path: str, file_type: str, schema: str = None, opts: Optional[Dict[str, Any]] = {}) -> DataFrame:
        try:
            #{self.actual_date}
            file_path = f'abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/'
            return spark.read.options(**opts).load(file_path, format=file_type, schema=schema)
        except Exception as e:
            self.globallog.error(
                f'Error al obtener los documentos del container {self.in_container}', optExcInfo=sys.exc_info())

    def dfAddRequiredColumns(self, df: DataFrame, year_column: Optional[str] = None, last_updated: bool = False) -> DataFrame:
        try:
            calculatedColumns = [
                # ingest_date
                to_date(lit(self.actual_date), 'y/M/d').alias('ingest_date'),
                # year
                lit(year(df[year_column])).cast(LongType()).alias('year') 
                if year_column else 
                year(to_date(lit(self.actual_date), 'y/M/d')).cast(LongType()).alias('year'),
                # last_updated                
                lit(1).cast(ByteType()).alias('last_updated') 
                if last_updated else 
                None,
            ]
            df = df.select(
                *[c for c in df.columns],
                *[c for c in calculatedColumns if c is not None],
            )
            return df
        except Exception as e:
            self.globallog.error(
                f'Error al agregar los campos requeridos', optExcInfo=sys.exc_info()) 

    def dfChangeColumnNames(self, df: DataFrame, new_column_names: List[str]) -> DataFrame:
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
    StructField('País', StringType(), True), # country
    StructField('Categoría', StringType(), True), # category
    StructField('Segmento', StringType(), True),  # segment
    StructField('Posición', StringType(), True), # position
    StructField('Share of Market', DoubleType(), True), # market_share
    StructField('Share of Segment', DoubleType(), True), # segment_share
    StructField('PTC-Price to Consumer x U', DoubleType(), True), # ptc_per_unit
    StructField('Precio Promedio PTC x U', DoubleType(), True),
    StructField('Precio Promedio PTC x U - DTT', DoubleType(), True),
    StructField('PTR-Price to Retail x Cj', DoubleType(), True),
    StructField('Marca', StringType(), True), # brand
    StructField('ML x Unidad', IntegerType(), True), # size
    StructField('Unidades x Caja', IntegerType(), True), # units_per_case
    StructField('Tipo Empaque', StringType(), True), # container
    StructField('Empresa', StringType(), True), # producer
    StructField('Censo Oferta', DoubleType(), True),
    StructField('Nuevo Precio PTC', DoubleType(), True), # suggested_ptc_per_unit
    StructField('Nuevo Precio PTR', DoubleType(), True) # suggested_ptr_per_case
])

# COMMAND ----------

new_column_names = [
    'country',
    'channel',
    'main_segment', #Categoría (COlumna original)
    'occasion',  #Segmento (Columna original)
    'brand',
    'size_in_ml',
    'units_per_case',
    'container', #Empaque (Columna Original)
    'producer',
    'id_code',
    'title_image',
    'id'
 ]

# COMMAND ----------

def transformData():
    path = "creado_interno/base_pricepack/base_pricepack_nielsen"#os.environ.get('BLOB_BASE_NIELSEN_BASE_BELIV')
    path_images = "creado_interno/base_pricepack_images/base_pricepack_nielsen_images/"#os.environ.get('BLOB_BASE_NIELSEN_IMAGES_BELIV')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE') 
    catalog_segment = os.environ.get('CATALOG_SEGMENT')
    catalog_brand = os.environ.get('CATALOG_BRAND')
    catalog_size = os.environ.get('CATALOG_SIZE')
    catalog_container = os.environ.get('CATALOG_CONTAINER')

    print("+."*75)
    print(path)
    print(path_images)
    print(dl_connection)
    print(in_container)
    print(out_container)
    print(log_container)
    print(log_file)
    print(catalog_segment)
    print(catalog_brand)
    print(catalog_size)
    print(catalog_container)
    print("+."*75)


    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('Nielsen.xlsx', 'Pricepack Nielsen Base', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento Pricepack Nielsen Base', ignore=False)

    #Se configura spark
    clean_process.configureSpark()

    #Se extrae, procesa y guarda la data
    df = clean_process.extractFiles(path, 'excel', opts = {
        'header': True, 
        'dataAddress': "'Hoja1'!A1"
    })

    # Se eliminan las columnas que no se utilizan
    df = df.drop('Posición', 'Share of Market', 'Share of Segment', 'PTC-Price to Consumer x U','Precio Promedio PTC x U','Precio Promedio PTC x U - DTT', 'PTR-Price to Retail x Cj','DP','DN').distinct()


    # Se cambian los nombres de todas las columnas
    df = clean_process.dfChangeColumnNames(df, new_column_names).filter("title_image IS NOT NULL")

    #df_dic_segment = spark.table(catalog_segment)
    #df_dic_brand = spark.table(catalog_brand)
    #df_dic_size = spark.table(catalog_size)
    #df_dic_container = spark.table(catalog_container)
    df_catalogs = spark.sql(f'''
                            SELECT segment,brand_dict,container_dict,size_dict,flavor_dict,segment_dict,main_segment_dict 
                            FROM beliv_prd.catalogs.nielsen_commercial_2021_dic_segment 
                            WHERE last_updated = 1 ''')

    df = df\
        .withColumn('country',upper(df["country"]))\
        .withColumn('channel',upper(df["channel"]))\
        .withColumn('brand',upper(df["brand"]))\
        .withColumn('main_segment',upper(df["main_segment"]))\
        .withColumn('container',upper(df["container"]))
    df = df.join(
        df_catalogs,
        (df.brand == df_catalogs.brand_dict) & 
        (df.main_segment == df_catalogs.main_segment_dict) & 
        (df.size_in_ml == df_catalogs.size_dict) &
        (df.container == df_catalogs.container_dict),
        'left'
    )
    #df_catalogs.display()

    ## Se agregan todos los campos
    #channel = 'TRADICIONAL'
    #supply_chain = 'N/A'
    #df = df.withColumn(
    #    'title', 
    #    concat_ws(
    #        ' - ', 
    #        df.country,
    #        lit(channel),
    #        df.category,
    #        df.producer,
    #        df.brand,
    #        df.size_in_ml,
    #        df.packaging
    #    )
    #).select(
    #    col('title'),
    #    regexp_replace('title', ' ', '').alias('title_image'),
    #    lit(channel).alias('channel'),
    #    lit(supply_chain).alias('supply_chain'),
    #    lit(None).cast('double').alias('liters_000_volume'),
    #    lit(None).cast('double').alias('sales_000_dolar'),
    #    lit(None).cast('double').alias('pd'),
    #    lit(None).cast('double').alias('nd'),
    #    *[c for c in df.columns]
    #)


    #Mapeo de imagenes de pricepack
    df_images = clean_process.extractFilesWithoutDate(path_images, 'binaryFile')
    df_images = df_images.select(
        element_at(split(element_at(split(col('path'), '/'), -1).cast('string'), '[.]'), 1).alias('title_image'), 
        col('content').alias('image_meta_data')
    )


    # Se unen las imagenes con los el df de nielsen
    df = df.join(
        df_images, 
        df.title_image ==  df_images.title_image, 
        'left'
    )

    df = df.drop('title_image')
    df = clean_process.dfAddRequiredColumns(df, last_updated=True)
    df.display()

    print(path)
    #clean_process.saveFile(df, path)
    return df
    #log.info('Fin de Procesamiento Pricepack Nielsen Base', ignore=False)

#transformData()

# COMMAND ----------

df = transformData()
