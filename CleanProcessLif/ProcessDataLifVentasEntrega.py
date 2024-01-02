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
from pyspark.sql.functions import lit, year, to_date, regexp_replace
from pyspark.sql.types import StructType, StructField, StringType, FloatType, DateType, LongType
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
            print('----Spark configured exit 0')
        except Exception as e:
            self.globallog.error(
                f'Error al configurar spark', optExcInfo=sys.exc_info())

    def extractFiles(self, path: str, file_type: str, schema: str = None, opts: Optional[Dict[str, Any]] = None) -> DataFrame:
        try:
            file_path = f'abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/{self.actual_date}/GLAD_Q'
            # file_path = f'abfss://{self.in_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/2023/12/22/GLAD_Q3_Estatus_V-E.csv'
            sufix = '_Estatus_V-E.csv'
            paths = []
            for i in range(1,5):
                paths.append(f'{file_path}{i}{sufix}')
            
            df = spark.read.options(**opts).load(paths, format=file_type, schema=schema)
            print("----- df exitoso")
            return df
        except Exception as e:
            print(e)
            self.globallog.error(
                f'Error al obtener los documentos del container {self.in_container}', optExcInfo=sys.exc_info())
    
    def deleteRepeatedColumns(self,df: DataFrame, columns: List[str]) -> DataFrame:
        try:
            df = df.drop(*columns)
            print(columns)
            return df
        except:
            self.globallog.error(
                f'Error al obtener eliminar las columnas repetidas', optExcInfo=sys.exc_info())
    
    def changeNames(self, df: DataFrame, change_name: List[List[str]]) -> DataFrame:
        try:
            for names in change_name:
                old_name, new_name = names
                df = df.withColumnRenamed(old_name, new_name)
            print(change_name)
            return df
        except:
            self.globallog.error(
                f'Error al cambiar los nombres de las columnas', optExcInfo=sys.exc_info())
    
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
    
    def saveFile(self, df: DataFrame, path: str):
        try:
            file_path = f'abfss://{self.out_container}@{self.storage_account_name}.dfs.core.windows.net/{path}/{self.actual_date}/'
            df.write.parquet(file_path, mode='overwrite')
            print("parquet saved")
        except Exception as e:
            self.globallog.error(
                f'Error al guardar {path}', optExcInfo=sys.exc_info())
            


# COMMAND ----------

schema = StructType([
    StructField('Numero_Documento', StringType(), True),
    StructField('Fecha_Documento', DateType(), True),
    StructField('Fecha_de_entrega', DateType(), True),
    StructField('Codigo_Cliente', StringType(), True),
    StructField('Nombre_Cliente', StringType(), True),
    StructField('Nombre_Referencia', StringType(), True),
    StructField('Nombre_Grupo', StringType(), True),
    StructField('Ciudad', StringType(), True),
    StructField('Codigo_Material8', StringType(), True),
    StructField('Descripcion9', StringType(), True),
    StructField('Cantidad10', FloatType(), True),
    StructField('Unidad_Medida11', StringType(), True),
    StructField('Precio_Unitario12', FloatType(), True),
    StructField('Impuesto', StringType(), True),
    StructField('Total_lineas', StringType(), True),
    StructField('Status_Linea', StringType(), True),
    StructField('Nombre_del_Empleado', StringType(), True),
    StructField('Conversion_Fardos', FloatType(), True),
    StructField('Bodega', StringType(), True),
    StructField('Nombre_Bodega', StringType(), True),
    StructField('Status_documento_Pedido', StringType(), True),
    StructField('Nombre_Colaborador21', StringType(), True),
    StructField('Documento_Entrega_Sistema', StringType(), True),
    StructField('Numero_Documento23', StringType(), True),
    StructField('Fecha_Contabilizacion', DateType(), True),
    StructField('Codigo_Material25', StringType(), True),
    StructField('Descripcion26', StringType(), True),
    StructField('Cantidad27', FloatType(), True),
    StructField('Unidad_Medida28', StringType(), True),
    StructField('Precio_Unitario29', FloatType(), True),
    StructField('Linea_Total', FloatType(), True),
    StructField('Status_Documento_Entrega', StringType(), True),
    StructField('Nombre_Colaborador32', StringType(), True),
    StructField('Documento_Factura', StringType(), True),
    StructField('DocNum', StringType(), True),
    StructField('DocDate', DateType(), True),
    StructField('Codigo_Material36', StringType(), True),
    StructField('Descripcion37', StringType(), True),
    StructField('Cantidad38', FloatType(), True),
    StructField('Unidad_Medida39', StringType(), True),
    StructField('Precio_Unitario40', FloatType(), True),
    StructField('LineTotal', FloatType(), True),
    StructField('Status_documento_Factura', StringType(), True),
    StructField('Tipo_Factura', StringType(), True),
    StructField('Nombre_Colaborador44', StringType(), True),
    StructField('DocNum45', StringType(), True),
    StructField('DocDate46', DateType(), True),
    StructField('Documento_Nota_Credito', StringType(), True),
    StructField('Codigo_Material48', StringType(), True),
    StructField('Descripcion49', StringType(), True),
    StructField('Cantidad50', FloatType(), True),
    StructField('Unidad_Medida51', StringType(), True),
    StructField('Precio_Unitario52', FloatType(), True),
    StructField('LineTotal53', FloatType(), True),
    StructField('Status_documento_Nota_Credito', StringType(), True),
    StructField('Nombre_Colaborador55', StringType(), True),
])

# COMMAND ----------

columns_to_delete=[
    'Codigo_Material25',
    'Codigo_Material48',
    'Codigo_Material36',
    'Descripcion26',
    'Descripcion37',
    'Descripcion49',
    'Nombre_Colaborador44',
    'Cantidad27',
    'Cantidad38',
    'Cantidad50',
    'Unidad_Medida28',
    'Unidad_Medida39',
    'Unidad_Medida51',
    'Precio_Unitario29',
    'Precio_Unitario40',
    'Precio_Unitario52',
    'DocNum45',
    'DocDate46',
    'LineTotal53'
]

# COMMAND ----------

change_name = [
    ['Numero_Documento','numero_documento_ocrd'],
    ['Numero_Documento23','numero_documento_odln'],
    ['Fecha_Documento','fecha_documento'],
    ['Fecha_de_entrega','fecha_entrega'],
    ['Codigo_Cliente','codigo_cliente'],
    ['Nombre_Cliente','nombre_cliente'],
    ['Nombre_Referencia','nombre_referencia'],
    ['Nombre_Grupo','nombre_grupo'],
    ['Ciudad','ciudad'],
    ['Codigo_Material8','codigo_material'],
    ['Descripcion9','descripcion'],
    ['Cantidad10','cantidad'],
    ['Unidad_Medida11','unidad_medida'],
    ['Precio_Unitario12','precio_unitario'],
    ['Impuesto','impuesto'],
    ['Total_lineas','total_lineas'],
    ['Status_Linea','status_linea'],
    ['Nombre_del_Empleado','nombre_empleado'],
    ['Conversion_Fardos','conversion_fardos'],
    ['Bodega','bodega'],
    ['Nombre_Bodega','nombre_bodega'],
    ['Status_documento_Pedido','status_documento_pedido'],
    ['Nombre_Colaborador21','nombre_colaborador_ousr'],
    ['Nombre_Colaborador32','nombre_colaborador_odln'],
    ['Nombre_Colaborador55','nombre_colaborador_dln1'],
    ['Documento_Entrega_Sistema','documento_entrega_sistema'],
    ['Fecha_Contabilizacion','fecha_contabilizacion'],
    ['Linea_Total','linea_total'],
    ['Status_Documento_Entrega','status_documento_entrega'],
    ['Documento_Factura','documento_factura'],
    ['DocNum','docnum'],
    ['DocDate','docdate'],
    ['LineTotal','linetotal'],
    ['Status_documento_Factura','status_documento_factura'],
    ['Tipo_Factura','tipo_factura'],
    ['Documento_Nota_Credito','documento_nota_credito'],
    ['Status_documento_Nota_Credito','status_documento_nota_credito'],
]

# COMMAND ----------

def transformData():
    path = os.environ.get('BLOB_BASE_LIF_VENTAS_ENTREGA')
    dl_connection = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    
    actual_date = datetime.today().strftime('%Y/%m/%d')

    log = GlobalLog('LIF.csv', 'Lif ventas_entrega', dl_connection, log_container, log_file, out_container, in_container)

    clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento lif', ignore=False)

    clean_process.configureSpark()

    df = clean_process.extractFiles(path, 'csv', schema, {
        'delimiter': '|',
        'encoding': 'UTF-16',
        'multiline': True,
        'header': True,
        'nullValue': 'NULL'
    })

    df = df.filter(df.Fecha_Documento.isNotNull())

    df = clean_process.deleteRepeatedColumns(df, columns_to_delete)
     
    df = clean_process.changeNames(df, change_name)

    df = clean_process.dfAddRequiredColumns(df, 'fecha_entrega')

    clean_process.saveFile(df, path)

    log.info('Fin de Procesamiento lif', ignore=False)



# COMMAND ----------

transformData()
