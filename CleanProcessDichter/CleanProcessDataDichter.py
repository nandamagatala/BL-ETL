# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install openpyxl
%pip install pandas
%pip install fsspec
%pip install xlrd
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
import pandas as pd
import numpy as np
import warnings
import logging
import time
import io
import os
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
warnings.simplefilter("ignore")
pd.set_option('display.max_columns', None)

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_NAME            = dbutils.secrets.get(scope="kvBelivDataProd", key="DLBELIVDATA-NAME") # os.environ.get('DLBELIVDATA_NAME') # DLBELIVDATA-CONNECTION
    DLBELIVDATA_KEY_CONNECTION  = dbutils.secrets.get(scope="kvBelivDataProd", key="DLBELIVDATA-KEY-CONNECTION") # os.environ.get('DLBELIVDATA_KEY_CONNECTION')
    DLBELIVDATA_CONNECTION      = dbutils.secrets.get(scope="kvBelivDataProd", key="DLBELIVDATA-CONNECTION") # os.environ.get('DLBELIVDATA_CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     =os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME =os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    # RUTAS LECTURA
    dichter="dichter/"

settings = Settings()

GLOBALLOG = GlobalLog(filename="Dichter",
                      fuente='Dichter',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento Dichter', ignore=False)

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
	azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
	azureConnection.connect()
except Exception as e:
	GLOBALLOG.error(msg=f'Error trying to connect to azure: ' + str(e),optExcInfo=True)

# COMMAND ----------

diccionario_dichter={
    "año":                      ['year',int],
    "mes":                      ['month',str],
    "añomes":                   ['date',str],
    "sku":                      ['sku_description',str],
    "skuh":                     ['sku_description_h',str],
    "upc":                      ['upc',str],
    "upch":                     ['upch',str],
    "categoría":                ['category',str],
    "cadena":                   ['chain',str],
    "idpos":                    ['id_pos',float],
    "pos":                      ['pos',str],
    "desc_pos":                 ['pos_description',str],
    "zonaunificada":            ['unified_zone',str],
    "provincia_departamento":   ['province_department',str],
    "formato":                  ['format',str],
    "holding":                  ['holding',str],
    "país":                     ['country',str],
    "marca":                    ['brand',str],
    "submarca":                 ['sub_brand',str],
    "fabricante":               ['manufacturer',str],
    "distribuidor":             ['distributor',str],
    "contenido":                ['content',str],
    "supercategoría":           ['super_category',str],
    "subcategoría":             ['sub_category',str],
    "aroma_sabor":              ['aroma_flavor',str],
    "variedad":                 ['variety',str],
    "presentación":             ['presentation',str],
    "empaque":                  ['packaging',str],
    "segmento":                 ['segment',str],
    "conversión":               ['conversion',float],
    "factor":                   ['factor',int],
    "unidades originales":      ['original_units',float],
    "dólares":                  ['dollars',float],
    "moneda local":             ['local_currency',float],
    "unidades estándar":        ['standard_units',float],
    "dólares_wm":               ['dollars_wm',float]
}

diccionario_dichter2={
    "año":                      ['year',int],
    "mes":                      ['month_name',str],
    "añomes":                   ['date',str],
    "pos":                      ['pos',str],
    "idpos":                    ['id_pos',float],
    "trimestre":                ['quarter',str],
    "número mes":               ['month',int],
    "supercategoría":           ['super_category',str],
    "supercategoría 2":         ['super_category_2',str],
    "categoría":                ['category',str],
    "categoría 2":              ['category_2',str],
    "subcategoría":             ['sub_category',str],
    "subcategoría 2":           ['sub_category_2',str],
    "segmento":                 ['segment',str],
    "segmento 2":               ['segment_2',str],
    "segmento precio":          ['segment_price',str],
    "empaque":                  ['packaging',str],
    "empaque 2":                ['packaging_2',str],
    "presentación":             ['presentation',str],
    "presentación 2":           ['presentation_2',str],
    "variedad":                 ['variety',str],
    "variedad 2":               ['variety_2',str],
    "aroma sabor":              ['aroma_flavor',str],
    "aroma sabor 2":            ['aroma_flavor_2',str],
    "contenido":                ['content',str],
    "rangos":                   ['ranges',str],
    "sku":                      ['sku_description',str],
    "skuh":                     ['sku_description_h',str],
    "upc":                      ['upc',str],
    "upch":                     ['upch',str],
    "fabricante":               ['manufacturer',str],
    "fabricante 2":             ['manufacturer_2',str],
    "distribuidor":             ['distributor',str],
    "marca":                    ['brand',str],
    "marca 2":                  ['brand_2',str],
    "submarca":                 ['sub_brand',str],
    "cadena":                   ['chain',str],
    "cadena 2":                 ['chain_2',str],
    "país":                     ['country',str],
    "holding":                  ['holding',str],
    "zona unificada":           ['unified_zone',str],
    "provincia / departamento": ['province_department',str],
    "formato":                  ['format',str],
    "punto de venta":           ['point_of_sale',str],
    "dólares":                  ['dollars',float],
    "moneda local":             ['local_currency',float],
    "factor":                   ['factor',int],
    "un. estándar":             ['standard_units',float],
    "un. originales":           ['original_units',float],
    "tipo venta":               ['sales_type',str],
    "hectolitros":              ['hectoliters',float]
}

# COMMAND ----------

def main(df_iteractive):
    df_iteractive.columns=df_iteractive.columns.str.lower().str.strip().str.replace('\xa0',' ')
    # convertir a str para poder reemplazar
    if "conversión" in df_iteractive.columns.to_list():
        df_iteractive['conversion']=df_iteractive['conversión'].astype(str)
        # df_iteractive['conversion']=df_iteractive['conversión'].str.replace(',','.')
        df_iteractive['conversion']=df_iteractive['conversión'].apply(lambda item: str(item).replace(",", "."))
    # reemplazar , por . para poder convertir a float
    #df_iteractive['unidades originales']=df_iteractive['unidades originales'].astype(str)
    #df_iteractive["unidades originales"]=df_iteractive["unidades originales"].str.replace(',','.')
    #df_iteractive['dólares']=df_iteractive['dólares'].astype(str)
    #df_iteractive["dólares"]=df_iteractive["dólares"].str.replace(',','.')
    #df_iteractive['moneda local']=df_iteractive['moneda local'].astype(str)
    #df_iteractive["moneda local"]=df_iteractive["moneda local"].str.replace(',','.')
    #df_iteractive['unidades estándar']=df_iteractive['unidades estándar'].astype(str)
    #df_iteractive["unidades estándar"]=df_iteractive["unidades estándar"].str.replace(',','.')
    #df_iteractive['dólares_wm']=df_iteractive['dólares_wm'].astype(str)
    #df_iteractive["dólares_wm"]=df_iteractive["dólares_wm"].str.replace(',','.')
    for j in df_iteractive.columns.to_list():
        try:
            new_name=diccionario_dichter2[j][0]
            df_iteractive.rename(columns={j:new_name},inplace=True)
            df_iteractive[new_name]=df_iteractive[new_name].astype(diccionario_dichter2[j][1])
        except Exception as e:
            print(f"Error en limpieza de columna {j} descripción de error: {e}")
    return df_iteractive

# COMMAND ----------

# MAGIC %md
# MAGIC ## Función de calculos

# COMMAND ----------

nombre_mes={1: 'Enero',
            2: 'Febrero',
            3: 'Marzo',
            4: 'Abril',
            5: 'Mayo',
            6: 'Junio',
            7: 'Julio',
            8: 'Agosto',
            9: 'Septiembre',
            10:'Octubre',
            11:'Noviembre',
            12:'Diciembre'
           }

# COMMAND ----------

def CalculosDichter(df_iterative):

    df_columns = list(df_iterative.columns)

    if ("unidades originales" in df_columns):
        df_iterative["original_units"] = df_iterative["unidades originales"].apply(lambda item: item)
        df_iterative = df_iterative.drop("unidades originales", axis=1)

    # separar el content en content_value y unit_measure
    contenido = df_iterative["content"].str.split(" ", n = 1, expand = True)
    df_iterative['content_value'] = contenido[0]
    df_iterative['unit_measure'] = contenido[1]

    # remplazar valores "otros" de content a 0
    df_iterative['content_value'] = df_iterative['content_value'].replace('Otros', 0)
    df_iterative['content_value'] = df_iterative['content_value'].astype(float)

    def calculate_lts(row):
        if (pd.isna(row["unit_measure"])):
            return 0
        elif row['unit_measure'] in ['Ml', 'Gr']:
            return row['content_value'] / 1000 * row['original_units']
        else:
            return row['content_value']

    # valor lts para unit_measure
    df_iterative['lts'] = df_iterative.apply(calculate_lts, axis=1)
    # na_values=df_iterative[df_iterative.lts.isnull()]

    def calculate_ml(row):
        if (pd.notna(row["lts"]) and row["original_units"] != 0 and row["factor"] != 0):
            return (row['lts'] / row['original_units'] / row['factor']) * 1000
        else:
            return 0

    # valor ml
    df_iterative['ml'] = df_iterative.apply(calculate_ml, axis=1)
    # Calculo de fechas
    #df_iterative['date'] = df_iterative['year'].astype(str) + "-" + df_iterative['month'].apply(lambda x: '{0:0>2}'.format(x)) + "-01"
    df_iterative['date'] = pd.to_datetime(lecture['date'], format='%Y%m', errors='coerce')
    df_iterative['year']=df_iterative['date'].dt.year
    df_iterative['month']=df_iterative['date'].dt.month
    return df_iterative

# COMMAND ----------

Dias = 7
lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.dichter,extension='csv')
for file in lista:
    print('_________   ' + file+ '   __________')
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    lecture.columns = lecture.columns.str.lower().str.replace('[', '')
    lecture.columns = lecture.columns.str.lower().str.replace(']', '')
    lecture = main(lecture)
    # drop month_name
    lecture.drop(columns=['chain_2'],inplace=True,errors='ignore')
    lecture.drop(columns=['category_2'],inplace=True,errors='ignore')
    lecture.drop(columns=['packaging_2'],inplace=True,errors='ignore')
    #lecture.drop(columns=['hectoliters'],inplace=True)
    lecture.drop(columns=['month_name'],inplace=True,errors='ignore')
    lecture.drop(columns=['presentation_2'],inplace=True,errors='ignore')
    #lecture.drop(columns=['point_of_sale'],inplace=True)
    lecture.drop(columns=['ranges'],inplace=True,errors='ignore')
    lecture.drop(columns=['segment_2'],inplace=True,errors='ignore')
    #lecture.drop(columns=['segment_price'],inplace=True)
    lecture.drop(columns=['aroma_flavor_2'],inplace=True,errors='ignore')
    lecture.drop(columns=['sub_category_2'],inplace=True,errors='ignore')
    lecture.drop(columns=['super_category_2'],inplace=True,errors='ignore')
    lecture.drop(columns=['manufacturer_2'],inplace=True,errors='ignore')
    lecture.drop(columns=['brand_2'],inplace=True,errors='ignore')
    lecture.drop(columns=['quarter'],inplace=True,errors='ignore')
    lecture.drop(columns=['variety_2'],inplace=True,errors='ignore')
    df_process=CalculosDichter(lecture)
    df_process = df_process.replace("nan", None)
    azureConnection.upload_dataframe(df_process,file.split('.')[0],settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento Dichter', ignore=False)
