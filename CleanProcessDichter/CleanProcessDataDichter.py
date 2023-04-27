# Databricks notebook source
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pandas
# MAGIC %pip install xlrd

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
from generales import AzureConnection
from generales import GlobalLog
warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_NAME            =os.environ.get('DLBELIVDATA_NAME')
    DLBELIVDATA_KEY_CONNECTION  =os.environ.get('DLBELIVDATA_KEY_CONNECTION')
    DLBELIVDATA_CONNECTION      =os.environ.get('DLBELIVDATA_CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     =os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME =os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    # RUTAS LECTURA
    dichter="dichter/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='Dichter')

GLOBALLOG.info(msg='Inicio de procesamiento Dichter',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')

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
    "año_mes":                  ['date',str],
    "sku":                      ['sku_description',str],
    "skuh":                     ['sku_description_h',str],
    "upc":                      ['upc',str],
    "upch":                     ['upch',str],
    "categoría":                ['category',str],
    "cadena":                   ['chain',str],
    "idpos":                    ['id_pos',int],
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

# COMMAND ----------

def main(df_iteractive):
    df_iteractive.columns=df_iteractive.columns.str.lower().str.strip().str.replace('\xa0',' ')
    # convertir a str para poder reemplazar
    df_iteractive['conversión']=df_iteractive['conversión'].astype(str)
    df_iteractive['conversión']=df_iteractive['conversión'].str.replace(',','.')
    # reemplazar , por . para poder convertir a float
    df_iteractive['unidades originales']=df_iteractive['unidades originales'].astype(str)
    df_iteractive["unidades originales"]=df_iteractive["unidades originales"].str.replace(',','.')
    df_iteractive['dólares']=df_iteractive['dólares'].astype(str)
    df_iteractive["dólares"]=df_iteractive["dólares"].str.replace(',','.')
    df_iteractive['moneda local']=df_iteractive['moneda local'].astype(str)
    df_iteractive["moneda local"]=df_iteractive["moneda local"].str.replace(',','.')
    df_iteractive['unidades estándar']=df_iteractive['unidades estándar'].astype(str)
    df_iteractive["unidades estándar"]=df_iteractive["unidades estándar"].str.replace(',','.')
    df_iteractive['dólares_wm']=df_iteractive['dólares_wm'].astype(str)
    df_iteractive["dólares_wm"]=df_iteractive["dólares_wm"].str.replace(',','.')
    for j in df_iteractive.columns.to_list():
        try:
            new_name=diccionario_dichter[j][0]
            df_iteractive.rename(columns={j:new_name},inplace=True)
            df_iteractive[new_name]=df_iteractive[new_name].astype(diccionario_dichter[j][1])
        except Exception as e:
            print(f"Error en limpieza de columna {j} descripción de error: {e}")
    df_iteractive['month']=df_iteractive['month'].replace('.','',regex=True)
    return df_iteractive

# COMMAND ----------

# MAGIC %md
# MAGIC ## Función de calculos

# COMMAND ----------

nombre_mes={1:'Enero',
            2:'Febrero',
            3:'Marzo',
            4:'Abril',
            5:'Mayo',
            6:'Junio',
            7:'Julio',
            8:'Agosto',
            9:'Septiembre',
            10:'Octubre',
            11:'Noviembre',
            12:'Diciembre'
           }

# COMMAND ----------

def CalculosDichter(df_iterative):
    # separar el content en content_value y unit_measure
    contenido = df_iterative["content"].str.split(" ", n = 1, expand = True)
    df_iterative['content_value'] = contenido[0]
    df_iterative['unit_measure'] = contenido[1]

    # remplazar valores "otros" de content a 0
    df_iterative['content_value'] = df_iterative['content_value'].replace('Otros', 0)
    df_iterative['content_value'] = df_iterative['content_value'].astype(float)

    # valor lts para unit_measure
    df_iterative['lts'] = df_iterative.loc[(df_iterative['unit_measure'] == 'Ml') | (df_iterative['unit_measure'] == 'Gr')].content_value / 1000
    df_iterative['lts'] = df_iterative['lts'] * df_iterative['original_units']
    na_values=df_iterative[df_iterative.lts.isnull()]

    # valor ml
    df_iterative['ml']=(df_iterative['lts']/df_iterative['original_units']/df_iterative['factor'])*1000

    # Calculo de fechas
    df_iterative['date']=df_iterative['date'].astype(int)*100
    df_iterative['date']=df_iterative['date']+1
    df_iterative['date']=pd.to_datetime(df_iterative['date'], format='%Y%m%d')
    df_iterative['year']=df_iterative['date'].dt.year
    df_iterative['month']=df_iterative['date'].dt.month
    df_iterative['month_name']=df_iterative['date']
    for i in nombre_mes:
        df_iterative['month_name']=df_iterative['month_name'].replace(i,nombre_mes[i])
    return df_iterative

# COMMAND ----------

Dias=20
lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.dichter,extension='csv')
for file in lista:
    print('_________   ' + file+ '   __________')
    lecture = main(azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file))
    df_process=CalculosDichter(lecture)
    azureConnection.upload_dataframe(df_process,file.split('.')[0],settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info(msg='Fin de procesamiento Dichter',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')
