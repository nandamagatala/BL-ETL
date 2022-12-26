# Databricks notebook source
from azure.storage.filedatalake import DataLakeServiceClient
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
import configparser

warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_NAME            =os.environ.get('DLBELIVDATA_NAME')
    DLBELIVDATA_KEY_CONNECTION  =os.environ.get('DLBELIVDATA_KEY_CONNECTION')
    DLBELIVDATA_CONNECTION      =os.environ.get('DLBELIVDATA_CONNECTION')
    # CONTENEDORES
    CRUDOS_CONTAINER_NAME     =os.environ.get('STORAGE_CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME =os.environ.get('STORAGE_PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')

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
	azureConnection=AzureConnection(settings.DLBELIVDATA_NAME,settings.DLBELIVDATA_KEY_CONNECTION,settings.DLBELIVDATA_CONNECTION)
	azureConnection.connect()
except Exception as e:
	GLOBALLOG.error(msg=f'Error trying to connect to azure:  ' + str(e),optExcInfo=True)

# Conexión a crudos para listar csv para descarga
try:
	blob_service_client=BlobServiceClient.from_connection_string(settings.DLBELIVDATA_CONNECTION)
	container_client = blob_service_client.get_container_client(settings.CRUDOS_CONTAINER_NAME)
except Exception as e:
	GLOBALLOG.error(msg=f"Error trying to connect to azure in {settings.CRUDOS_CONTAINER_NAME}: " + str(e),optExcInfo=True)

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

def fecha_loader(dias):
    days_before = datetime.today() - timedelta(days=dias)
    date_list = [days_before + timedelta(days=x+1) for x in range(0, (datetime.today() - days_before).days)]
    date_str = [x.strftime("%Y/%m/%d/") for x in date_list]
    #date_str = ['2020/01/01/']
    return date_str

# COMMAND ----------

def main(blob_name,diccionario_dichter):
    file_name=blob_name.split('/')[-1]
    inputPath=blob_name.replace(file_name,'')
    ftype=file_name.split('.')[-1]
    df_iteractive=azureConnection.download_file_to_dataframe(inputPath,file_name,ftype)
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
    return file_name,df_iteractive,inputPath.replace(settings.CRUDOS_CONTAINER_NAME+'/','')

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
    #print(na_values.shape)

    # valor ml
    df_iterative['ml']=(df_iterative['lts']/df_iterative['original_units']/df_iterative['factor'])*1000

    # Calculo de iva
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

Dias=150
for i in fecha_loader(Dias):
    url='dichter/'+str(i)
    source_blob_list = container_client.list_blobs(name_starts_with=url)
    for blob in source_blob_list:
        if "csv" in blob.name:
            print('_'*100)
            print(blob.name)
            file_name,df_dichter,outputPath= main(settings.CRUDOS_CONTAINER_NAME+'/'+blob.name,diccionario_dichter)
            df_process=CalculosDichter(df_dichter)
            azureConnection.upload_dataframe(file_name.split('.')[0],df_process,outputPath,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info(msg='Fin de procesamiento Dichter',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')
