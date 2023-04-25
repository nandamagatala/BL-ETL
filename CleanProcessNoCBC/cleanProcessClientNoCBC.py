# Databricks notebook source
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pandas
# MAGIC %pip install xlrd

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
from datetime import time as dtime
import pandas as pd
import numpy as np
import warnings
import logging
import calendar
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
    # LOG
    LOG_CONTAINER="logs"
    LOG_FILE="log_"
    # RUTAS DISTRIBUIDORES
    DIRECCION_ALMACENAMIENTO= "no_cbc/reporte_de_ventas"
    diccionario =f"{DIRECCION_ALMACENAMIENTO}/diccionario/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='Diccionario de clientes No CBC')

GLOBALLOG.info(msg='Inicio de procesamiento de clientes No CBC',ignore=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

diccionario_clientes={
	"Distributor"				:["distribuidor",str],
	"Company"	                :["company",str],
	"client_code"				:["client_code_custom",int],
	"sap_name"					:["sap_name",str]
}

# COMMAND ----------

class No_CBC:
    def funcion_limpieza(self,dataframeO,diccionario_columnas,pathDate=None):
        df_general = pd.DataFrame([])
        try:
            try:
                file=dataframeO
                for j in file.columns.to_list():
                    try:
                        new_name=diccionario_columnas[j][0]
                        file.rename(columns={j:new_name},inplace=True)
                        if diccionario_columnas[j][1]=='date':
                            file[new_name]=pd.to_datetime(file[new_name].astype(str).str[:10], format='%Y-%m-%d', errors='coerce')
                        else:
                            file[new_name]=file[new_name].astype(diccionario_columnas[j][1])
                    except Exception as e:
                        #print(file)
                        print(f"Error en limpieza de columna {j}")
                        print(f"Error {e}")
                if 'external_sku_description' in file.columns.to_list():
                    file['external_sku_description']=file['external_sku_description'].str.upper()
                if 'distributor' in file.columns.to_list():
                    file['company']=file['company'].str.upper()
                    file['distributor']=file['distributor'].str.upper()
                for j in file.columns.to_list():
                    if file[j].dtype=='object':
                        file[j]=file[j].str.strip()
                df_general = pd.concat([file,df_general],axis=0)
            except Exception as e:
                print(f"Error en archivo diccionario")
                print(f"Descripción de error {e}")
            df_general.reset_index(drop=True,inplace=True)
            return df_general
        except Exception as e:
            print(f"Error en el diccionario")
            print(f"Descripción de error {e}")

def main(df_entrada,fechaPath=None):
    try:
        print('Entrada shape: '+ str(df_entrada.shape))
    except:
        return None,pd.DataFrame([]),None

    flagDiccionary=True
    diccionario=diccionario_clientes

    limpieza=No_CBC()
    df_nocbc= limpieza.funcion_limpieza(df_entrada,diccionario,fechaPath)
    print('salida shape : '+ str(df_nocbc.shape))
    print('outputPath: '+'zona-procesados/diccionario')
    return df_nocbc

# COMMAND ----------

lista = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.diccionario,extension='xlsx')
file = [x for x in lista if 'diccionario_clientes.xlsx' in x][0]
print('________   ' + file+ '   ________')
lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
lecture = lecture.dropna(subset=['client_code'])
diccionario = main(lecture)
diccionario['company'] = diccionario['company'].str.upper()
diccionario['distribuidor'] = diccionario['distribuidor'].str.upper()
diccionario['client_code_custom'] = diccionario['client_code_custom'].astype(str)
for col in diccionario.columns:
    if diccionario[col].dtype == 'object':
        diccionario[col] = diccionario[col].str.strip()
azureConnection.upload_dataframe(diccionario,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info(msg='Fin de procesamiento de actualización de ventas No CBC con diccionario',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')
