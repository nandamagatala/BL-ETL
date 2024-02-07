# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install fsspec
%pip install pyarrow
%pip install fastparquet
%pip install msoffcrypto-tool
%pip install xlrd
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
from datetime import time as dtime
import pandas as pd
import numpy as np
import warnings
import logging
import calendar
import fsspec
import time
import io
import os
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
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
    # RUTAS DISTRIBUIDORES
    DIRECCION_ALMACENAMIENTO= "no_cbc/reporte_de_ventas"
    diccionario =f"{DIRECCION_ALMACENAMIENTO}/diccionario/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG = GlobalLog(filename="No CBC",
                      fuente='Actualización de ventas No CBC con diccionario',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de actualización de ventas No CBC con diccionario a zona de procesados', ignore=False)

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

diccionario_diccionario={
	"sku"						:["internal_sku",str],
	"codigo_sku_externo"		:["external_sku",str], #sku
	"distribuidor"				:["external_distributor",str],
	"descripcion_sku_externo"	:["external_sku_description",str], #sku_description
	"descripcion_sku"			:["internal_sku_description",str],
	"categoria"					:["internal_category",str],
	"marca"						:["internal_brand",str],
	"tamano_ml"					:["internal_ml_per_unit",str],
	"empaque"					:["internal_package",str],
	"sabor"						:["internal_flavor",str],
	"unidades_caja"				:["internal_units_per_box",float],
	"relacion"					:["relation",float]
}

# COMMAND ----------

class No_CBC:
    def limpieza_personalizada(self,columna,nombre_columna):
        try:
            columna=columna.astype(str).str.strip()
            if nombre_columna=='ml_per_unit':
                columna=columna.astype(str).str.strip()
                columna=columna.replace('ml','',regex=True)
                columna=columna.replace('Ml','',regex=True)
                columna=columna.replace('ML','',regex=True)
                columna=columna.replace('ML','',regex=True)
                columna=columna.replace('LT','',regex=True)
                columna=columna.astype(str).str.strip()
                columna=columna.astype(int)
            if nombre_columna=="client_name":
                columna=columna.str.replace('"','')
            if nombre_columna=="sku_description":
                columna=columna.str.replace('"','')
            if nombre_columna=="sales":
                columna=columna.str.replace(",",".")
            if nombre_columna=="venta_real_d":
                columna=columna.str.replace(",",".")
            if nombre_columna=="venta_neta_d":
                columna=columna.str.replace(",",".")
            if nombre_columna=="descto_prove_u":
                columna=columna.str.replace(",",".")
            if nombre_columna=="descto_prove_p":
                columna=columna.str.replace(",",".")
            if nombre_columna=="internal_units_per_box":
                columna=columna.replace('', np.nan)
                columna=columna.fillna(0)
            return columna
        except Exception as e:
            print('error',e)

    def funcion_limpieza(self,dataframeO,diccionario_columnas,nombre_fuente,filename,pathDate=None):
        df_general = pd.DataFrame([])
        try:
            try:
                file=dataframeO
                for j in file.columns.to_list():
                    try:
                        new_name=diccionario_columnas[j][0]
                        file.rename(columns={j:new_name},inplace=True)
                        #file[new_name]=self.limpieza_personalizada(file[new_name],new_name)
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
                print(f"Error en archivo {filename}")
                print(f"Descripción de error {e}")
            df_general.reset_index(drop=True,inplace=True)
            return df_general
        except Exception as e:
            print(f"Error en la fuente {nombre_fuente}")
            print(f"Descripción de error {e}")

# COMMAND ----------

def metadata_path(str_path):
	splitInput=str_path.split('/')
	file_name=splitInput[-1]
	inputPath=str_path.replace(file_name,'')
	sourceOrigin=splitInput[2]
	return inputPath,sourceOrigin,file_name


def main(filename,df_entrada,fechaPath=None):
    outputPath,sourceOrigin,file_name=metadata_path(filename)
    try:
        print('Entrada shape: '+ str(df_entrada.shape))
    except:
        return None,pd.DataFrame([]),None

    flagDiccionary=True
    diccionario=diccionario_diccionario

    limpieza=No_CBC()
    df_nocbc= limpieza.funcion_limpieza(df_entrada,diccionario,sourceOrigin,file_name,fechaPath)
    print('salida shape : '+ str(df_nocbc.shape))
    print('outputPath: '+'zona-procesados/'+ str(filename))
    if 'sales_date' in df_nocbc.columns:
        df_nocbc['year']=df_nocbc['sales_date'].dt.year
        df_nocbc = df_nocbc.applymap(lambda x: x.upper() if type(x) is str else x)
    return df_nocbc

# COMMAND ----------

lista = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.diccionario,extension='xlsx')
file = [x for x in lista if 'diccionario_ventas.xlsx' in x][0]
print('________   ' + file+ '   ________')
lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
diccionario = main(file,lecture)
diccionario = diccionario.rename(columns={'external_sku':'sku','external_sku_description':'sku_description'})
diccionario['sku'] = diccionario['sku'].str.upper()
diccionario['sku_description'] = diccionario['sku_description'].str.upper()
diccionario['external_distributor'] = diccionario['external_distributor'].str.upper()
for col in diccionario.columns:
    if diccionario[col].dtype == 'object':
        diccionario[col] = diccionario[col].str.strip()
azureConnection.upload_dataframe(diccionario,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de actualización de ventas No CBC con diccionario a zona de procesados', ignore=False)
