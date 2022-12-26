# Databricks notebook source
from azure.storage.filedatalake import DataLakeServiceClient
from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
from datetime import time as dtime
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

# MAGIC %md #Configuraciones

# COMMAND ----------

class Settings():
    config = configparser.ConfigParser()
    config.read('config.ini')

    DLBELIVDATA_NAME            ="dlbelivdataprod"
    DLBELIVDATA_KEY_CONNECTION  ="RvATTFM6WOKosdVRYx6750rySSj/zbsCKnyPULftDECHzO+WLofKo8Dez8tN0BOXLlzqliSEUBhR+AStIW7Rwg=="
    DLBELIVDATA_CONNECTION      =f"DefaultEndpointsProtocol=https;AccountName={DLBELIVDATA_NAME};AccountKey={DLBELIVDATA_KEY_CONNECTION};EndpointSuffix=core.windows.net"

    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    LOG_CONTAINER=  "logs"#os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  "log_"#os.environ.get('LOG_FILE')
    #
    STORAGE_CRUDOS_CONTAINER_NAME = 'zona-crudos'
    STORAGE_PROCESADOS_CONTAINER_NAME='zona-procesados'
    euromonitor="euromonitor/rpa/"
    euromonitor_output="macroeconomics/euromonitor/rpa/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='RPA Euromonitor')

GLOBALLOG.info(msg='Inicio de procesamiento Euromonitor',ignore=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

# MAGIC %md ## Conexiones

# COMMAND ----------

# MAGIC %md #### Conexión para carga

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_NAME,settings.DLBELIVDATA_KEY_CONNECTION,settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

# MAGIC %md #### Conexión para descarga

# COMMAND ----------

try:
	blob_service_client=BlobServiceClient.from_connection_string(settings.DLBELIVDATA_CONNECTION)
	container_client = blob_service_client.get_container_client(settings.STORAGE_CRUDOS_CONTAINER_NAME)
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

# MAGIC %md #Funciones

# COMMAND ----------

# MAGIC %md ### Funciones para limpieza

# COMMAND ----------

def resetNameIndex(df):
    dfc=df.copy(deep=True)
    dfc2=pd.DataFrame([])
    for i in range(dfc.shape[1]):
        dfc2[i]=dfc.iloc[:,i]
    dfc2.reset_index(drop=True,inplace=True)
    dfc2.fillna(pd.NA,inplace=True)
    return dfc2

def buscarFila(busca,df,columna):
    for i in range(df.shape[0]):
        if (str(df[columna][i]).strip()==busca):
            IY=i
            break
        else:
            IY=-1
    return IY

def buscarTablaNormal(iX,iY,df):
    dfc=df.copy(deep=True)
    for i in range(iY,dfc.shape[0]):
        if(not pd.isnull(dfc[iX][i])):
            indiceIY=i
            break
    for i in range(indiceIY,dfc.shape[0]):
        if(pd.isnull(dfc[iX][i])):
            indiceFY=i-1
            break
        else:
            indiceFY=i
    for i in range(iX,dfc.shape[1]):
        if(dfc[i][indiceIY]==0):
            indiceFX=i
            break
        else:
            indiceFX=i
    dfTerminado=dfc.loc[indiceIY:indiceFY,iX:indiceFX]
    dfTerminado.rename(columns=dfTerminado.iloc[0],inplace=True)
    dfTerminado=dfTerminado[1:]
    if (0 in dfTerminado.columns):
        dfTerminado.drop(0,inplace=True,axis=1)
    dfTerminado.reset_index(drop=True,inplace=True)
    return dfTerminado

def convertirATabla(df,encabezados,ListaAgregar,dfTabla):
    dfTerminado = pd.DataFrame()
    for i in range(len(encabezados)):
        dfA = pd.DataFrame([])
        for k in range(dfTabla.shape[1]):
            dfA['C'+str(k)]=dfTabla[k]
        dfA['nombre']=encabezados[i]
        for j in range(ListaAgregar.shape[0]):
            dfA['e'+str(j)]=ListaAgregar[i][j]
        dfA['valor']=df[encabezados[i]]
        dfTerminado = pd.concat([dfTerminado,dfA])
    dfTerminado.reset_index(drop=True,inplace=True)
    return dfTerminado

diccionarioEuromoitor = {"CategoryData": str,
                         "Geography": str,
                         "Indicator": str,
                         "DataType": str,
                         "Unit": str,
                         "CurrencyConversion": str,
                         "CurrentConstant": str,
                         "year": int,
                         "Date": "date",
                         "Value": float}

# COMMAND ----------

# MAGIC %md ### Funciones para automatización

# COMMAND ----------

def metadata_path(str_path):
	splitInput=str_path.split('/')
	file_name=splitInput[-1]
	inputPath=str_path.replace(file_name,'')
	outputPath=inputPath.replace('zona-crudos','')
	sourceOrigin=splitInput[3]
	ftype=str(file_name.split('.')[-1]).lower()
	return inputPath,outputPath,sourceOrigin,file_name,ftype

def fecha_loader(dias):
	days_before = datetime.today() - timedelta(days=dias)
	date_list = [days_before + timedelta(days=x+1) for x in range(0, (datetime.today() - days_before).days)]
	date_str = [x.strftime("%Y/%m/%d/") for x in date_list]
	#date_str.append('historico/')
	return date_str

# COMMAND ----------

# MAGIC %md ### Función principal

# COMMAND ----------

def main(myblobName):
    inputPath,outputPath,sourceOrigin,file_name,ftype=metadata_path(myblobName)
    print('inputPath:  '+str(inputPath)+str(file_name))
    # ternario para convertir xls a xlsx
    ftype= 'xlsx' if ftype=='xls' else ftype
    df_entrada=azureConnection.download_file_to_dataframe(inputPath,file_name,ftype)
    df_entrada=resetNameIndex(df_entrada)
    ################################################################################################################
    IY=buscarFila('Geography',df_entrada,0)
    dataType=str(df_entrada.iloc[IY-1,0]).split('|')[1].strip()
    tableData=buscarTablaNormal(0,IY,df_entrada)
    tableData.insert(0,'CategoryData',dataType)
    currentConstantColumn=tableData.columns.get_loc('Current Constant')
    ################################################################################################################
    # Transformaciones
    nombres=tableData.iloc[:,:currentConstantColumn+1]
    valores=tableData.iloc[:,currentConstantColumn+1:]
    columnas=list(tableData.iloc[:,currentConstantColumn+1:])
    tabla_pivote=convertirATabla(valores,columnas,pd.DataFrame([]),resetNameIndex(nombres))
    columnNames=nombres.columns
    for i in range(len(columnNames)):
        name=tabla_pivote.columns[i]
        tabla_pivote.rename(columns={name:columnNames[i]},inplace=True)
    tabla_pivote.rename(columns={'Geography':'Country'},inplace=True)
    tabla_pivote.rename(columns={'Category':'Indicator'},inplace=True)
    tabla_pivote.rename(columns={'nombre':'year'},inplace=True)
    tabla_pivote.rename(columns={'valor':'Value'},inplace=True)
    tabla_pivote.rename(columns={'Data Type':'DataType'},inplace=True)
    tabla_pivote.rename(columns={'Currency Conversion':'CurrencyConversion'},inplace=True)
    tabla_pivote.rename(columns={'Current Constant':'CurrentConstant'},inplace=True)
    if "CurrencyConversion" not in tabla_pivote.columns:
        tabla_pivote.insert(currentConstantColumn,'CurrencyConversion',pd.NA)
    for i in tabla_pivote.columns:
        tabla_pivote[i].replace('-',pd.NA,inplace=True)
        tabla_pivote[i].fillna(pd.NA,inplace=True)
    tabla_pivote['Value'].fillna(0,inplace=True)
    # Recorrer fila a fila y convertirlo a datetime
    for column in tabla_pivote.columns:
        if column in diccionarioEuromoitor:
            if column != 'Date':
                tabla_pivote[column]=tabla_pivote[column].astype(diccionarioEuromoitor[column])
    tabla_pivote["Date"]=pd.to_datetime(tabla_pivote["year"], format='%Y')
    file_name=file_name.split('.')[0]
    outputPath=outputPath.replace(settings.euromonitor,settings.euromonitor_output)
    print('outputPath:  '+str(outputPath)+str(file_name)+'parquet')
    return file_name,tabla_pivote,outputPath

# COMMAND ----------

# MAGIC %md # Automatización

# COMMAND ----------

Dias=31
for i in fecha_loader(Dias):
    url=settings.euromonitor+i
    source_blob_list = container_client.list_blobs(name_starts_with=url)
    for blob in source_blob_list:
        if "xls" in blob.name:
            print('_'*100)
            file_name,df_euromonitor,outputPath=main(settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name)
            azureConnection.upload_dataframe(file_name,df_euromonitor,outputPath,settings.STORAGE_PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

df_euromonitor
