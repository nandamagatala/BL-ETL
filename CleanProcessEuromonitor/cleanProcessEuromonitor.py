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

import pandas as pd
import numpy as np
import warnings
import os
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
from pandas_methods import rename_dataframe_columns
# not limits of columns
pd.set_option('display.max_columns', None)
warnings.simplefilter("ignore")

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuraciones

# COMMAND ----------

class Settings():
    # ENVIRONMENT
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
    # STORAGE CLOUD
    DLBELIVDATA_NAME           = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-NAME')
    DLBELIVDATA_KEY_CONNECTION = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-KEY-CONNECTION')
    DLBELIVDATA_CONNECTION     = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     = dbutils.secrets.get(scope=env_mode, key='CRUDOS-CONTAINER-NAME')
    PROCESADOS_CONTAINER_NAME = dbutils.secrets.get(scope=env_mode, key='PROCESADOS-CONTAINER-NAME')
    # LOG
    LOG_CONTAINER = dbutils.secrets.get(scope=env_mode, key='LOG-CONTAINER')
    LOG_FILE      = dbutils.secrets.get(scope=env_mode, key='LOG-FILE')
    # EUROMONITOR KEYS
    euromonitor="euromonitor/rpa/"
    euromonitor_output="macroeconomics/euromonitor/rpa/"

settings = Settings()

GLOBALLOG = GlobalLog(filename="RPA EUROMONITOR",
                      fuente='RPA EUROMONITOR',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento RPA EUROMONITOR', ignore=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conexiones

# COMMAND ----------

# MAGIC %md
# MAGIC #### Conexión para carga

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

# MAGIC %md
# MAGIC # Funciones

# COMMAND ----------

# MAGIC %md
# MAGIC ### Funciones para limpieza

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

diccionarioEuromoitor = {"categorydata":["CategoryData", str],
                         "geography":["Country", str],
                         "category":["Indicator", str],
                         "data type":["DataType", str],
                         "unit":["Unit", str],
                         "currency conversion":["CurrencyConversion", str],
                         "current constant":["CurrentConstant", str],
                         "nombre":["year", int],
                         "date": ["Date","datetime64[ns]"],
                         "valor": ["Value",float]}

# COMMAND ----------

# MAGIC %md
# MAGIC ### Función principal

# COMMAND ----------

def main(df_entrada):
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
    tabla_pivote = rename_dataframe_columns(tabla_pivote, diccionarioEuromoitor)
    # convertir year a int
    tabla_pivote["year"] = tabla_pivote["year"].astype(float)
    tabla_pivote["year"] = tabla_pivote["year"].astype(int)
    if "CurrencyConversion" not in tabla_pivote.columns:
        tabla_pivote.insert(currentConstantColumn,'CurrencyConversion',np.nan)
        tabla_pivote["CurrencyConversion"]=tabla_pivote["CurrencyConversion"].astype(str)
    for i in tabla_pivote.columns:
        if tabla_pivote[i].dtype==object:
            tabla_pivote[i].replace('-',pd.NA,inplace=True)
            tabla_pivote[i].fillna(pd.NA,inplace=True)
    tabla_pivote['Value'].fillna(0,inplace=True)
    tabla_pivote["Date"]=pd.to_datetime(tabla_pivote["year"], format='%Y')
    return tabla_pivote

# COMMAND ----------

# MAGIC %md
# MAGIC # Automatización

# COMMAND ----------

Dias=7
lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.euromonitor,extension='xls')

# COMMAND ----------

for file in lista:
    print('_________   ' + file+ '   __________')
    lecture = main(azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file))
    change_name = str(file.split('.')[0]).replace(settings.euromonitor,settings.euromonitor_output)
    azureConnection.upload_dataframe(lecture,change_name,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento RPA EUROMONITOR', ignore=False)
