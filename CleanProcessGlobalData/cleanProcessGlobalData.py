# Databricks notebook source
from azure.storage.filedatalake import DataLakeServiceClient
from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
import pandas as pd
import numpy as np
import warnings
# Variables
from generales import AzureConnection
from generales import GlobalLog
import configparser
import os

pd.set_option("display.max_columns", None)
warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    STORAGE_DLBELIVDATA_NAME            =os.environ.get('DLBELIVDATA_NAME')
    STORAGE_DLBELIVDATA_KEY_CONNECTION  =os.environ.get('DLBELIVDATA_KEY_CONNECTION')
    STORAGE_DLBELIVDATA_CONNECTION      =os.environ.get('DLBELIVDATA_CONNECTION')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    
    # CONTENEDORES
    STORAGE_CRUDOS_CONTAINER_NAME     =os.environ.get('STORAGE_CRUDOS_CONTAINER_NAME')
    STORAGE_PROCESADOS_CONTAINER_NAME =os.environ.get('STORAGE_PROCESADOS_CONTAINER_NAME')

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='Global Data')

GLOBALLOG.info(msg='Inicio de procesamiento para Global Data',ignore=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.STORAGE_DLBELIVDATA_NAME,settings.STORAGE_DLBELIVDATA_KEY_CONNECTION,settings.STORAGE_DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying to connect to azure:  ' + str(e),optExcInfo=True)

try:
    blob_service_client=BlobServiceClient.from_connection_string(settings.STORAGE_DLBELIVDATA_CONNECTION)
    container_client = blob_service_client.get_container_client(settings.STORAGE_CRUDOS_CONTAINER_NAME)
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure in {settings.STORAGE_CRUDOS_CONTAINER_NAME}: " + str(e),optExcInfo=True)

# COMMAND ----------

def fecha_loader(dias):
    days_before = datetime.today() - timedelta(days=dias)
    date_list = [days_before + timedelta(days=x+1) for x in range(0, (datetime.today() - days_before).days)]
    date_str = [x.strftime("%Y/%m/%d/") for x in date_list]
    return date_str


# funcion para convertir métricas de global data a tabla
def convertion_tabla(df,columnas,indicadores,indicadores_comerciales):
    df_indicators=pd.DataFrame([])
    df.rename(columns=dict(zip(df.columns,columnas)),inplace=True)
    df.columns = df.columns.str.strip()
    for i in range(len(indicadores)):
        # Deep copy
        df_copy=df.copy()
        lista_indicador=[col for col in df_copy.columns if indicadores[i] in col]
        lista_indicador=[col.replace(indicadores[i],'') for col in lista_indicador]
        # renombrando columnas para que quede solo el año
        df_copy.columns=[c.replace(indicadores[i], '') for c in df_copy.columns]
        # quitando columnas que no sol del indicador para hacer el transponse
        lista_columnas=list(set(df_copy.columns)-set(columnas)-set(lista_indicador))
        df_melt = df_copy.melt(id_vars=columnas+lista_columnas, var_name='YEAR', value_name='VALUE')
        df_melt['INDICATOR'] = indicadores_comerciales[i]
        df_indicators=pd.concat([df_indicators,df_melt[columnas+['YEAR','VALUE','INDICATOR']]])
    # reset index
    df_indicators.reset_index(drop=True,inplace=True)
    return df_indicators

# COMMAND ----------

def transformacionChannelVolume(df_Channel_Volume):
    # Channel Volume params
    renombre_channel_volume=['CONTINENT','COUNTRY','CATEGORY','CARBONATION_INDICATOR','ON_VS_OF_PREMISE','CHANNEL','SUB_CHANNEL']
    indicadores_channel_volume=['~Value M US Dollars','~Volume M Liters']
    indicadores_comerciales_channel_volume=['DOLLARS','VOLUME']
    df_Channel_Volume_transformada=convertion_tabla(df_Channel_Volume,renombre_channel_volume,indicadores_channel_volume,indicadores_comerciales_channel_volume)

    diccionario_tipos_channel_volume={'CONTINENT': str,
                                  'COUNTRY': str,
                                  'CATEGORY': str,
                                  'CARBONATION_INDICATOR': str,
                                  'ON_VS_OF_PREMISE': str,
                                  'CHANNEL': str,
                                  'SUB_CHANNEL': str,
                                  'YEAR': int,
                                  'VALUE': float,
                                  'INDICATOR': str}

    df_Channel_Volume_transformada['VALUE']=df_Channel_Volume_transformada['VALUE'].replace('-',np.nan).replace(',','',regex=True).astype(float)
    df_Channel_Volume_transformada=df_Channel_Volume_transformada.astype(diccionario_tipos_channel_volume)
    # crear columna de fecha
    df_Channel_Volume_transformada['DATE']=df_Channel_Volume_transformada['YEAR'].astype(str)+'-01-01'
    df_Channel_Volume_transformada['DATE']=pd.to_datetime(df_Channel_Volume_transformada['DATE'])
    # YEAR FROM DATE COLUMN
    df_Channel_Volume_transformada['YEAR']=df_Channel_Volume_transformada['DATE'].dt.year
    return df_Channel_Volume_transformada

def transformacionPackingVolume(df_Packing_Volume):
    # Packing Volume params
    renombre_Packing_Volume=['CONTINENT','COUNTRY','CATEGORY','CARBONATION_INDICATOR','PACK_MATERIAL','PACK_TYPE','PACK_SIZE']
    indicadores_Packing_Volume=['~Volume M Liters']
    indicadores_comerciales_Packing_Volume=['VOLUME']
    df_Packing_Volume_transformada=convertion_tabla(df_Packing_Volume,renombre_Packing_Volume,indicadores_Packing_Volume,indicadores_comerciales_Packing_Volume)

    diccionario_tipos_packing_volume={'CONTINENT': str,
                                    'CONTINENT':str,
                                    'COUNTRY':str,
                                    'CATEGORY':str,
                                    'CARBONATION_INDICATOR':str,
                                    'PACK_MATERIAL':str,
                                    'PACK_TYPE':str,
                                    'PACK_SIZE':str,
                                    'YEAR':int,
                                    'VALUE':float,
                                    'INDICATOR':str}

    df_Packing_Volume_transformada['VALUE']=df_Packing_Volume_transformada['VALUE'].replace('-',np.nan).replace(',','',regex=True).astype(float)
    df_Packing_Volume_transformada=df_Packing_Volume_transformada.astype(diccionario_tipos_packing_volume)
    # crear columna de fecha
    df_Packing_Volume_transformada['DATE']=df_Packing_Volume_transformada['YEAR'].astype(str)+'-01-01'
    df_Packing_Volume_transformada['DATE']=pd.to_datetime(df_Packing_Volume_transformada['DATE'])
    # YEAR FROM DATE COLUMN
    df_Packing_Volume_transformada['YEAR']=df_Packing_Volume_transformada['DATE'].dt.year
    return df_Packing_Volume_transformada

def transformacionIPC(df_IPC):
    # Packing Volume params
    renombre_Packing_Volume=['COUNTRY','ORIGINAL_INDICATOR']
    indicadores_Packing_Volume=['~Value']
    indicadores_comerciales_Packing_Volume=['IPC']
    df_IPC_transformada=convertion_tabla(df_IPC,renombre_Packing_Volume,indicadores_Packing_Volume,indicadores_comerciales_Packing_Volume)

    diccionario_tipos_packing_volume={'COUNTRY':str,
                                      'INDICATOR':str,
                                      'YEAR':int,
                                      'VALUE':float,
                                      }
    df_IPC_transformada['VALUE']=df_IPC_transformada['VALUE'].replace('-',np.nan).replace(',','',regex=True).astype(float)
    df_IPC_transformada=df_IPC_transformada.astype(diccionario_tipos_packing_volume)
    # crear columna de fecha
    df_IPC_transformada['DATE']=df_IPC_transformada['YEAR'].astype(str)+'-01-01'
    df_IPC_transformada['DATE']=pd.to_datetime(df_IPC_transformada['DATE'])
    # YEAR FROM DATE COLUMN
    df_IPC_transformada['YEAR']=df_IPC_transformada['DATE'].dt.year
    return df_IPC_transformada


def transformacionPopulation(df_Population):
    # Packing Volume params
    renombre_Packing_Volume=['COUNTRY','ORIGINAL_INDICATOR']
    indicadores_Packing_Volume=['~Value']
    indicadores_comerciales_Packing_Volume=['POPULATION']
    df_Population_transformada=convertion_tabla(df_Population,renombre_Packing_Volume,indicadores_Packing_Volume,indicadores_comerciales_Packing_Volume)

    diccionario_tipos_packing_volume={'COUNTRY':str,
                                      'INDICATOR':str,
                                      'YEAR':int,
                                      'VALUE':float,
                                      }
    df_Population_transformada['VALUE']=df_Population_transformada['VALUE'].replace('-',np.nan).replace(',','',regex=True).astype(float)
    df_Population_transformada=df_Population_transformada.astype(diccionario_tipos_packing_volume)
    # crear columna de fecha
    df_Population_transformada['DATE']=df_Population_transformada['YEAR'].astype(str)+'-01-01'
    df_Population_transformada['DATE']=pd.to_datetime(df_Population_transformada['DATE'])
    # YEAR FROM DATE COLUMN
    df_Population_transformada['YEAR']=df_Population_transformada['DATE'].dt.year
    return df_Population_transformada


def transformacionSoftDrinks(df,indicador,indicador_comercial):
    ColumnasGranularidad=['CONTINENT','COUNTRY','CATEGORY','UMBRELLA_BRAND','TRADEMARK_BRAND','BRAND','BRAND_OWNER',
                          'LOCAL_OPERATOR','CAFFEINE_INDICATOR','CALORIE_RATING','CARBONATION_INDICATOR','CLAIM','PRICE_SEGMENT',
                          'FLAVOR_CATEGORY','FLAVOR_GROUP','FLAVOR','FUNCTIONAL_INDICATOR','INGREDIENTS_BASE','JUICE_CONTENT','WATER_SOURCE']
    df_detallado=convertion_tabla(df,ColumnasGranularidad,indicador,indicador_comercial)
    diccionario_soft_drink_detail={'CONTINENT': str,
                                    'COUNTRY':str,
                                    'CATEGORY':str,
                                    'UMBRELLA_BRAND':str,
                                    'TRADEMARK_BRAND':str,
                                    'BRAND':str,
                                    'BRAND_OWNER':str,
                                    'LOCAL_OPERATOR':str,
                                    'CAFFEINE_INDICATOR':str,
                                    'CALORIE_RATING':str,
                                    'CARBONATION_INDICATOR':str,
                                    'CLAIM':str,
                                    'PRICE_SEGMENT':str,
                                    'FLAVOR_CATEGORY':str,
                                    'FLAVOR_GROUP':str,
                                    'FLAVOR':str,
                                    'FUNCTIONAL_INDICATOR':str,
                                    'INGREDIENTS_BASE':str,
                                    'JUICE_CONTENT':str,
                                    'WATER_SOURCE':str,
                                    'YEAR':int,
                                    'VALUE':float,
                                    'INDICATOR':str}
    # conversiones de tipos
    df_detallado['VALUE']=df_detallado['VALUE'].replace('-',"")
    df_detallado['VALUE']=df_detallado['VALUE'].replace(',','',regex=True)
    df_detallado['VALUE']=df_detallado['VALUE'].replace("",0)
    df_detallado['VALUE']=df_detallado['VALUE'].astype(float)
    df_detallado['VALUE']=df_detallado['VALUE'].replace(np.nan,0)
    df_detallado['VALUE']=df_detallado['VALUE'].replace(np.inf,999999999)
    df_detallado=df_detallado.astype(diccionario_soft_drink_detail)
        # crear columna de fecha
    df_detallado['DATE']=df_detallado['YEAR'].astype(str)+'-01-01'
    df_detallado['DATE']=pd.to_datetime(df_detallado['DATE'])
    # YEAR FROM DATE COLUMN
    df_detallado['YEAR']=df_detallado['DATE'].dt.year
    return df_detallado

# COMMAND ----------

file_Channel_Volume = "Soft_Drink_Completo_Channel_Volume_and_Value"
file_Packing_Volume = "Soft_Drink_Packaging_Volume"
file_SoftDrinks     = "Data_Soft_Drink_Complete_"
file_Population     = "Data_Macroeconomics_Population_Ages"
file_IPC            = "Data_Macroeconomics_IPC"

# COMMAND ----------

Dias=120
for i in fecha_loader(Dias):
    url='global_data/'+str(i)
    source_blob_list = container_client.list_blobs(name_starts_with=url)
    for blob in source_blob_list:
        if "csv" in blob.name:
            print('.'*50)
            print(blob.name)
            fecha=blob.name.split('/')[1:-1]
            fecha='/'.join(fecha)

            if file_Channel_Volume.lower() in str(blob.name).lower():
                print('descargado Channel_Volume')
                filename=str(blob.name).split('/')[-1]
                df_Channel_Volume = azureConnection.download_file_to_dataframe('zona-crudos/global_data/'+fecha,filename,'csv')
                df_Channel_Volume_transformada=transformacionChannelVolume(df_Channel_Volume)
                azureConnection.upload_dataframe(filename.replace('.csv',''),
                                 df_Channel_Volume_transformada,
                                 'global_data/'+'Channel_Volume/'+fecha+'/',
                                 settings.STORAGE_PROCESADOS_CONTAINER_NAME)
            #######################################################################################z#####
            if file_Packing_Volume.lower() in str(blob.name).lower():
                print('descargado Packing_Volume')
                filename=str(blob.name).split('/')[-1]
                df_Packing_Volume = azureConnection.download_file_to_dataframe('zona-crudos/global_data/'+fecha,filename,'csv')
                df_Packing_Volume_transformada=transformacionPackingVolume(df_Packing_Volume)
                azureConnection.upload_dataframe(filename.replace('.csv',''),
                                                 df_Packing_Volume_transformada,
                                                 'global_data/'+'Packing_Volume/'+fecha+'/',
                                                 settings.STORAGE_PROCESADOS_CONTAINER_NAME)
            #######################################################################################
            if file_SoftDrinks.lower() in str(blob.name).lower():
                print('descargado Soft Drink')
                filename=str(blob.name).split('/')[-1]
                df_SoftDrinks= azureConnection.download_file_to_dataframe('zona-crudos/global_data/'+fecha,filename,'csv')
                indicador=['~3yr CAGR (%)','~Value M US Dollars','~Volume M Liters']
                indicador_comercial=['CAGR','DOLLARS','VOLUME']
                df_SoftDrinks_transformada=transformacionSoftDrinks(df_SoftDrinks,indicador,indicador_comercial)
                azureConnection.upload_dataframe(filename.replace('.csv',''),
                                                 df_SoftDrinks_transformada,
                                                 'global_data/'+'Soft_Drinks/'+fecha+'/',
                                                 settings.STORAGE_PROCESADOS_CONTAINER_NAME)
            #######################################################################################
            if file_IPC.lower() in str(blob.name).lower():
                print('descargado IPC')
                filename=str(blob.name).split('/')[-1]
                df_IPC = azureConnection.download_file_to_dataframe('zona-crudos/global_data/'+fecha,filename,'csv')
                df_IPC_transformada=transformacionIPC(df_IPC)
                azureConnection.upload_dataframe(filename.replace('.csv',''),
                                                 df_IPC_transformada,
                                                 'global_data/'+'IPC/'+fecha+'/',
                                                 settings.STORAGE_PROCESADOS_CONTAINER_NAME)
            #######################################################################################
            if file_Population.lower() in str(blob.name).lower():
                print('descargado Poblacion')
                filename=str(blob.name).split('/')[-1]
                df_Population = azureConnection.download_file_to_dataframe('zona-crudos/global_data/'+fecha,filename,'csv')
                df_Population_transformada=transformacionPopulation(df_Population)
                azureConnection.upload_dataframe(filename.replace('.csv',''),
                                                 df_Population_transformada,
                                                 'global_data/'+'Population/'+fecha+'/',
                                                 settings.STORAGE_PROCESADOS_CONTAINER_NAME)


# COMMAND ----------

GLOBALLOG.info(msg='Fin de procesamiento Global Data',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')
