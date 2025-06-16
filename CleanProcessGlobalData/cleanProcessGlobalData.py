# Databricks notebook source
# Variables para la instalación de la librería de utilidades
token = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-TOKEN")
repo = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-REPO")
branch = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-BRANCH")

# Instalación de paquetes necesarios
%pip install azure-storage-blob
%pip install openpyxl
%pip install pandas
%pip install fsspec
%pip install xlrd
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

# Paquetes y librerías necesarias
from azure.storage.blob import BlobServiceClient
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
import warnings
import io
import os

# Variables necesarias
from azureconnection import AzureConnection
from librarytools import GlobalLog

# Ignorar 
warnings.simplefilter("ignore")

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
    CRUDOS_CONTAINER_NAME = os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
    LOG_FILE = os.environ.get('LOG_FILE')
    # Global Data Path
    global_data = "global_data/"

settings = Settings()

GLOBALLOG = GlobalLog(
    filename="Global Data",
    fuente="Global Data",
    dl_connection=settings.DLBELIVDATA_CONNECTION,
    log_container=settings.LOG_CONTAINER,
    log_file=settings.LOG_FILE,
    zona="zona-procesados",
    origen="zona-crudos",
)

GLOBALLOG.info("Inicio de procesamiento Global Data", ignore=False)

# COMMAND ----------

try:
    azureConnection = AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: {e}", optExcInfo=True, zonaDestino="zona-procesados", origen="zona-crudos")

# COMMAND ----------

# Función para convertir métricas de global data a tabla
def convertion_tabla(df, columnas, indicadores, indicadores_comerciales):
    df_indicators = pd.DataFrame([])
    df.rename(columns=dict(zip(df.columns, columnas)), inplace=True)
    df.columns = df.columns.str.strip()
    for i in range(len(indicadores)):
        # Deep copy
        df_copy = df.copy()
        lista_indicador = [col for col in df_copy.columns if indicadores[i] in col]
        lista_indicador = [col.replace(indicadores[i], "") for col in lista_indicador]
        df_copy.columns = [c.replace(indicadores[i], "") for c in df_copy.columns]
        # quitando columnas que no sol del indicador para hacer el transponse
        lista_columnas = list(set(df_copy.columns) - set(columnas) - set(lista_indicador))
        df_melt = df_copy.melt(id_vars=columnas + lista_columnas, var_name="year", value_name="value")
        df_melt["indicator"] = indicadores_comerciales[i]
        df_indicators=pd.concat([df_indicators, df_melt[columnas + ["year", "value", "indicator"]]])
    # reset index
    df_indicators.reset_index(drop=True, inplace=True)
    return df_indicators

# COMMAND ----------

def transformacionChannelVolume(df_Channel_Volume):
    # Channel Volume params
    renombre_channel_volume = ["continent", "country", "category", "carbonation_indicator", "on_vs_of_premise", "channel", "sub_channel"]
    indicadores_channel_volume = ["~Value M US Dollars", "~Volume M Liters"]
    indicadores_comerciales_channel_volume = ["DOLLARS", "VOLUME"]
    df_Channel_Volume_transformada = convertion_tabla(
        df_Channel_Volume,
        renombre_channel_volume,
        indicadores_channel_volume,
        indicadores_comerciales_channel_volume
    )

    diccionario_tipos_channel_volume = {
        'continent': str,
        'country': str,
        'category': str,
        'carbonation_indicator': str,
        'on_vs_of_premise': str,
        'channel': str,
        'sub_channel': str,
        'year': int,
        'value': float,
        'indicator': str,
    }

    df_Channel_Volume_transformada['value'] = df_Channel_Volume_transformada['value'].replace('-', np.nan).replace(',', '', regex=True).astype(float)
    df_Channel_Volume_transformada = df_Channel_Volume_transformada.astype(diccionario_tipos_channel_volume)
    # crear columna de fecha
    df_Channel_Volume_transformada['date'] = df_Channel_Volume_transformada['year'].astype(str) + '-01-01'
    df_Channel_Volume_transformada['date'] = pd.to_datetime(df_Channel_Volume_transformada['date'])
    # YEAR FROM DATE COLUMN
    df_Channel_Volume_transformada['year'] = df_Channel_Volume_transformada['date'].dt.year
    # Convertir a date
    df_Channel_Volume_transformada['date'] = df_Channel_Volume_transformada['date'].dt.date
    return df_Channel_Volume_transformada


def transformacionPackingVolume(df_Packing_Volume):
    # Packing Volume params
    renombre_Packing_Volume = ['continent', 'country', 'category', 'carbonation_indicator', 'pack_material', 'pack_type', 'pack_size']
    indicadores_Packing_Volume = ['~Volume M Liters']
    indicadores_comerciales_Packing_Volume = ['VOLUME']
    df_Packing_Volume_transformada = convertion_tabla(
        df_Packing_Volume,
        renombre_Packing_Volume,
        indicadores_Packing_Volume,
        indicadores_comerciales_Packing_Volume
    )

    diccionario_tipos_packing_volume = {
        'continent': str,
        'continent': str,
        'country': str,
        'category': str,
        'carbonation_indicator': str,
        'pack_material': str,
        'pack_type': str,
        'pack_size': str,
        'year': int,
        'value': float,
        'indicator': str,
    }

    df_Packing_Volume_transformada['value'] = df_Packing_Volume_transformada['value'].replace('-', np.nan).replace(',', '', regex=True).astype(float)
    df_Packing_Volume_transformada = df_Packing_Volume_transformada.astype(diccionario_tipos_packing_volume)
    # crear columna de fecha
    df_Packing_Volume_transformada['date'] = df_Packing_Volume_transformada['year'].astype(str) + '-01-01'
    df_Packing_Volume_transformada['date'] = pd.to_datetime(df_Packing_Volume_transformada['date'])
    # YEAR FROM DATE COLUMN
    df_Packing_Volume_transformada['year'] = df_Packing_Volume_transformada['date'].dt.year
    # Convertir a date
    df_Packing_Volume_transformada['date'] = df_Packing_Volume_transformada['date'].dt.date
    return df_Packing_Volume_transformada


def transformacionIPC(df_IPC):
    # Packing Volume params
    renombre_Packing_Volume = ['country', 'original_indicator']
    indicadores_Packing_Volume = ['~Value']
    indicadores_comerciales_Packing_Volume = ['IPC']
    df_IPC_transformada = convertion_tabla(
        df_IPC,
        renombre_Packing_Volume,
        indicadores_Packing_Volume,
        indicadores_comerciales_Packing_Volume
    )

    diccionario_tipos_packing_volume = {
        'country': str,
        'indicator': str,
        'year': int,
        'value': float,
    }

    df_IPC_transformada['value'] = df_IPC_transformada['value'].replace('-', np.nan).replace(',', '', regex=True).astype(float)
    df_IPC_transformada = df_IPC_transformada.astype(diccionario_tipos_packing_volume)
    # crear columna de fecha
    df_IPC_transformada['date'] = df_IPC_transformada['year'].astype(str) + '-01-01'
    df_IPC_transformada['date'] = pd.to_datetime(df_IPC_transformada['date'])
    # YEAR FROM DATE COLUMN
    df_IPC_transformada['year'] = df_IPC_transformada['date'].dt.year
    # Convertir a date
    df_IPC_transformada['date'] = df_IPC_transformada['date'].dt.date
    return df_IPC_transformada


def transformacionPopulation(df_Population):
    # Packing Volume params
    renombre_Packing_Volume = ['country', 'original_indicator']
    indicadores_Packing_Volume = ['~Value']
    indicadores_comerciales_Packing_Volume = ['POPULATION']
    df_Population_transformada = convertion_tabla(
        df_Population,
        renombre_Packing_Volume,
        indicadores_Packing_Volume,
        indicadores_comerciales_Packing_Volume
    )

    diccionario_tipos_packing_volume = {
        'country': str,
        'indicator': str,
        'year': int,
        'value': float,
    }

    df_Population_transformada['value'] = df_Population_transformada['value'].replace('-', np.nan).replace(',', '', regex=True).astype(float)
    df_Population_transformada = df_Population_transformada.astype(diccionario_tipos_packing_volume)
    # crear columna de fecha
    df_Population_transformada['date'] = df_Population_transformada['year'].astype(str) + '-01-01'
    df_Population_transformada['date'] = pd.to_datetime(df_Population_transformada['date'])
    # YEAR FROM DATE COLUMN
    df_Population_transformada['year'] = df_Population_transformada['date'].dt.year
    # Convertir a date
    df_Population_transformada['date'] = df_Population_transformada['date'].dt.date
    return df_Population_transformada


def transformacionSoftDrinks(df, indicador, indicador_comercial):
    ColumnasGranularidad = ['continent','country','category','umbrella_brand','trademark_brand','brand','brand_owner','local_operator','caffeine_indicator','calorie_rating','carbonation_indicator','claim','price_segment','flavor_category','flavor_group','flavor','functional_indicator','ingredients_base','juice_content','water_source']
    df_detallado = convertion_tabla(df, ColumnasGranularidad, indicador, indicador_comercial)

    diccionario_soft_drink_detail = {
        'continent': str,
        'country': str,
        'category': str,
        'umbrella_brand': str,
        'trademark_brand': str,
        'brand': str,
        'brand_owner': str,
        'local_operator': str,
        'caffeine_indicator': str,
        'calorie_rating': str,
        'carbonation_indicator': str,
        'claim': str,
        'price_segment': str,
        'flavor_category': str,
        'flavor_group': str,
        'flavor': str,
        'functional_indicator': str,
        'ingredients_base': str,
        'juice_content': str,
        'water_source': str,
        'year': int,
        'value': float,
        'indicator': str,
    }

    # conversiones de tipos
    df_detallado['value'] = df_detallado['value'].replace('-', "")
    df_detallado['value'] = df_detallado['value'].replace(',', '', regex=True)
    df_detallado['value'] = df_detallado['value'].replace("", 0)
    df_detallado['value'] = df_detallado['value'].astype(float)
    df_detallado['value'] = df_detallado['value'].replace(np.nan, 0)
    df_detallado['value'] = df_detallado['value'].replace(np.inf, 999999999)
    df_detallado['value'] = df_detallado['value'].astype(str)
    df_detallado["value"] = df_detallado["value"].apply(lambda item: item.split(" ")[0] if (len(item.split(" ")) > 1) else item)
    # Mostrar los valores unicos de la columna year
    df_detallado = df_detallado.astype(diccionario_soft_drink_detail)

    # crear columna de fecha
    df_detallado['date'] = df_detallado['year'].astype(str) + '-01-01'
    df_detallado['date'] = pd.to_datetime(df_detallado['date'])
    # YEAR FROM DATE COLUMN
    df_detallado['year'] = df_detallado['date'].dt.year
    # Convertir a date
    df_detallado['date'] = df_detallado['date'].dt.date
    return df_detallado

# COMMAND ----------

Dias = 60
lista = azureConnection.blobs_from(
    dias=Dias,
    container=settings.CRUDOS_CONTAINER_NAME,
    basePath=settings.global_data,
    extension="csv",
)

# COMMAND ----------

list_file_Channel_Volume = ["soft_drink_channel_volume_and_value"]
list_file_Packing_Volume = ["soft_drink_packaging_volume"]
list_file_SoftDrinks     = ["soft_drink_cagr", "soft_drink_valuedollars", "soft_drink_volume"]
# list_file_SoftDrinks     = ["soft_drink_valuedollars", "soft_drink_volume"]
list_file_IPC            = ["data_macroeconomics_ipc"]
list_file_Population     = ["data_macroeconomics_population_ages"]

for file in lista:
    print("_________   " + file + "   __________")
    if any(file_Channel_Volume in str(file).lower() for file_Channel_Volume in list_file_Channel_Volume):
        indicatorName = 'Channel_Volume/'
        df_Channel_Volume = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
        df_Channel_Volume_transformada = transformacionChannelVolume(df_Channel_Volume)
        change_name = str(file.split('.')[0]).replace(settings.global_data, settings.global_data + indicatorName)
        print('.........   ' + change_name)
        azureConnection.upload_dataframe(
            df_Channel_Volume_transformada,
            change_name,
            settings.PROCESADOS_CONTAINER_NAME,
        )
    ############################################################################################
    if any(file_Packing_Volume in str(file).lower() for file_Packing_Volume in list_file_Packing_Volume):
        indicatorName = 'Packing_Volume/'
        df_Packing_Volume = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME, path=file)
        df_Packing_Volume_transformada = transformacionPackingVolume(df_Packing_Volume)
        change_name = str(file.split('.')[0]).replace(settings.global_data, settings.global_data + indicatorName)
        print('.........   ' + change_name)
        azureConnection.upload_dataframe(
            df_Packing_Volume_transformada,
            change_name,
            settings.PROCESADOS_CONTAINER_NAME,
        )
    #######################################################################################
    if any(file_SoftDrinks in str(file).lower() for file_SoftDrinks in list_file_SoftDrinks):
        indicatorName = 'Soft_Drinks/'
        df_SoftDrinks = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME, path=file)
        indicador = ['~3yr CAGR (%) (Volume M Liters)',
                    #  '~3yr CAGR (%)',
                     '~3yr CAGR M Liters (%)',
                     '~Value M US Dollars',
                     '~Value M USD',
                     '~Volume M Liters',
                     '~VolumeMLitres']
        indicador_comercial = ['CAGR',
                            #    'CAGR',
                               'CAGR',
                               'DOLLARS',
                               'DOLLARS',
                               'VOLUME',
                               'VOLUME']
        df_SoftDrinks_transformada = transformacionSoftDrinks(df_SoftDrinks, indicador, indicador_comercial)
        change_name = str(file.split('.')[0]).replace(settings.global_data, settings.global_data + indicatorName)
        print('.........   ' + change_name)
        azureConnection.upload_dataframe(
            df_SoftDrinks_transformada,
            change_name,
            settings.PROCESADOS_CONTAINER_NAME,
        )
    #######################################################################################
    if any(file_IPC in str(file).lower() for file_IPC in list_file_IPC):
        indicatorName = 'IPC/'
        df_IPC = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME, path=file)
        df_IPC_transformada = transformacionIPC(df_IPC)
        change_name = str(file.split('.')[0]).replace(settings.global_data, settings.global_data + indicatorName)
        print('.........   ' + change_name)
        azureConnection.upload_dataframe(
            df_IPC_transformada,
            change_name,
            settings.PROCESADOS_CONTAINER_NAME,
        )
    #######################################################################################
    if any(file_Population in str(file).lower() for file_Population in list_file_Population):
        indicatorName = 'Population/'
        df_Population = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME, path=file)
        df_Population_transformada = transformacionPopulation(df_Population)
        change_name = str(file.split('.')[0]).replace(settings.global_data, settings.global_data + indicatorName)
        print('.........   ' + change_name)
        azureConnection.upload_dataframe(
            df_Population_transformada,
            change_name,
            settings.PROCESADOS_CONTAINER_NAME,
        )

# COMMAND ----------

GLOBALLOG.info("Fin de procesamiento Global Data", ignore=False)
