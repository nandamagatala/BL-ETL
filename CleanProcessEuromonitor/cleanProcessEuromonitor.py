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
import re
# Variables
from librarytools import GlobalLog
from azureconnection import AzureConnection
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
    DLBELIVDATA_CONNECTION     = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     = dbutils.secrets.get(scope=env_mode, key='CRUDOS-CONTAINER-NAME')
    PROCESADOS_CONTAINER_NAME = dbutils.secrets.get(scope=env_mode, key='PROCESADOS-CONTAINER-NAME')
    # LOG
    LOG_CONTAINER = dbutils.secrets.get(scope=env_mode, key='LOG-CONTAINER')
    LOG_FILE      = dbutils.secrets.get(scope=env_mode, key='LOG-FILE')
    # EUROMONITOR KEYS
    euromonitor = "euromonitor/new/"
    euromonitor_output = "macroeconomics/euromonitor/"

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
# MAGIC # Función principal

# COMMAND ----------

# MAGIC %md
# MAGIC ## Automatización

# COMMAND ----------

# MAGIC %md
# MAGIC ### Definición de columnas

# COMMAND ----------

# Mapeo de columnas de datos para Economies & Industries
rename_economies_consumers = {
    "subcategory"    : ["kpi",str],
    "category"       : ["subcategory",str],
    "file_type"      : ["category",str],
    "country"        : ["country",str],
    "year"           : ["year",int],
    "value"          : ["value",float],
    "unit_of_measure": ["unit_of_measure",str],
}

columns_economies_consumers = ["category","subcategory","kpi","country","unit_of_measure","year","value"]

rename_industries = {
    "country"        : ["country",str],
    "industry"       : ["industry",str],
    # "category"       : ["category",str],
    "subcategory"    : ["level_description",str],
    "global_brand_name" : ["global_brand_name",str],
    "global_brand_owner": ["global_brand_owner",str],
    "type"           : ["type",str],
    "year"           : ["year",int],
    "value"          : ["value",float],
    "unit_of_measure": ["unit_of_measure",str],
}

columns_industries = ["file_type", "country", "industry", "level_description", "global_brand_name","global_brand_owner", "brand_owner_type", "national_brand_owner", "data_type", "type", "local_brand_name", "year","unit_of_measure", "value", 
"main_industry","category","subcategory","subcategory_2","subcategory_3","subcategory_4","subcategory_5","level_num"]

rename_market_channels = {
    "country"     : ["country",str],
    "industry"    : ["industry",str],
    "category"    : ["category",str], # Equivalente a category
    "subcategory" : ["level_description",str],
    "year"        : ["year",int],
    "value"       : ["value",float],
    "unit"        : ["unit_of_measure",str],
    "outlet"      : ["channel_level_description",str],
}

columnas_market = ["country","industry","level_description","data_type","unit_of_measure","year","value","main_industry","category","subcategory","subcategory_2","subcategory_3","subcategory_4","subcategory_5","level_num"]

columnas_channels = ["country","level_description","data_type","unit_of_measure","type","year","value",
"main_industry","industry","category","subcategory","level_num",
"channel_level_description","channel_level_num","channel_level_1","channel_level_2","channel_level_3","channel_level_4","channel_level_5","channel_level_6"]

# COMMAND ----------

# Columnas a mantener en la primera parte del flujo
columns_to_keep = [
    "region",
    "country",
    "industry",
    "edition",
    "category",
    "subcategory",
    "categoryid",
    "lowest_level",
    "hierarchy_level",
    "data_type",
    "outlet",
    "outlet_hierarchy",
    "global_brand_name",
    "national_brand_owner",
    "global_brand_owner",
    "local_brand_name",
    "current_constant",
    "currency_conversion_1",
    "unit_1",
    "currency_conversion",
    "unit", 
    "currency_conversion_pct",
    "unit_pct",
    "historic_period_growth_years",
    "historic_cagr_pct",
    "forecast_period_growth_years",
    "forecast_cagr_pct",
]

# COMMAND ----------

def cleanNameColumns(df_columns):
    df_columns.columns = df_columns.columns.str.lower().str.replace(' ', '_').str.replace(r'\(\%\)', 'pct').str.replace('/', '_')
    df_columns.columns = df_columns.columns.str.replace('%', '_pct').str.replace('-', '')
    df_columns.columns = df_columns.columns.str.replace('__', '_')
    df_columns.columns = df_columns.columns.str.strip()
    return df_columns

def pivoteo_df(df,columns_to_keep):
    # Eliminar las columnas edition,categoryid,lowest_level,historic_period_growth_years
    df = df.drop(columns=['edition',
                          'categoryid',
                          'lowest_level',
                          'historic_period_growth_years',
                          'forecast_period_growth_years'], errors='ignore')

    columns_to_keep = [col for col in columns_to_keep if col in df.columns]

    # Columnas a pivotear son todas las que no están en columns_to_keep
    all_columns = df.columns.tolist()
    columns_to_pivot = [col for col in all_columns if col not in columns_to_keep]

    df_melted = df.melt(id_vars=columns_to_keep, value_vars=columns_to_pivot,var_name='metric', value_name='value')

    # Se crea una columna nombrada como unidad de medida basada en la condición:
    # Si la columna metric contiene ["_pct","unit_1_","rank_"] nombrarla como ["porcentaje", "unidad", "ranking"]
    df_melted['type'] = df_melted['metric'].apply(
        lambda x: 'porcentaje' if '_pct' in x else 
                  'actual' if 'unit_1_' in x else
                  'ranking' if 'rank_' in x else
                  'otro'
    )

    # Remplazar los valores de la lista ["_pct","unit_1_","rank_"] por texto vacio en la columna metric
    df_melted['metric'] = df_melted['metric'].str.replace('_pct', '', regex=False)
    df_melted['metric'] = df_melted['metric'].str.replace('unit_1_', '', regex=False)
    df_melted['metric'] = df_melted['metric'].str.replace('rank_', '', regex=False)
    # nombrar la columna metric como year y convertirla a tipo int
    df_melted['year'] = df_melted['metric'].astype(int)

    ########################################################################################
    ########################################################################################

    # Crear una columa nombrada como unit_of_measure basada en la condición de la columna type
    # Si el type es unidad la columna unit_of_measure será unit_1, Si el type es porcentaje, será unit_pct
    df_melted['unit_of_measure'] = df_melted.apply(
        lambda row: row['unit_1'] if row['type'] == 'actual' else
                    row['unit_pct'] if row['type'] == 'porcentaje' else
                    '', axis=1
    )

    # Si la columna unit existe, dejarla en "unit_of_measure" en caso contrario dejarla vacía
    if 'unit' in df_melted.columns:
        df_melted['unit_of_measure'] = df_melted.apply(
            lambda row: row['unit'] if row['unit'] else row['unit_of_measure'], axis=1
        )

    # Eliminar las columnas unit_1 y unit_pct
    df_melted = df_melted.drop(columns=['unit','unit_1', 'unit_pct','metric'], errors='ignore')

    # display(df_melted)
    # renombrar el currency_conversion_1 a currency_conversion si existe
    if 'currency_conversion_1' in df_melted.columns:
        df_melted = df_melted.rename(columns={'currency_conversion_1': 'currency_conversion'})
    return df_melted

# COMMAND ----------

# Dias de revisión de archivos
Dias = 7

# COMMAND ----------

# MAGIC %md
# MAGIC ### Economies

# COMMAND ----------

lista_economies = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.euromonitor+"economies/",extension='csv')
print(lista_economies)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Consumers

# COMMAND ----------

lista_consumers = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.euromonitor+"consumers/",extension='csv')
print(lista_consumers)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Industries

# COMMAND ----------

lista_industries = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.euromonitor+"industries/",extension='csv')
print(lista_consumers)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Subniveles de jearquia para industries

# COMMAND ----------

nivels_euromonitor = pd.read_csv("Industries_Levels.csv",sep=",")
# eliminar cuando el numero Nivel es null
nivels_euromonitor = nivels_euromonitor[nivels_euromonitor['level_num'].notnull()]

# COMMAND ----------

# MAGIC %md
# MAGIC #### Subniveles de jearquia para Canales

# COMMAND ----------

channels_levels = pd.read_csv("Channels_Levels.csv",sep=",")
# eliminar cuando el numero Nivel es null
channels_levels = channels_levels[channels_levels['channel_level_num'].notnull()]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Extracción Automatizada

# COMMAND ----------

lista = lista_economies + lista_consumers + lista_industries

# COMMAND ----------

for file in lista:
    file_type = str(file.split("/")[2]).capitalize()
    print('_________   ' + file+ '   __________')
    print(file_type)
    df = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    # Limpiar los nombres de columnas
    df = cleanNameColumns(df)
    # Pivotear los años
    df_melted = pivoteo_df(df,columns_to_keep)
    # Agregar el tipo de información al dataframe
    df_melted["file_type"] = file_type
    if "Industries" == file_type and "brand_shares_lbnl" in str(file).lower():
        # Renombrar las columnas de industries
        df_melted = rename_dataframe_columns(df_melted, rename_industries)
        # Si la columna "global_brand_name" en minusculas tiene el valor "total", eliminar la fila
        df_melted = df_melted[df_melted['global_brand_name'].str.lower() != 'total']
        df_melted = df_melted[df_melted['type'].str.lower().isin(['actual'])]
        # Eliminar la columna "industry"
        df_melted = df_melted.drop(columns=['industry','category'])
        # Owner Type
        df_melted["brand_owner_type"] = file.split("_")[-2]
        df_melted['level_description'] = df_melted['level_description'].str.strip()
        # Hacer un left join con nivels_euromonitor con la columa level_description
        df_melted = pd.merge(df_melted, nivels_euromonitor, how='left', on = 'level_description')
        df_melted = df_melted[[col for col in columns_industries if col in df_melted.columns]]
    elif "Industries" == file_type and "market_sizes_industries" in str(file).lower():
        df_melted = rename_dataframe_columns(df_melted, rename_market_channels)
        df_melted = df_melted.drop(columns=['industry','category'])
        df_melted['level_description'] = df_melted['level_description'].str.strip()
        df_melted = pd.merge(df_melted, nivels_euromonitor, how='left', on = 'level_description')
        df_melted = df_melted[[col for col in columnas_market if col in df_melted.columns]]
    elif "Industries" == file_type and "retail_channels_industries" in str(file).lower():
        df_melted = rename_dataframe_columns(df_melted, rename_market_channels)
        df_melted = df_melted.drop(columns=['industry','category'])
        df_melted['level_description'] = df_melted['level_description'].str.strip()
        df_melted['channel_level_description'] = df_melted['channel_level_description'].str.strip()
        df_melted = pd.merge(df_melted, nivels_euromonitor, how='left', on = 'level_description')
        df_melted = pd.merge(df_melted, channels_levels, how='left', on = 'channel_level_description')
        # Eliminar las filas cuando channel_level_num sea null
        df_melted = df_melted[df_melted['channel_level_num'].notnull()]
        df_melted = df_melted[[col for col in columnas_channels if col in df_melted.columns]]
    else:
        df_melted = rename_dataframe_columns(df_melted, rename_economies_consumers)
        df_melted = df_melted[[col for col in columns_economies_consumers if col in df_melted.columns]]

    change_name = str(file.split('.')[0]).replace(settings.euromonitor,settings.euromonitor_output)
    print(change_name)
    azureConnection.upload_dataframe(df_melted,change_name,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento RPA EUROMONITOR', ignore=False)
