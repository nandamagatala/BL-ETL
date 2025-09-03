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
    euromonitor="euromonitor/new/"
    euromonitor_output="macroeconomics/euromonitor/"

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
# MAGIC ## Función principal

# COMMAND ----------

# MAGIC %md
# MAGIC ### Automatización

# COMMAND ----------

# MAGIC %md
# MAGIC ### Economies

# COMMAND ----------

Dias = 30
lista_economies = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.euromonitor+"economies/",extension='csv')
print(lista_economies)

# COMMAND ----------

Dias = 30
lista_consumers = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.euromonitor+"consumers/",extension='csv')
print(lista_consumers)

# COMMAND ----------

lista = lista_economies + lista_consumers

# COMMAND ----------

rename_economies = {
    "subcategory" : ["kpi",str],
    "category"  : ["subcategory",str],
    "file_type" : ["category",str],
    "country" : ["country",str],
    "unit_of_measure" : ["unit_of_measure",str],
    "year" : ["year",int],
    "value" : ["value",float]
}

columns_economies = ["category","subcategory","kpi","country","unit_of_measure","year","value"]

# COMMAND ----------

def pivoteo_df(df):
    # Columnas a mantener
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
        "global_brand_name",
        "national_brand_owner",
        "global_brand_owner",
        "local_brand_name",
        "current_constant",
        "currency_conversion_1",
        "unit_1",
        "currency_conversion","unit",
        "currency_conversion_pct",
        "unit_pct",
        "historic_period_growth_years",
        "historic_cagr_pct",
        "forecast_period_growth_years",
        "forecast_cagr_pct",
    ]
    columns_to_keep = [col for col in columns_to_keep if col in df.columns]

    # Columnas a pivotear son todas las que no están en columns_to_keep
    all_columns = df.columns.tolist()
    columns_to_pivot = [col for col in all_columns if col not in columns_to_keep]

    print("___")
    print(columns_to_pivot)
    print("________________________________________________________________")
    print(columns_to_keep)
    print("___")

    df_melted = df.melt(id_vars=columns_to_keep, value_vars=columns_to_pivot,var_name='metric', value_name='value')

    # crear una columna nombrada como unidad de medida basada en una condición de la columna metric donde si contiene un valor de esta lista ["_pct","unit_1_","rank_"] nombrarla como ["porcentaje", "unidad", "ranking"]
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

    # Crear una columa nombrada como unit_of_measure basada en una condición de la columna type y las columas unit_1 y unit_pct
    # Si el type es unidad, la columna unit_of_measure será unit_1
    # Si el type es porcentaje, la columna unit_of_measure será unit_pct
    # en otro caso dejarla como vacía
    df_melted['unit_of_measure'] = df_melted.apply(
        lambda row: row['actual'] if row['type'] == 'actual' else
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

    return df_melted

# COMMAND ----------

for file in lista:
    # if ""
    print('_________   ' + file+ '   __________')
    file_type = str(file.split(".")[0]).split(" ")[-1]
    print(file_type)
    df = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    df.columns = df.columns.str.lower().str.replace(' ', '_').str.replace(r'\(\%\)', 'pct').str.replace('/', '_')
    df.columns = df.columns.str.replace('%', '_pct').str.replace('-', '')
    df.columns = df.columns.str.replace('__', '_')
    df.columns = df.columns.str.strip()

    # Eliminar las columnas edition,categoryid,lowest_level,historic_period_growth_years
    df = df.drop(columns=['edition', 'categoryid', 'lowest_level',
                          'historic_period_growth_years', 'forecast_period_growth_years'], errors='ignore')

    df_melted = pivoteo_df(df)
    # renombrar el currency_conversion_1 a currency_conversion si existe
    if 'currency_conversion_1' in df_melted.columns:
        df_melted = df_melted.rename(columns={'currency_conversion_1': 'currency_conversion'})
    # Si la columna "global_brand_name" en minusculas tiene el valor "total", eliminar la fila
    # df_melted = df_melted[df_melted['global_brand_name'].str.lower() != 'total']
    # mantener las filas que tengan en la columna type los valores "unit" o "otro"
    # df_melted = df_melted[df_melted['type'].str.lower().isin(['unit', 'otro'])]
    # Eliminar las filas si tiene
    df_melted["file_type"] = str(file_type.split("/")[2]).capitalize()

    df_melted = rename_dataframe_columns(df_melted, rename_economies)
    # filtar las columnas de columns_economies
    df_melted = df_melted[columns_economies]
    # display(df_melted)
    print(settings.euromonitor)
    print(file)
    print(settings.euromonitor_output)
    change_name = str(file.split('.')[0]).replace(settings.euromonitor,settings.euromonitor_output)
    azureConnection.upload_dataframe(df_melted,change_name,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

display(df_melted)

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento RPA EUROMONITOR', ignore=False)
