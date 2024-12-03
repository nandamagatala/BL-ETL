# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install fsspec
%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet

%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from datetime import datetime
import pandas as pd
import warnings
import time
import os
import gc
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
from pandas_methods import rename_dataframe_columns

import NielsenDefinitions as nf
# not limits of columns
warnings.filterwarnings("ignore")
pd.set_option('display.max_columns', None)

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
    CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
    LOG_FILE      = os.environ.get('LOG_FILE')
    # RUTAS DISTRIBUIDORES
    PATH_NIELSEN= "nielsen/one_shots/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG = GlobalLog(filename="Carga de Nielsen One Shot PE",
                      fuente='Carga de Nielsen One Shot PE',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento de Nielsen One Shot PE', ignore=False)

# COMMAND ----------

try:
    azConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

def set_default(df,column,value):
    df[column] = value
    return df

# COMMAND ----------

lista=['nielsen/one_shots/one_shot_pe/2024/05/09/data.csv']

# COMMAND ----------

for file in lista:
    print('________   ' + file+ '   ________')
    df = azConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sep=",")

    df.columns = df.columns.str.lower().str.strip().str.replace("\xa0", " ")

    # Eliminar columnas que tengan fy en el nobre
    df.drop(columns=[col for col in df.columns if 'fy' in col], errors='ignore', inplace=True)
    df.drop(columns=[col for col in df.columns if 'ry' in col], errors='ignore', inplace=True)
    df.drop(columns=[col for col in df.columns if 'ydt' in col], errors='ignore', inplace=True)
    df.drop(columns=[col for col in df.columns if 'ytd' in col], errors='ignore', inplace=True)
    df.drop(columns=[col for col in df.columns if 'mat' in col], errors='ignore', inplace=True)
    df.drop(columns=["_category view","apuam","puam","uam","envase + envases 2","category"], errors='ignore', inplace=True)

    df = rename_dataframe_columns(df, nf.definition_columnas)
    df['container'] = df['container'].map(nf.containers)

    all_columns = list(df.columns)
    cantidad_columnas=8

    df = pd.melt(df, id_vars = all_columns[:cantidad_columnas], var_name="period", value_name="value")

    # Eliminar nulos de la columna mkt_tag
    df = df[df.mkt_tag.notnull()]
    df = nf.getDate(df)

    df = set_default(df,"hier_num",1)
    df = set_default(df,"hier_level_num",9)

    df.loc[df.producer.isnull(),"hier_level_num"] = 1
    # quitar el simbolo de dolar de la columna "value"
    df.value = df.value.str.replace('$','')
    df.value = df.value.str.replace(',','')
    # convertir a float
    df.value = df.value.astype(float)

    # correción de unidades de medida de kpi
    kpi_corregir = ['VENTAS VALOR', 'VENTAS EQ (LT)', 'VENTAS UNIDADES']
    # multiplicar kpi_value por 1000
    df.loc[df['kpi'].isin(kpi_corregir), 'value'] = df['value'] / 100

    df = set_default(df,"segment","ENERGÍA")
    df = set_default(df,"source_name","BELIV")
    df = set_default(df,"base","energizantes")
    df = set_default(df,"geographical_base","one shot pe")

    path_file = str(file.split('.')[0]).replace(' ','')
    print(path_file)
    azConnection.upload_dataframe(df,path_file,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento de Nielsen One Shot PE', ignore=False)
