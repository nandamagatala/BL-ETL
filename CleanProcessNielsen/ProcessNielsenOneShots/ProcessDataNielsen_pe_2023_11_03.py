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

lista=['nielsen/one_shots/one_shot_pe/2023/11/03/data.csv']

# COMMAND ----------

def set_level_tag(df, column_levels):
    # psar todas las columnas de vacio a None
    for column in column_levels:
        df[column] = df[column].str.strip()
        df.loc[df[column].str.strip() == "", column] = None
    # pasar el listado a m
    # Este datafrme tiene las columnas ["tamaño","envase","light/regular","submarca","marca","fabricante","segmento-6"]
    # dependiendo de la cantidad de filas nulas que tenga cada columna es que se sabrá el nivel de jerarquía
    # si la columna no tiene valores entonces el nivel de jerarquía es el nivel de columnas pasadas en el listado
    # y la columna con mas valores nulos es la que tiene el nivel de jerarquía 1
    list_nuls = []
    # el listado tendra la siguiente estructura list_nuls = ["columna","nulos"]
    for i in range(len(column_levels)):
        list_nuls.append([column_levels[i], df[column_levels[i]].isnull().sum()])
    # ordenar el listado de mayor a menor
    list_nuls.sort(key=lambda x: x[1], reverse=True)
    # si dos valores tienen el mismo valor en la posicion 2, quitar la primera y mantener la segunda
    for i in range(len(list_nuls)-1):
        if list_nuls[i][1] == list_nuls[i+1][1]:
            list_nuls.pop(i)
            column_levels.pop(i)
    # AGREGAR LA COLUMNA DE NIVELES
    for i in range(len(column_levels)):
        list_nuls[i].append(len(column_levels)-i)
    # la lista tendra la siguiente estructura ["columna","nulos","nivel"]
    # darle reversa a la lista
    list_nuls.reverse()
    # hacer la condicion, cuano la "columna" tenga un valor nulo, asignarle el nivel "nivel"
    df["hier_level_num"] = None
    df["hier_level_tag"] = None
    for column in list_nuls:
        df.loc[df[column[0]].notnull(), "hier_level_num"] = column[2]
        df.loc[df[column[0]].notnull(), "hier_level_tag"] = column[0]
    return df

# COMMAND ----------

for file in lista:
    print('________   ' + file+ '   ________')
    df = azConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sep=',')

    df.columns = df.columns.str.lower().str.strip().str.replace("\xa0", " ")

    # Eliminar columnas que tengan fy en el nobre
    df.drop(columns=[col for col in df.columns if 'fy' in col], errors='ignore', inplace=True)
    df.drop(columns=[col for col in df.columns if 'ry' in col], errors='ignore', inplace=True)
    df.drop(columns=[col for col in df.columns if 'ydt' in col], errors='ignore', inplace=True)
    df.drop(columns=[col for col in df.columns if 'ytd' in col], errors='ignore', inplace=True)
    df.drop(columns=["_category view","apuam","puam","uam","envase + envases 2","category"], errors='ignore', inplace=True)

    df.drop(columns=["level","aguas level 0","tipo"], errors='ignore', inplace=True)

    # Renombrar "gasif/no gasif." con "segment"
    df = df.rename(columns={"gasif/no gasif.":"segment","ss/ms":"occasion"})
    # replace "S G" a "BEBIDAS REFRESCANTES"
    df.loc[df['segment'] == "S G", "segment"] = "BEBIDAS REFRESCANTES"

    column_levels = ['size','envase','segment','manufacturer','sub brand','sabor','occasion']
    df = set_level_tag(df,column_levels)

    df = rename_dataframe_columns(df, nf.definition_columnas)


    columns_to_move = ['hier_level_num','hier_level_tag']
    df = df[columns_to_move + [col for col in df.columns if col not in columns_to_move]]

    all_columns = list(df.columns)
    cantidad_columnas=12

    df = pd.melt(df, id_vars = all_columns[:cantidad_columnas], var_name="period", value_name="value")

    df["kpi"] = df["kpi"].str.upper()
    df['kpi'] = df['kpi'].replace(nf.dict_replace, regex=True)
    df['to_absolute'] = df['kpi'].map(nf.kpi_measure).fillna(1)

    df = nf.getDate(df)

    df["brand"] = df["sub_brand"]

    df = set_default(df,"hier_num",1)

    df = set_default(df,"source_name","BELIV")
    df = set_default(df,"base","csd")
    df = set_default(df,"geographical_base","one shot pe")

    # Remplazar "," por ""
    df['value'] = df['value'].str.replace(',', '')
    df['value'] = df['value'].str.replace('%', '')
    df['value'] = df['value'].str.replace('$', '')
    # convertir value a float
    df['value'] = df['value'].astype(float)

    # correción de unidades de medida de kpi
    kpi_corregir = ['VTAS. EN VALOR', 'VTAS. EN UNIDADES','PRECIO PROMEDIO POR UNIDAD','DIST. NUM. MANEJANTE MAX', 'DIST. POND. MANEJANTE MAX']
    # multiplicar kpi_value por 1000
    df.loc[df['kpi'].isin(kpi_corregir), 'value'] = df['value'] / 100

    kpi_corregir = ['VTAS. EN UNIDADES EQ (IN HECTOLITROS)','PRECIO PROMEDIO POR UNIDAD EQ (IN HECTOL','SHARE VENTAS UNIDADES EQ. (IN HECTOLITRO']
    # multiplicar kpi_value por 1000
    df.loc[df['kpi'].isin(kpi_corregir), 'value'] = df['value'] * 100

    df.drop_duplicates(inplace=True)

    path_file = str(file.split('.')[0]).replace(' ','')
    print(path_file)
    azConnection.upload_dataframe(df,path_file,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento de Nielsen One Shot PE', ignore=False)
