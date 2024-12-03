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

GLOBALLOG = GlobalLog(filename="Carga de Nielsen One Shot HN",
                      fuente='Carga de Nielsen One Shot HN',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento de Nielsen One Shot HN', ignore=False)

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

lista=['nielsen/one_shots/one_shot_hn_ni/2023/07/07/data.csv']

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
    # AGREGAR LA COLUMNA DE NIVELES
    for i in range(len(column_levels)):
        list_nuls[i].append(len(column_levels)-i)
    # la lista tendra la siguiente estructura ["columna","nulos","nivel"]
    list_nuls = {i[0]: i[2] for i in list_nuls}
    # hacer la condicion, cuano la "columna" tenga un valor nulo, asignarle el nivel "nivel"
    df["hier_level_num"] = None
    df["hier_level_tag"] = None
    for i in range(len(column_levels)):
        df.loc[df[column_levels[i]].notnull(), "hier_level_num"] = list_nuls[column_levels[i]]
        df.loc[df[column_levels[i]].notnull(), "hier_level_tag"] = column_levels[i].upper()
    return df

# COMMAND ----------

for file in lista:
    print('________   ' + file+ '   ________')
    df = azConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)

    # quitar de las flilas "ldesc" cuando venga un "_category" en la fila
    df = df[~df['LDESC'].str.contains('_CATEGORY')]
    # remplazar las columnas abrir y cerrar parentesis
    df['LDESC'] = df['LDESC'].str.replace('(','').str.replace(')','')
    # Replace "WHERE" por "AND" en la columna "LDESC"
    df['SKU_DATA'] = df['LDESC'].str.replace('WHERE','AND')

    df.reset_index(drop=True, inplace=True)

    # HACER UN split de la columna "SKU_DATA" por "AND"
    df["SKU_DATA"] = df["SKU_DATA"].str.split("AND")
    # ahora se debe hacer un split de cada uno de los elementos de la lista por "="
    df["SKU_DATA"] = df["SKU_DATA"].apply(lambda x: [i.split('=') for i in x])
    # Aplicar un trim a cada elemento de la lista
    df["SKU_DATA"] = df["SKU_DATA"].apply(lambda x: [[i[0].strip(),i[1].strip()] for i in x])
    # ahora cada par de elementos de la lista se debe convertir en una columna del dfframe, si las columnas ya existen se debe hacer un merge  de lo contrario se debe crear una nueva columna
    df["SKU_DATA"] = df["SKU_DATA"].apply(lambda x: dict(x))
    df = pd.concat([df.drop(columns='SKU_DATA'), df['SKU_DATA'].apply(pd.Series)], axis=1)

    # Eliminar las columnas SDESC_1,LDESC
    df.drop(columns=['SDESC.1','LDESC','LEVEL'], inplace=True)

    df.columns = df.columns.str.lower().str.strip().str.replace("\xa0", " ")

    # Eliminar columnas que tengan fy en el nobre
    df.drop(columns=[col for col in df.columns if 'fy' in col], errors='ignore', inplace=True)
    df.drop(columns=[col for col in df.columns if 'ry' in col], errors='ignore', inplace=True)
    df.drop(columns=[col for col in df.columns if 'ydt' in col], errors='ignore', inplace=True)
    df.drop(columns=[col for col in df.columns if 'ytd' in col], errors='ignore', inplace=True)

    df.drop(columns=["_category view","category view","apuam","puam","uam"], errors='ignore', inplace=True)

    column_levels = ['segmento-6','fabricante','marca','submarca','light/regular','envase-1','envases 2','tamano-29']

    df = set_level_tag(df,column_levels)

    df = rename_dataframe_columns(df, nf.definition_columnas)

    columns_to_move = ['segment','producer','brand','sub_brand','calorie_rating','container','container_2','size','hier_level_num','hier_level_tag']
    df = df[columns_to_move + [col for col in df.columns if col not in columns_to_move]]

    all_columns = list(df.columns)
    cantidad_columnas=12

    df = pd.melt(df, id_vars = all_columns[:cantidad_columnas], var_name="period", value_name="value")

    df = nf.getDate(df)

    df["kpi"] = df["kpi"].str.upper()
    df['kpi'] = df['kpi'].replace(nf.dict_replace, regex=True)
    # correción de unidades de medida de kpi
    kpi_corregir = ['VTAS. EN UNIDADES (IN 000)',
                    'VTAS. EN UNIDADES EQ (IN 000 LITROS LT)',
                    'VTAS. EN VALOR (IN 000 DOLAR)']
    # multiplicar kpi_value por 1000
    df.loc[df['kpi'].isin(kpi_corregir), 'value'] = df['value'] * 1000000

    df.loc[df['mkt_tag'].isin(['T. HONDURAS',
                               'T. HONDURAS AUTOSERVICIOS',
                               'T. HONDURAS TRADICIONAL']), 'value'] = df['value'] / 100

    df['to_absolute'] = df['kpi'].map(nf.kpi_measure).fillna(1)

    df = set_default(df,"hier_num",1)

    df = set_default(df,"source_name","BELIV")
    df = set_default(df,"base","jugos_nectares")
    df = set_default(df,"geographical_base","one shot hn & ni")

    path_file = str(file.split('.')[0]).replace(' ','')
    print(path_file)
    azConnection.upload_dataframe(df,path_file,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento de Nielsen One Shot HN', ignore=False)
