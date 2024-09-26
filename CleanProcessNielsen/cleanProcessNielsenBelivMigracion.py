# Databricks notebook source
# Secrets necesarios para la instalación de librerías
token = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-TOKEN")
repo = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-REPO")
branch = dbutils.secrets.get(scope="kvBelivDataProd", key="LIBRARY-TOOLS-BRANCH")

# COMMAND ----------

# Instalación de librerías necesarias
%pip install azure-storage-blob
%pip install openpyxl
%pip install pandas
%pip install fsspec
%pip install xlrd
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

# Librerías necesarias para el procedimiento
from sys import getsizeof
import pandas as pd
import numpy as np
import warnings
import time
import zlib
import io
import os
# Módulos necesarios para el procedimiento
from azureconnection import AzureConnection
from librarytools import GlobalLog
from pandas_methods import rename_dataframe_columns

# COMMAND ----------

# Desactivar warnings e impresión de datasets máximos de pandas
warnings.simplefilter("ignore")
pd.set_option("display.max_columns", None)

# COMMAND ----------

# Clase Settings con las configuraciones del procedimiento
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
    SHARE_CONTAINER_NAME      = "share"#os.environ.get('SHARE_CONTAINER_NAME')
    CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
    LOG_FILE      = os.environ.get('LOG_FILE')
    # SAVE FILES
    BELIV_PATH_FILES = "CAM/JNDS/"

# Instancia de las configuraciones del procedimiento
settings = Settings()

# COMMAND ----------

# Instancia del GlobalLog para los logs del procedimiento
global_log = GlobalLog(
    filename="Nielsen CBC",
    fuente="Nielsen CBC",
    dl_connection=settings.DLBELIVDATA_CONNECTION,
    log_container=settings.LOG_CONTAINER,
    log_file=settings.LOG_FILE,
    zona="zona-procesados",
    origen="zona-crudos",
)

# COMMAND ----------

# Diccionarios de renombres
categorical_names={
            # variantes de la columna "base"
            "jugos nectares beb. refresc.":["base",str],
            # variantes de la columna "brand"
            "marca":["brand",str],
            # variantes de la columna "calorie_rating"
            "light/regular":["calorie_rating",str],
            # variantes de la columna "container"
            "envase-1":["container",str],

            # variantes de la columna "container 2"
            "envases 2":["packing",str], ############################################
            # variantes de la columna "flavor"

            # variantes de la columna "hierarchy_level"
            "hierarchy_level":["hierarchy_level",int],
            # variantes de la columna "hierarchy_level_name"
            "hierarchy_level_name":["hierarchy_level_name",str],
            # variantes de la columna "hierarchy_number"
            "hierarchy_number":["hierarchy_number",int],
            # variantes de la columna "mkt_description"
            "market description":["mkt_description",str],
            # variantes de la columna "mkt_id"
            "market_id":["mkt_id",str],

            # variantes de la columna "consumption_occasion"

            # variantes de la columna "ocassion_dict"

            # variantes de la columna "cume_end_dt"
            "cume_end_dt":["cume_end_dt",str],
            # variantes de la columna "producer"
            "fabricante":["producer",str],
            # variantes de la columna "product_id"
            "product_id":["product_id",int],

            # variantes de la columna "returnability"

            # variantes de la columna "package"

            # variantes de la columna "holding"

            # variantes de la columna "segment"
            "segmento-6":["segment",str],
            # variantes de la columna "size"
            "tamano-29":["size",str],
            # variantes de la columna "sub_brand"
            "submarca":["sub_brand",str],
            # fact
            "fact":["fact",str],
            "value":["value",float],
            # period ending date
            "period":["period","date"],
            "year":["year",int],
            "month":["month",int],
}

# Listado de columnas que se eliminarán
list_to_delete = ["period_id"]

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
    azConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azConnection.connect()
except Exception as e:
    global_log.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True)

# COMMAND ----------

def delete_columns(df, list_to_delete):
    # Eliminar las columnas del df con la lista
    for col in list_to_delete:
        if col in df.columns:
            df.drop(columns=col, inplace=True)
    return df

def unzip_to_dataframe(azConnection, CONTAINER_NAME, file):
    # Se descarga el 
    data = azConnection.download_in_memory(
        container=CONTAINER_NAME,
        path=file,
    )
    # Se descomprime el archivo
    data = zlib.decompress(data, 16+zlib.MAX_WBITS)
    # leer archivo como dataframe
    return pd.read_csv(io.BytesIO(data), sep="|")

# COMMAND ----------

def read_dfs_by_code(files,code):
    for file in files:
        if code in file:
            if "aggregated_data" in file:
                df_agg   = unzip_to_dataframe(azConnection, settings.SHARE_CONTAINER_NAME, file)
            elif "characteristics_ref" in file:
                df_char  = unzip_to_dataframe(azConnection, settings.SHARE_CONTAINER_NAME, file)
                df_char  = df_char[df_char["dimension"] != "PRD"]
            elif "facts_ref" in file:
                df_fact = unzip_to_dataframe(azConnection, settings.SHARE_CONTAINER_NAME, file)
                df_fact.reset_index(drop=True, inplace=True)
            # El archivo de Hierarchies no se va a usar
            #elif "hierarchies_ref" in file:
            #    df_hier   = unzip_to_dataframe(azConnection, settings.SHARE_CONTAINER_NAME, file)
            elif "market_dim" in file:
                df_mark   = unzip_to_dataframe(azConnection, settings.SHARE_CONTAINER_NAME, file)
            elif "period_dim" in file:
                df_period = unzip_to_dataframe(azConnection, settings.SHARE_CONTAINER_NAME, file)
                df_period["period"] = pd.to_datetime(df_period["period_ending_datetime"])
                # sacar la columna year & month
                df_period["year"] = df_period["period"].dt.year
                df_period["month"] = df_period["period"].dt.month
                # dejar la columa period en tipo date
                df_period["period"] = df_period["period"].dt.date
                df_period = df_period[["period_id","period","year","month"]]
            elif "product_dim" in file:
                df_prod   = unzip_to_dataframe(azConnection, settings.SHARE_CONTAINER_NAME, file)
        else:
            continue
    return df_agg,df_char,df_fact,df_mark,df_period,df_prod

def uniform_dataframes(df_agg,df_char,df_fact,df_mark,df_period,df_prod):
    df_joined = pd.merge(df_agg,df_prod,how="inner",on="product_id")
    # aggregate + prod + market with inner join
    df_joined = pd.merge(df_joined,df_mark[["market_id","MRKT_DSC_SHRT"]],how="inner",on="market_id")
    # Left join to period table
    df_joined = pd.merge(df_joined,df_period,how="left",on="period_id")
    # Melt df_char to get the columns names
    df_joined.columns = df_joined.columns.to_series().map(lambda key:df_char.set_index("column_name")["char_description"].to_dict().get(key, key))
    # Melt df_fact to get the columns names
    df_joined.columns = df_joined.columns.to_series().map(lambda key:df_fact.set_index("fact_column")["fact_description"].to_dict().get(key, key))
    # Hacer un listado de columnas fact_column basada en la columna fact_column del df_fact sin indice
    facts_columns = df_fact["fact_description"].to_list()
    # Listado de columnas que no sean factores
    all_columns_nofacts = [col for col in df_joined.columns if col not in facts_columns]
    # Hacer un melt del dataframe con las columnas que no sean factores
    df_joined_melt = pd.melt(df_joined, id_vars=all_columns_nofacts, value_vars=facts_columns, var_name="fact", value_name="value")
    return df_joined_melt

# COMMAND ----------

# Días y archivos obtenidos de la zona de crudos
files = azConnection.blobs_from(
    dias=-1,
    container=settings.SHARE_CONTAINER_NAME,
    basePath=settings.BELIV_PATH_FILES,
    extension="gz",
)

codes=[]
# Una vez obtenidos los archivos, se procede a descargarlos y descomprimirlos
for file in files:
    # Obtener la fecha del archivo
    #file_date = "/".join(str(file.replace(settings.BELIV_PATH_FILES,"")).split("/")[0:3])
    # Nombre del archivo
    file_name = file.split("/")[-1]
    # obtener los codigos de archivos
    file_code = file_name.split("_").pop().split(".")[0]
    # obtener el pais del archivo: CBC_NIC_GASEOSAS_hierarchies_ref_325703.txt.gz
    pais = file_name.split("_")[1]
    # OBTENER LA CATEGORIA DEL ARCHIVO "GASEOSAS"
    base=file_name.split("_")[2]
    #code=[file_code,pais,base,file_date]
    code=[file_code,pais,base]
    codes.append(code)
# Eliminar duplicados
codes = list(set(map(tuple, codes)))

# COMMAND ----------

codes

# COMMAND ----------

# Los archivos vienen agrupados por codigos y son 8 archivos por cada código, descomprimir y unir los archivos
for code in codes:
    print("**"*50)
    print("|-> Codigo: ",code[0])
    #print("|-> fecha:  ",code[3])
    print("|-> Pais:   ",code[1])
    print("|-> base:   ",code[2])

    df_agg,df_char,df_fact,df_mark,df_period,df_prod=read_dfs_by_code(files,code[0])
    for period in df_period["period_id"]:
        # Filter the dataframe by period
        df_agg_period = df_agg.loc[df_agg["period_id"]==period]
        # Unir los dataframes
        df_joined_melt_period = uniform_dataframes(df_agg_period,df_char,df_fact,df_mark,df_period,df_prod)
        # Borrar columnas que no sean necesarias
        df_joined_melt_period = delete_columns(df_joined_melt_period, list_to_delete)
        # Select and convert columns
        df_joined_melt_period = rename_dataframe_columns(df_joined_melt_period, categorical_names)
        # Extraer periodo en año y mes
        period_str = str(df_joined_melt_period['year'].iloc[0])+"_"+ str(df_joined_melt_period['month'].iloc[0]).zfill(2)

        # cargar en nielsen/nielsen_migracion/
        nl_path=f"nielsen/nielsen_migracion/{settings.BELIV_PATH_FILES}/2024/08/20/cam_jnds_"+code[0]+"_"+period_str
        azConnection.upload_dataframe(df_joined_melt_period,nl_path,settings.PROCESADOS_CONTAINER_NAME)
