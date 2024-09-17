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
    CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
    LOG_FILE      = os.environ.get('LOG_FILE')
    # SAVE FILES
    BELIV_PATH_FILES = "nielsen/compra_cbc/"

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

# Diccionarios de renombres
categorical_names={
            # variantes de la columna "base"
            "bebidas gaseosas":["base",str],
            "gaseosas + agua mineral":["base",str],
            "soft drinks":["base",str],
            # variantes de la columna "brand"
            "brand":["brand",str],
            "brand i":["brand",str],
            "marca":["brand",str],
            "marcas":["brand",str],
            # variantes de la columna "calorie_rating"
            "regular/light":["calorie_rating",str],
            "reg_light":["calorie_rating",str],
            # variantes de la columna "container"
            "material del envase":["container",str],
            "total empaque":["container",str],
            # variantes de la columna "flavor"
            "flavor 2580":["flavor",str],
            "limas y naranjas":["flavor",str],
            "sabor":["flavor",str],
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
            "ocassions":["consumption_occasion",str],
            # variantes de la columna "ocassion_dict"
            "serving":["ocassion_dict",str],
            "ss_ms":["ocassion_dict",str],
            "personal/familiar":["ocassion_dict",str],
            # variantes de la columna "period_ending_datetime"
            "period_ending_datetime":["period_ending_datetime",str],
            # variantes de la columna "producer"
            "fabricante":["producer",str],
            "manufacturer":["producer",str],
            "manufacturer i":["producer",str],
            # variantes de la columna "product_id"
            "product_id":["product_id",int],
            # variantes de la columna "returnability"
            "package":["returnability",str],
            "ret/no ret":["returnability",str],
            "retornable":["returnability",str],
            # variantes de la columna "package"
            "package 2594":["returnability",str],
            # variantes de la columna "holding"
            "holding co":["holding",str],
            # variantes de la columna "segment"
            "segmento":["segment",str],
            "segmento-37":["segment",str],
            # variantes de la columna "size"
            "peso":["size",str],
            "size":["size",str],
            "size 993":["size",str],
            "total tamanos":["size",str],
            # variantes de la columna "sub_brand"
            "sub brand 2750":["sub_brand",str],
            "submarca":["sub_brand",str],
            # fact
            "fact":["fact",str],
            "value":["value",float],
}

# Listado de columnas que se eliminarán
list_to_delete = ["OCCASIONS COLAS/SABORES","INDUSTRY GASEOSAS + BLUR","TYPE 2749","ITEM CODE"]

# Listado de paises que se renombrarán
map_country={
    "PE":"PERÚ",
    "NIC":"NICARAGUA",
    "PR":"PUERTO RICO",
    "EC":"ECUADOR",
    "GUA":"GUATEMALA",
    "ELS":"EL SALVADOR",
    "HON":"HONDURAS"
}

# COMMAND ----------

def read_dfs_by_code(files,code):
    for file in files:
        if code in file:
            if "aggregated_data" in file:
                df_agg   = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, file)
            elif "characteristics_ref" in file:
                df_char  = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, file)
                df_char  = df_char[df_char["dimension"] != "PRD"]
            elif "facts_ref" in file:
                df_fact = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, file)
                df_fact.reset_index(drop=True, inplace=True)
            # El archivo de Hierarchies no se va a usar
            #elif "hierarchies_ref" in file:
            #    df_hier   = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, file)
            elif "market_dim" in file:
                df_mark   = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, file)
            elif "period_dim" in file:
                df_period = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, file)
            elif "product_dim" in file:
                df_prod   = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, file)
        else:
            continue
    return df_agg,df_char,df_fact,df_mark,df_period,df_prod

def uniform_dataframes(df_agg,df_char,df_fact,df_mark,df_period,df_prod):
    df_joined = pd.merge(df_agg,df_prod,how="inner",on="product_id")
    # aggregate + prod + market with inner join
    df_joined = pd.merge(df_joined,df_mark[["market_id","MRKT_DSC_SHRT"]],how="inner",on="market_id")
    # Left join to period table
    df_joined = pd.merge(df_joined,df_period[["period_id","period_ending_datetime"]],how="left",on="period_id")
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
    dias=45,
    container=settings.CRUDOS_CONTAINER_NAME,
    basePath=settings.BELIV_PATH_FILES,
    extension="gz",
)

codes=[]
# Una vez obtenidos los archivos, se procede a descargarlos y descomprimirlos
for file in files:
    # Obtener la fecha del archivo
    file_date = "/".join(str(file.replace(settings.BELIV_PATH_FILES,"")).split("/")[0:3])
    # Nombre del archivo
    file_name = file.split("/")[-1]
    # obtener los codigos de archivos
    file_code = file_name.split("_").pop().split(".")[0]
    # obtener el pais del archivo: CBC_NIC_GASEOSAS_hierarchies_ref_325703.txt.gz
    pais = file_name.split("_")[1]
    # OBTENER LA CATEGORIA DEL ARCHIVO "GASEOSAS"
    base=file_name.split("_")[2]
    code=[file_code,pais,base,file_date]
    codes.append(code)
# Eliminar duplicados
codes = list(set(map(tuple, codes)))

# COMMAND ----------

# Los archivos vienen agrupados por codigos y son 8 archivos por cada código, descomprimir y unir los archivos
for code in codes:
    print("**"*50)
    print("|-> Codigo: ",code[0])
    print("|-> fecha:  ",code[3])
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
        # if column "base" is not in the dataframe, add it
        if 'base' not in df_joined_melt_period.columns:
            df_joined_melt_period['base'] = code[2]
        # If 'segment' is not in the dataframe, copy base column
        if 'segment' not in df_joined_melt_period.columns:
            df_joined_melt_period['segment'] = df_joined_melt_period['base']
        # colas + sabores
        if 'colas + sabores' in df_joined_melt_period.columns:
            # pasar "NOT APPLICABLE" A None
            df_joined_melt_period['colas + sabores'] = df_joined_melt_period['colas + sabores'].fillna("NA")
            df_joined_melt_period['colas + sabores'] = df_joined_melt_period['colas + sabores'].apply(lambda x: "NA" if x == 'NOT APPLICABLE' else x)
            # Hacer un subdataframe solo con valores NA
            df_joined_melt_period_na = df_joined_melt_period[df_joined_melt_period['colas + sabores']=="NA"]
            # Eliminar de df_joined_melt_period los valores NA
            df_joined_melt_period = df_joined_melt_period[df_joined_melt_period['colas + sabores']!="NA"]
            # para el dataframe df_joined_melt_period_na, copiar el valor de la columna segment a colas + sabores
            df_joined_melt_period_na['colas + sabores'] = df_joined_melt_period_na['segment']
            # concatenar los dataframes
            df_joined_melt_period = pd.concat([df_joined_melt_period,df_joined_melt_period_na])
            # copiar la columna segment a colas + sabores
            df_joined_melt_period['segment'] = df_joined_melt_period['colas + sabores']
            # Eliminar la columna segment
            df_joined_melt_period.drop(['colas + sabores'], axis=1, inplace=True)
        # Agregar el país y el código
        df_joined_melt_period['country'] = code[1]
        df_joined_melt_period['file_code'] = code[0]
        # Cambiar los prefijos de los paises al Nombre
        # If not exist, dejar como esta
        df_joined_melt_period['country'] = df_joined_melt_period['country'].apply(lambda x: map_country[x] if x in map_country.keys() else x)
        # convertir la fecha ending datetime a datetime
        df_joined_melt_period['period'] = pd.to_datetime(df_joined_melt_period['period_ending_datetime'],format='%Y-%m-%d')
        df_joined_melt_period['year']   = df_joined_melt_period['period'].dt.year
        df_joined_melt_period['month']  = df_joined_melt_period['period'].dt.month
        # una variable que tenga el año y mes del periodo
        period_str=df_joined_melt_period['period'].dt.strftime('%Y_%m').unique()[0]
        # Group la columna df_joined
        df_joined_melt_period['period'] = df_joined_melt_period['period'].dt.date

        df_joined_melt_period.drop(['period_ending_datetime','period_id'], axis=1, inplace=True)

        # Generar el path para subir el archivo
        load_path = settings.BELIV_PATH_FILES+code[1]+"/"+code[3]+"/"+code[1]+"_"+code[0]+"_"+period_str
        print(load_path)
        # Carga de los datos en la zona de procesados
        azConnection.upload_dataframe(df_joined_melt_period,load_path,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# Log del inicio del procesamiento de la data de Dichter
global_log.info("Inicio del procesamiento de Nielsen CBC", ignore=True)
