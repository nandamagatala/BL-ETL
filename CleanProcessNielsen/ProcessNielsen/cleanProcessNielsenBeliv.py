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
import pandas as pd
import warnings
import time
import zlib
import io
import gc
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
    CRUDOS_CONTAINER_NAME     = dbutils.secrets.get(scope=env_mode, key='CRUDOS-CONTAINER-NAME')
    PROCESADOS_CONTAINER_NAME = dbutils.secrets.get(scope=env_mode, key='PROCESADOS-CONTAINER-NAME')
    # LOG
    LOG_CONTAINER = dbutils.secrets.get(scope=env_mode, key='LOG-CONTAINER')
    LOG_FILE      = dbutils.secrets.get(scope=env_mode, key='LOG-FILE')
    # SAVE FILES
    BELIV_PATH_FILES = "nielsen/nielsen_migracion/"

# Instancia de las configuraciones del procedimiento
settings = Settings()

# COMMAND ----------

# Instancia del GlobalLog para los logs del procedimiento
global_log = GlobalLog(
    filename="Nielsen Beliv",
    fuente="Nielsen Beliv",
    dl_connection=settings.DLBELIVDATA_CONNECTION,
    log_container=settings.LOG_CONTAINER,
    log_file=settings.LOG_FILE,
    zona="zona-procesados",
    origen="zona-crudos",
)

global_log.info('Inicio de procesamiento de Nielsen Beliv', ignore=False)

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
    azConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azConnection.connect()
except Exception as e:
    global_log.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True)

# COMMAND ----------

# Diccionarios de renombres
dict_nielsen_beliv = {
            # variantes de la columna "base"
            "base":["base",str],
            # variantes de la columna "brand"
            "marca":["brand",str],
            "marcas":["brand",str],
            # variantes de la columna "calorie_rating"
            "light/regular":["calorie_rating",str],
            "regular/light":["calorie_rating",str],
            # variantes de la columna "bulk"
            "aguas sin bulk":["bulk",str],
            # variantes de la columna "container"
            "envase":["container",str],
            "envase-1":["container",str],
            "empaque/envase":["container",str],
            # variantes de la columna "container 2"
            "envases 2":["container_2",str],
            # variantes de la columna "flavor"
            "sabor":["flavor",str], # versión para, beliv_ecuador/aguas
            # variantes de la columna "hier_level_num"
            "hierarchy_level":["hier_level_num",int],
            # variantes de la columna "hier_level_tag"
            "hierarchy_level_name":["hier_level_tag",str],
            # variantes de la columna "hier_num"
            "hierarchy_number":["hier_num",int],
            # variantes de la columna "mkt_tag"
            "market description":["mkt_tag",str],
            # variantes de la columna "mkt_id"
            "market_id":["mkt_code",str],
            # variantes de la columna "per_code"
            "period_id":["per_code",str],

            # variantes de la columna "consumption_occasion"

            # variantes de la columna "ocassion_dict"
            "personal/familiar":['occasion',str], # versión para, beliv_ecuador/aguas
            # variantes de la columna "cume_end_dt"
            "cume_end_dt":["cume_end_dt",str],
            # variantes de la columna "producer"
            "fabricante":["producer",str],
            # variantes de la columna "product_id"
            "product_id":["prod_code",str],
            # variantes de la columna "product_id"
            "file_code":["file_code",int],

            # variantes de la columna "returnability"
            "ret/no ret":["returnability",str],
            # variantes de la columna "package"

            # variantes de la columna "holding"

            # variantes de la columna "segment"
            "segmento-6":["segment",str],
            "segmento-4":["segment",str],
            "segmentos":["segment",str], # versión para, cam/aguas
            "segmento":["segment",str], # versión para, beliv_ecuador/gaseosas
            "aguas":["segment",str], # versión para, beliv_ecuador/aguas
            "bebidas energeticas":["segment",str], #versión para, beliv_ecuador/energia
            # variantes de la columna "size"
            "tamanos":["size",str],
            "tamano-29":["size",str],
            "total tamanos":["size",str],
            "peso":["size",str], # versión para, beliv_ecuador/aguas
            # variantes de la columna "sub_brand"
            "submarca-10":["sub_brand",str],
            "submarca":["sub_brand",str],
            # kpi
            "kpi":["kpi",str],
            "value":["value",float],
            # period ending date
            "period":["period","datetime64[ns]"],
            "report_date":["report_date","datetime64[ns]"],
            "year":["year",int],
            "month":["month",int],
}

# Listado de columnas que se eliminarán
list_to_delete = []

# COMMAND ----------

def unzip_to_dataframe(azConnection, CONTAINER_NAME, file):
    # Se descarga el archivo zip en memoria
    data = azConnection.download_in_memory(
        container=CONTAINER_NAME,
        path=file,
    )
    # Se descomprime el archivo
    data = zlib.decompress(data, 16+zlib.MAX_WBITS)
    # leer archivo como dataframe
    return pd.read_csv(io.BytesIO(data), sep="|")

# COMMAND ----------

def read_dfs(files,date):
    # Nombres de los archivos
    fila_agg  = [file for file in files if "aggregated_data" in file][0]
    file_mark = [file for file in files if "market_dim" in file][0]
    file_prod = [file for file in files if "product_dim" in file][0]
    file_period = [file for file in files if "period_dim" in file][0]
    file_char = [file for file in files if "characteristics_ref" in file][0]
    file_fact = [file for file in files if "facts_ref" in file][0]
    # 
    df_agg  = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, fila_agg)

    # 
    df_prod = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, file_prod)

    # 
    df_joinedData = pd.merge(df_agg,df_prod,how="inner",on="product_id")

    del df_agg
    del df_prod
    gc.collect()

    # 
    df_mark  = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, file_mark)
    # aggregate + prod + market with inner join
    df_joinedData = pd.merge(df_joinedData,df_mark[["market_id","MRKT_DSC_SHRT"]],how="inner",on="market_id")

    del df_mark
    gc.collect()

    # 
    df_per = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, file_period)
    if "report_date" not in df_per.columns:
        df_per["report_date"] = pd.to_datetime(date)
    # 
    df_joinedData = pd.merge(df_joinedData,df_per[["period_id","report_date","period_ending_datetime"]],how="left",on="period_id")

    del df_per
    gc.collect()

    df_char = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, file_char)
    df_char = df_char[df_char["dimension"] != "PRD"]
    # Hacer un listado de columnas char_column basada en la columna char_column del df_char sin indice
    df_joinedData.columns = df_joinedData.columns.to_series().map(lambda key:df_char.set_index("column_name")["char_description"].to_dict().get(key, key))

    # 
    df_fact = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, file_fact)
    df_fact.reset_index(drop=True, inplace=True)
    # Hacer un listado de columnas fact_column basada en la columna fact_column del df_fact sin indice
    facts_columns = df_fact["fact_description"].to_list()
    # Renombrar las columnas del df_joinedData con el diccionario de renombres
    df_joinedData.columns = df_joinedData.columns.to_series().map(lambda key:df_fact.set_index("fact_column")["fact_description"].to_dict().get(key, key))

    del df_char
    del df_fact
    gc.collect()

    # El archivo de Hierarchies no se va a usar
    #elif "hierarchies_ref" in file:
    #    df_hier   = unzip_to_dataframe(azConnection, settings.CRUDOS_CONTAINER_NAME, file)
    return df_joinedData, facts_columns

# COMMAND ----------

def getDate_YM(per_year_month_day):
    return per_year_month_day[:7] + "-01"

def get_files_by_code(files_gz):
    date_codes = []
    for file in files_gz:
        report_date = "/".join(file.split("/")[-4:-1])
        file_code = file.split("_").pop().split(".")[0]
        date_codes.append([report_date,file_code])
    date_codes = list(set(map(tuple,date_codes)))
    return date_codes

def cleaData(df_joinedData_period,base_path):
    df_joinedData_period["period"] = df_joinedData_period["period_ending_datetime"].apply(getDate_YM)
    df_joinedData_period["period"] = pd.to_datetime(df_joinedData_period["period"])
    df_joinedData_period["year_month"] = df_joinedData_period["period"].dt.strftime("%Y_%m")

    df_joinedData_period.drop(columns=["period_ending_datetime"], errors='ignore', inplace=True)
    if base_path == "CAM/AGUA/":
        df_joinedData_period.drop(columns=["AGUA EMBOTELLADA CABCORP"], errors='ignore', inplace=True)
        df_joinedData_period['geographical_base'] = "beliv_centro_america"
        df_joinedData_period['base'] = "aguas"
        df_joinedData_period['sub_brand'] = "MARCA"

    if base_path == "CAM/JNDS/":
        df_joinedData_period.drop(columns=["JUGOS NECTARES BEB. REFRESC."], errors='ignore', inplace=True)
        df_joinedData_period['geographical_base'] = "beliv_centro_america"
        df_joinedData_period['base'] = "jugos_nectares"
    
    if base_path == "EC/AGUA/":
        df_joinedData_period['geographical_base'] = "beliv_ecuador"
        df_joinedData_period['base'] = "aguas"
    
    if base_path == "EC/ENERGIA/":
        df_joinedData_period['geographical_base'] = "beliv_ecuador"
        df_joinedData_period['base'] = "energizantes"

    if base_path == "EC/GASEOSAS/":
        df_joinedData_period['geographical_base'] = "beliv_ecuador"
        df_joinedData_period['base'] = "csd"

    return df_joinedData_period

# COMMAND ----------

bases = [
    "CAM/AGUA/",
    "CAM/JNDS/",
    "EC/AGUA/",
    "EC/ENERGIA/",
    "EC/GASEOSAS/",
]

Dias = 4

# COMMAND ----------

for base in bases:
    # Días y archivos obtenidos de la zona de crudos
    files_base_gz = azConnection.blobs_from(
        dias=Dias,
        container=settings.CRUDOS_CONTAINER_NAME,
        basePath=settings.BELIV_PATH_FILES + base,
        extension="gz",
    )
    dates_codes = get_files_by_code(files_base_gz)

    # Los archivos vienen agrupados por codigos y son 8 archivos por cada código, descomprimir y unir los archivos
    for date_code in dates_codes:
        # Extract metadata
        print("="*100)
        print("="*100)
        print("Procesando base: ",base)
        print("Procesando fecha: ",date_code[0])
        print("Procesando codigo: ",date_code[1])
        start = time.time()

        # filtrar files_base_gz por fecha y código, aplicar date_code[0] y date_code[1] para filtrar fecha y código
        files_filtered = [file for file in files_base_gz if date_code[0] in file and date_code[1] in file]

        # Leer los dataframes de los archivos filtrados
        df_joinedData, facts_columns=read_dfs(files_filtered,date_code[0])
        df_joinedData["file_code"] = date_code[1]

        print("|-> Antes del melt toma ",time.time()-start)
        # Recorrer las filas del dataframe conjunto
        for row_per in df_joinedData["period_id"].unique():
            start = time.time()
            print(" |  ........................................................................................  |")
            print(" |-> Inicio de lectura de Mes:",row_per)
            df_joinedData_period = df_joinedData[df_joinedData['period_id'] == row_per].copy()
            df_joinedData = df_joinedData[df_joinedData['period_id'] != row_per].copy()

            df_joinedData_period = cleaData(df_joinedData_period,base)

            all_columns_nofacts = [col for col in df_joinedData_period.columns if col not in facts_columns]

            melt_time = time.time()
            df = pd.melt(df_joinedData_period, id_vars=all_columns_nofacts,value_vars=facts_columns,var_name='kpi',value_name='value')

            print(" |-> Hasta el melt toma ",time.time()-start," El tiempo de melt fue de ",time.time()-melt_time)

            del df_joinedData_period
            gc.collect()

            load_path=settings.BELIV_PATH_FILES+base+date_code[0]+"/"+base.lower().replace("/","_")+date_code[1]+"_"+df["year_month"].unique()[0]
            df.drop(columns=["year_month"], errors='ignore', inplace=True)

            df = rename_dataframe_columns(df, dict_nielsen_beliv)

            print(" |-> Carga de datos a:\n",load_path)
            azConnection.upload_dataframe(df,load_path,settings.PROCESADOS_CONTAINER_NAME)
            end = time.time()
            print(" |-> Fin de carga del mes :", (end-start), "s")
            del df
            gc.collect()
        del df_joinedData
        gc.collect()

# COMMAND ----------

global_log.info('Fin de procesamiento de Nielsen Beliv', ignore=False)
