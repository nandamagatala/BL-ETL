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
    CBC_PATH_FILES = "nielsen/compra_cbc/"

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

global_log.info('Inicio de procesamiento de Nielsen CBC', ignore=False)

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
    azConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azConnection.connect()
except Exception as e:
    global_log.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True)

# COMMAND ----------

# Diccionarios de renombres
dict_nielsen_cbc={
            # variantes de la columna "base"
            "base":["base",str],
            # variantes de la columna "brand"
            "brand":["brand",str],
            "brand i":["brand",str],
            "marca":["brand",str],
            "marcas":["brand",str],
            # variantes de la columna "calorie_rating"
            "regular/light":["calorie_rating",str],
            "reg_light":["calorie_rating",str],
            # variantes de la columna "container"
            "envase":["container",str],
            "empaque/envase":["container",str],
            "material del envase":["container",str],
            "total empaque":["container",str],
            # variantes de la columna "flavor"
            "flavor 2580":["flavor",str],
            "limas y naranjas":["flavor",str],
            "sabor":["flavor",str],
            # variantes de la columna "hierarchy_level"
            "hierarchy_level":["hier_level_num",int],
            # variantes de la columna "hierarchy_level_name"
            "hierarchy_level_name":["hier_level_tag",str],
            # variantes de la columna "hierarchy_number"
            "hierarchy_number":["hier_num",int],
            # variantes de la columna "consumption_occasion"
            "ocassions":["consumption_occasion",str],
            # variantes de la columna "occasion"
            "serving":["occasion",str],
            "ss_ms":["occasion",str],
            "personal/familiar":["occasion",str],
            # variantes de la columna "producer"
            "fabricante":["producer",str],
            "manufacturer":["producer",str],
            "manufacturer i":["producer",str],
            # variantes de la columna "product_id"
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
            "tamano":["size",str],
            "tamanos":["size",str],
            "total tamanos":["size",str],
            # variantes de la columna "sub_brand"
            "submarca-10":["sub_brand",str],
            "sub marca c":["sub_brand",str],
            "sub brand 2750":["sub_brand",str],
            "submarca":["sub_brand",str],
            ##############################################################################################################
            # DATOS CONCISTENTES
            "product_id":['prod_code',str],
            "market_id":["mkt_code",str],
            "period_id":["per_code",str],

            # Variables de mkt_tag
            "market description":["mkt_tag",str],

            "period":["period","datetime64[ns]"],
            "kpi":["kpi",str],
            "value":["value",float],

            "report_date":["report_date","datetime64[ns]"],
            "geographical_base":['geographical_base',str],
            "base":['base',str],
            "file_code":['file_code',str],
}

# Listado de columnas que se eliminarán
list_to_delete = ["OCCASIONS COLAS/SABORES","INDUSTRY GASEOSAS + BLUR","TYPE 2749","ITEM CODE"]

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

    # 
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
    dates_bases_countries_codes = []
    for file in files_gz:
        report_date = "/".join(file.split("/")[-4:-1])
        file_name = file.split("/")[-1]
        file_code = file_name.split("_").pop().split(".")[0]
        file_base = file_name.split("_")[2]
        file_country = file_name.split("_")[1]
        dates_bases_countries_codes.append([report_date,file_base,file_country,file_code])
    dates_bases_countries_codes = list(set(map(tuple,dates_bases_countries_codes)))
    return dates_bases_countries_codes

def cleaData(df_joinedData_period,base_path):
    df_joinedData_period["period"] = df_joinedData_period["period_ending_datetime"].apply(getDate_YM)
    df_joinedData_period["period"] = pd.to_datetime(df_joinedData_period["period"])
    df_joinedData_period["year_month"] = df_joinedData_period["period"].dt.strftime("%Y_%m")
    df_joinedData_period['geographical_base'] = "cbc"

    df_joinedData_period.drop(columns=["period_ending_datetime"], errors='ignore', inplace=True)

    if base_path == "SOFTDRINKS":
        df_joinedData_period.drop(columns=["SOFTDRINKS"], errors='ignore', inplace=True)
        df_joinedData_period.drop(columns=["SOFT DRINKS"], errors='ignore', inplace=True)
        df_joinedData_period['base'] = "soft_drinks"


    if base_path == "GASEOSAS":
        # Cambiar base a "GASEOSAS + AGUA MINERAL" si existe la columna
        if 'GASEOSAS + AGUA MINERAL' in df_joinedData_period.columns:
            df_joinedData_period.rename(columns={"GASEOSAS + AGUA MINERAL":"base"}, inplace=True)
        if 'BEBIDAS GASEOSAS' in df_joinedData_period.columns:
            df_joinedData_period.rename(columns={"BEBIDAS GASEOSAS":"base"}, inplace=True)
        #df_joinedData_period['base'] = "carbonatadas"


    if 'COLAS + SABORES' in df_joinedData_period.columns:
        # pasar "NOT APPLICABLE" A None
        df_joinedData_period['COLAS + SABORES'] = df_joinedData_period['COLAS + SABORES'].fillna("NA")
        df_joinedData_period['COLAS + SABORES'] = df_joinedData_period['COLAS + SABORES'].apply(lambda x: "NA" if x == 'NOT APPLICABLE' else x)
        # Hacer un subdataframe solo con valores NA
        df_joinedData_period_na = df_joinedData_period[df_joinedData_period['COLAS + SABORES']=="NA"]
        # Eliminar de df_joinedData_period los valores NA
        df_joinedData_period = df_joinedData_period[df_joinedData_period['COLAS + SABORES']!="NA"]
        # para el dataframe df_joinedData_period_na, copiar el valor de la columna segment a COLAS + SABORES
        df_joinedData_period_na['COLAS + SABORES'] = df_joinedData_period_na['SEGMENTO-37']
        # concatenar los dataframes
        df_joinedData_period = pd.concat([df_joinedData_period,df_joinedData_period_na])
        # copiar la columna segment a COLAS + SABORES
        df_joinedData_period['SEGMENTO-37'] = df_joinedData_period['COLAS + SABORES']
        # Eliminar la columna segment
        df_joinedData_period.drop(['COLAS + SABORES'], axis=1, inplace=True)


    #"bebidas gaseosas":["base",str],
    #"gaseosas + agua mineral":["base",str],
    #"soft drinks":["base",str],

    # Borrar columnas que no sean necesarias
    df_joinedData_period = df_joinedData_period.drop(columns=list_to_delete, errors='ignore')

    return df_joinedData_period

# COMMAND ----------

Dias = 4

# COMMAND ----------

# Días y archivos obtenidos de la zona de crudos
files_base_gz = azConnection.blobs_from(
    dias=Dias,
    container=settings.CRUDOS_CONTAINER_NAME,
    basePath=settings.CBC_PATH_FILES,
    extension="gz",
)
dates_bases_countries_codes = get_files_by_code(files_base_gz)

# COMMAND ----------

# Los archivos vienen agrupados por codigos y son 8 archivos por cada código, descomprimir y unir los archivos
for date_base_country_code in dates_bases_countries_codes:
    print("**"*50)
    print("|-> Codigo: ",date_base_country_code[3])
    print("|-> fecha:  ",date_base_country_code[0])
    print("|-> Pais:   ",date_base_country_code[2])
    print("|-> base:   ",date_base_country_code[1])

    start = time.time()

    # filtrar files_base_gz por fecha, código y pais, aplicar date_base_country_code[0], date_base_country_code[1] y date_base_country_code[1]  para filtrar fecha, código y pais
    files_filtered = [file for file in files_base_gz if date_base_country_code[0] in file and date_base_country_code[1] in file and date_base_country_code[2] in file]

    # Leer los dataframes de los archivos filtrados
    df_joinedData, facts_columns = read_dfs(files_filtered,date_base_country_code[0])
    df_joinedData["file_code"] = date_base_country_code[3]
    df_joinedData["country"] = date_base_country_code[2]

    print("|-> Antes del melt toma ",time.time()-start)
    # Recorrer las filas del dataframe conjunto
    for row_per in df_joinedData["period_id"].unique():
        start = time.time()
        print(" |   ........................................................................................   |")
        print(" |-> Inicio de lectura de Mes:",row_per)
        df_joinedData_period = df_joinedData[df_joinedData['period_id'] == row_per].copy()
        df_joinedData = df_joinedData[df_joinedData['period_id'] != row_per].copy()

        df_joinedData_period = cleaData(df_joinedData_period,date_base_country_code[1])

        all_columns_nofacts = [col for col in df_joinedData_period.columns if col not in facts_columns]

        melt_time = time.time()
        df = pd.melt(df_joinedData_period, id_vars=all_columns_nofacts,value_vars=facts_columns,var_name='kpi',value_name='value')

        print(" |-> Hasta el melt toma ",time.time()-start," El tiempo de melt fue de ",time.time()-melt_time)
        del df_joinedData_period

        file_name = date_base_country_code[2] + "_" + date_base_country_code[1] + "_" + date_base_country_code[3] + "_" + df["year_month"].unique()[0]
        load_path=settings.CBC_PATH_FILES+date_base_country_code[2]+"/"+date_base_country_code[0]+"/"+file_name
        df.drop(columns=["year_month"], errors='ignore', inplace=True)

        df = rename_dataframe_columns(df, dict_nielsen_cbc)


        if 'base' not in df.columns:
            df['base'] = date_base_country_code[1]

        if 'segment' not in df.columns:
            df['segment'] = df['base']


        print(" |-> Carga de datos a:\n",load_path)
        azConnection.upload_dataframe(df,load_path,settings.PROCESADOS_CONTAINER_NAME)
        end = time.time()
        print(" |-> Fin de carga del mes :", (end-start), "s")

        del df
        gc.collect()
    del df_joinedData
    gc.collect()

# COMMAND ----------

# Log del inicio del procesamiento de la data de Dichter
global_log.info('Fin de procesamiento de Nielsen CBC', ignore=False)
