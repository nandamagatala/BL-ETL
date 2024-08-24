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
import io
import os
# import zlib
import zlib

# COMMAND ----------

# Módulos necesarios para el procedimiento
from azureconnection import AzureConnection
from librarytools import GlobalLog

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
    DLBELIVDATA_KEY_CONNECTION_SFTP = "DefaultEndpointsProtocol=https;AccountName=sftpcontaineraz;AccountKey=YGD8zAiYlxBejAWcoXtZMsu6Asvc7pm9s4JcunmPt4xYOec2OUDk5zGgyIPl4qNMuM+DT/uxjK54+AStB/3GMQ==;EndpointSuffix=core.windows.net"
    DLBELIVDATA_KEY_CONNECTION = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-KEY-CONNECTION')
    DLBELIVDATA_CONNECTION     = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    # CONTAINER
    SFTP_CONTAINER_NAME       = "nielsencbc"#os.environ.get('SFTP_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
    LOG_FILE      = os.environ.get('LOG_FILE')
    # SAVE FILES
    nielsencbc = "nielsencbc/"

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

# Conexión a procesados para descargar del almacenamiento SFTP
try:
	azure_connectionSftp = AzureConnection(settings.DLBELIVDATA_KEY_CONNECTION_SFTP)
	azure_connectionSftp.connect()
except Exception as e:
	global_log.error(msg=f"Error intentando conectar con Azure: {e}", optExcInfo=True)

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    global_log.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True)

# COMMAND ----------

# import zlib
import zlib

# COMMAND ----------

# Días y archivos obtenidos de la zona de crudos
files = azure_connectionSftp.blobs_from(
    dias=-1,
    container=settings.SFTP_CONTAINER_NAME,
    basePath=settings.nielsencbc,
    extension="gz",
)

# COMMAND ----------

def unzip_to_dataframe(azure_connectionSftp, CONTAINER_NAME, file):
    # Se descarga el 
    data = azure_connectionSftp.download_in_memory(
        container=CONTAINER_NAME,
        path=file,
    )
    # Se descomprime el archivo
    data = zlib.decompress(data, 16+zlib.MAX_WBITS)
    # leer archivo como dataframe
    return pd.read_csv(io.BytesIO(data), sep="|")

# COMMAND ----------

codes=[]
# Una vez obtenidos los archivos, se procede a descargarlos y descomprimirlos
for file in files:
    # obtener los codigos de archivos
    file_code = file.split("_").pop().split(".")[0]
    # obtener el pais del archivo: CBC_NIC_GASEOSAS_hierarchies_ref_325703.txt.gz
    pais = file.split("_")[1]
    code=[file_code,pais]
    codes.append(code)
# Eliminar duplicados
codes = list(set(map(tuple, codes)))

# COMMAND ----------

# Diccionarios de renombres
categorical_names={# Variantes de la columna "base"
            "BEBIDAS GASEOSAS":["base",str],
            "GASEOSAS + AGUA MINERAL":["base",str],
            "SOFT DRINKS":["base",str],
            # Variantes de la columna "brand"
            "BRAND":["brand",str],
            "BRAND I":["brand",str],
            "MARCA":["brand",str],
            "MARCAS":["brand",str],
            # Variantes de la columna "calorie_rating"
            "REGULAR/LIGHT":["calorie_rating",str],
            "REG_LIGHT":["calorie_rating",str],
            # Variantes de la columna "container"
            "MATERIAL DEL ENVASE":["container",str],
            "TOTAL EMPAQUE":["container",str],
            # Variantes de la columna "flavor"
            "FLAVOR 2580":["flavor",str],
            "LIMAS Y NARANJAS":["flavor",str],
            "SABOR":["flavor",str],
            # Variantes de la columna "hierarchy_level"
            "hierarchy_level":["hierarchy_level",str],
            # Variantes de la columna "hierarchy_level_name"
            "hierarchy_level_name":["hierarchy_level_name",str],
            # Variantes de la columna "hierarchy_number"
            "hierarchy_number":["hierarchy_number",str],
            # Variantes de la columna "mkt_description"
            "Market Description":["mkt_description",str],
            # Variantes de la columna "mkt_id"
            "market_id":["mkt_id",str],
            # Variantes de la columna "consumption_occasion"
            "OCASSIONS":["consumption_occasion",str],
            # Variantes de la columna "ocassion_dict"
            "SERVING":["ocassion_dict",str],
            "SS_MS":["ocassion_dict",str],
            "PERSONAL/FAMILIAR":["ocassion_dict",str],
            # Variantes de la columna "period_id"
            "period_id":["period_id",str],
            # Variantes de la columna "period_long_description"
            "period_long_description":["period_long_description",str],
            # Variantes de la columna "producer"
            "FABRICANTE":["producer",str],
            "MANUFACTURER":["producer",str],
            "MANUFACTURER I":["producer",str],
            # Variantes de la columna "product_id"
            "product_id":["product_id",str],
            # Variantes de la columna "returnability"
            "PACKAGE":["returnability",str],
            "RET/NO RET":["returnability",str],
            "RETORNABLE":["returnability",str],
            # Variantes de la columna "package"
            "PACKAGE 2594":["returnability",str],
            # Variantes de la columna "holding"
            "HOLDING CO":["holding",str],
            # Variantes de la columna "segment"
            "SEGMENTO":["segment",str],
            "SEGMENTO-37":["segment",str],
            # Variantes de la columna "size"
            "PESO":["size",str],
            "SIZE":["size",str],
            "SIZE 993":["size",str],
            "TOTAL TAMANOS":["size",str],
            # Variantes de la columna "sub_brand"
            "SUB BRAND 2750":["sub_brand",str],
            "SUBMARCA":["sub_brand",str],
}

# Listado de columnas que se eliminarán
list_to_delete = ["OCCASIONS COLAS/SABORES","INDUSTRY GASEOSAS + BLUR","TYPE 2749"]

# Listado de columnas que se mantendrán
def rename_and_convert(df, diccionario):
    # Renombrar las columnas del df con el diccionario
    for col in df.columns:
        if col in diccionario.keys():
            df.rename(columns={col:diccionario[col][0]}, inplace=True)
        # Hacer un print de las columnas que no se encuentran en el diccionario
        #else:
        #    print(f"Columna no encontrada en el diccionario: {col}")
    return df

def delete_columns(df, list_to_delete):
    # Eliminar las columnas del df con la lista
    for col in list_to_delete:
        if col in df.columns:
            df.drop(columns=col, inplace=True)
    return df

# COMMAND ----------

# Los archivos vienen agrupados por codigos y son 8 archivos por cada código, descomprimir y unir los archivos
for code in codes:
    print("**"*50)
    print("Codigo:",code[0])
    print("Pais:  ",code[1])
    for file in files:
        if code[0] in file:
            if "aggregated_data" in file:
                df_agg = unzip_to_dataframe(azure_connectionSftp, settings.SFTP_CONTAINER_NAME, file)
            elif "characteristics_ref" in file:
                df_char = unzip_to_dataframe(azure_connectionSftp, settings.SFTP_CONTAINER_NAME, file)
            elif "facts_ref" in file:
                df_fact = unzip_to_dataframe(azure_connectionSftp, settings.SFTP_CONTAINER_NAME, file)
            elif "hierarchies_ref" in file:
                df_hier = unzip_to_dataframe(azure_connectionSftp, settings.SFTP_CONTAINER_NAME, file)
            elif "market_dim" in file:
                df_mark = unzip_to_dataframe(azure_connectionSftp, settings.SFTP_CONTAINER_NAME, file)
            elif "period_dim" in file:
                df_period = unzip_to_dataframe(azure_connectionSftp, settings.SFTP_CONTAINER_NAME, file)
            elif "product_dim" in file:
                df_prod = unzip_to_dataframe(azure_connectionSftp, settings.SFTP_CONTAINER_NAME, file)
        else:
            continue
    df_agg_prod = pd.merge(df_agg,df_prod,how="inner",on="product_id")
    # aggregate + prod + market with inner join
    df_agg_prod_mark=pd.merge(df_agg_prod,df_mark[["market_id","MRKT_DSC_SHRT"]],how="inner",on="market_id")
    # Left join to period table
    df_agg_prod_mark_period=pd.merge(df_agg_prod_mark,df_period[["period_id","period_long_description"]],how="left",on="period_id")
    # Melt df_char to get the columns names
    #[column_name,dimension,char_description]
    for index, row in df_char.iterrows():
        # if dimension is "PRD"
        if row["dimension"]=="PRD":
            continue
        # rename the column
        df_agg_prod_mark_period.rename(columns={row["column_name"]:row["char_description"]},inplace=True)
    # Rename facts columns with facts description
    facts_columns = []
    for index, row in df_fact.iterrows():
        # si el nombre existe, renombrar y añadirlo a una lista de factores
        if row["fact_column"] in df_agg_prod_mark_period.columns:
            df_agg_prod_mark_period.rename(columns={row["fact_column"]:row["fact_description"]},inplace=True)
            facts_columns.append(row["fact_description"])

    # Delete columns
    df_agg_prod_mark_period = delete_columns(df_agg_prod_mark_period, list_to_delete)
    # Select and convert columns
    df_agg_prod_mark_period = rename_and_convert(df_agg_prod_mark_period, categorical_names)
    # Agregar el país y el código
    df_agg_prod_mark_period["pais"] = code[1]
    df_agg_prod_mark_period["codigo"] = code[0]
    # Listado de columnas que se mantendrán hay que tomar todas las columnas que no sean facts
    all_columns = df_agg_prod_mark_period.columns
    all_columns_no_facts = [col for col in all_columns if col not in facts_columns]
    # Realizar un melt de las columnas que no son facts
    df_agg_prod_mark_period_melt = pd.melt(df_agg_prod_mark_period, id_vars=all_columns_no_facts, value_vars=facts_columns, var_name="fact", value_name="value")
    path = "nielsen/nielsen_cbc/"+code[1]+"/"+code[1]+"_"+code[0]
    print(path)
    # Carga de los datos en la zona de procesados
    azureConnection.upload_dataframe(df_agg_prod_mark_period_melt,path,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# Log del inicio del procesamiento de la data de Dichter
global_log.info("Inicio del procesamiento de Nielsen CBC", ignore=True)
