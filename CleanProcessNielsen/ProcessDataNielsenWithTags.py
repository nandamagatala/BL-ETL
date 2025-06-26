# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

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
    CRUDOS_CONTAINER_NAME     = dbutils.secrets.get(scope=env_mode, key='CRUDOS-CONTAINER-NAME')
    PROCESADOS_CONTAINER_NAME = dbutils.secrets.get(scope=env_mode, key='PROCESADOS-CONTAINER-NAME')
    # LOG
    LOG_CONTAINER = dbutils.secrets.get(scope=env_mode, key='LOG-CONTAINER')
    LOG_FILE      = dbutils.secrets.get(scope=env_mode, key='LOG-FILE')
    # RUTAS DISTRIBUIDORES
    PATH_NIELSEN= "nielsen/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG = GlobalLog(filename="Carga de Nielsen RPA",
                      fuente='Carga de Nielsen RPA',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento de Nielsen RPA', ignore=False)

# COMMAND ----------

try:
    azConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

dict_nielsen_beliv = {
    # |-> hier_num
    'hier_num':['hier_num',int],
    # |-> hier_level_num
    'hier_level_num':['hier_level_num',int],
    # |-> hier_level_tag
    'hier_level_name':['hier_level_tag',str],
    # |-> segment
    "segmento-6":['segment',str], # versión para, beliv_centro_america/jugos_nectares
    "segmento-4":['segment',str], # versión para, beliv_centro_america/aguas
    #       segment no existe para beliv_ecuador/aguas
    #       segment no existe para beliv_ecuador/energizantes
    "segmento sabores":['segment',str], # versión para, beliv_ecuador/gaseosas
    # |-> producer
    "fabricante":['producer',str],
    # |-> brand
    "marca":['brand',str],
    # |-> sub_brand
    #         sub_brand no existe para beliv_centro_america/aguas
    "submarca":['sub_brand',str], # versión para, beliv_centro_america/jugos_nectares y beliv_ecuador/gaseosas
    #         sub_brand no existe para beliv_ecuador/aguas
    #         sub_brand no existe para beliv_ecuador/energizantes
    # |-> container
    "envase":['container',str],   # versión para, beliv_centro_america/aguas
    "envase-1":['container',str], # versión para, beliv_centro_america/jugos_nectares
    "empaque/envase":['container',str], # versión para, beliv_ecuador/energizantes
    # |-> envases 2
    "envases 2":['container_2',str],
    #          container no existe para beliv_ecuador/gaseosas
    # |-> size
    "tamanos-1":['size',str], # versión para centro america para aguas
    "tamanos":['size',str], # versión para, beliv_centro_america/aguas y
    "tamano-29":['size',str], # versión para, beliv_centro_america/jugos_nectares
    "peso":['size',str], # versión para, beliv_ecuador/aguas, beliv_ecuador/energizantes y beliv_ecuador/gaseosas
    # |-> flavor
    "sabor":['flavor',str], # versión para, beliv_ecuador/aguas y beliv_ecuador/gaseosas
    #     flavor no existe para beliv_centro_america/aguas
    #     flavor no existe para beliv_centro_america/jugos_nectares
    #     flavor no existe para beliv_ecuador/energizantes
    # |-> light/regular
    "light/regular":['calorie_rating',str],
    "regular/light":['calorie_rating',str],
    # Returnability
    "ret/no ret":["returnability",str],
    # occasion
    "empaque/envase.":['occasion',str], # versión para, beliv_ecuador/aguas
    "serves":['occasion',str], #
    #################################################################################################################
    # DATOS CONCISTENTES

    "prod_code":['prod_code',str],
    "per_code":['per_code',str],
    "mkt_code":['mkt_code',str],
    "mkt_tag":['mkt_tag',str],

    "period":['period',"datetime64"],
    "kpi":['kpi',str],
    "value":['value',float],

    "to_absolute":["to_absolute",float],
    "report_date":['report_date',"datetime64"],
    "geographical_base":['geographical_base',str],
    "base":['base',str],
}

list_to_delete = ["ALOE","SEGMENTO - DICC","MARCAS","SEGMENTO"]

# COMMAND ----------

def getDate(per_tag):
	date = per_tag.split(" ")
	months = {
		"ENERO": "1",
		"FEBRERO": "2",
		"MARZO": "3",
		"ABRIL": "4",
		"MAYO": "5",
		"JUNIO": "6",
		"JULIO": "7",
		"AGOSTO": "8",
		"SEPTIEMBRE": "9",
		"OCTUBRE": "10",
		"NOVIEMBRE": "11",
		"DICIEMBRE": "12",
	}
	return date[1] + '/' + months[date[0]] + '/1'

def downloadData(base_path, fileDim,date_file):
    # Crear Path para de descarga de archivos
    filePath = settings.PATH_NIELSEN+base_path+fileDim+date_file
    fl_path=azConnection.blobs_from(container=settings.CRUDOS_CONTAINER_NAME,basePath=filePath,extension='csv')[0]
    # Download file
    return azConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=fl_path,sep='|',encoding='ISO-8859-1')

# COMMAND ----------

def getJoinedData(base,date):
    # 
    df_fact = downloadData(base,"/fact_data/",date)
    df_fact.rename(columns={"MKT_TAG":"mkt_code","PROD_TAG":"prod_code","PER_TAG":"per_code"},inplace=True)
    # 
    df_prod = downloadData(base,"/prod/",date)
    df_prod = df_prod.loc[:,~df_prod.columns.str.contains("level")]
    df_prod = df_prod.drop(["PARENT_TAG","HIER_NAME","SHORT","LONG","DISPLAY_ORDER"], axis=1)
    #
    df_joinedData = pd.merge(df_fact,df_prod,how="left",left_on="prod_code",right_on="TAG").drop(["TAG"],axis=1)
    del df_fact
    del df_prod
    gc.collect()
    # 
    df_per = downloadData(base,"/per/",date)
    if "report_date" not in df_per.columns:
        df_per["report_date"] = pd.to_datetime(date)
    df_per = df_per[["TAG","SHORT","report_date"]]
    # 
    df_joinedData = pd.merge(df_joinedData,df_per,how="left",left_on="per_code",right_on="TAG").drop(["TAG"],axis=1)
    del df_per
    gc.collect()
    # 
    df_mkt = downloadData(base,"/mkt/",date)
    df_mkt = df_mkt[["TAG","SHORT"]]
    df_mkt.rename(columns={"SHORT":"mkt_tag"},inplace=True)
    # 
    df_joinedData = pd.merge(df_joinedData,df_mkt,how="left",left_on="mkt_code",right_on="TAG").drop(["TAG"],axis=1)
    del df_mkt
    gc.collect()
    # 
    dict_replace = {"ÿ":" ","Ÿ":" ","˙":" ","´":" ","'":" "}
    df_fct = downloadData(base,"/fct/",date)
    df_fct.reset_index(drop=True, inplace=True)
    df_fct = df_fct.replace(dict_replace, regex=True)
    # Crear una columna to_abosolute, que pasa una metrica a un valor real con la siguiente formula: ( DENOMINATOR / (10 ^ PRECISION) )
    df_fct["to_absolute"] = df_fct["DENOMINATOR"] / (10 ** df_fct["PRECISION"])

    # Este metodo sirve para renombrar las columnas de metricas a su descripción corta
    df_joinedData.columns = df_joinedData.columns.to_series().map(lambda key:df_fct.set_index("TAG")["SHORT"].to_dict().get(key, key))

    # Seleccionar las columnas de descripciones para utilizar en el melt, y la unidad de medida
    facts_measure = df_fct[["SHORT","to_absolute"]]

    del df_fct
    gc.collect()
    return df_joinedData,facts_measure

def cleaData(df_joinedData_period,base_path):
    df_joinedData_period["period"] = df_joinedData_period["SHORT"].apply(getDate)
    df_joinedData_period.drop(columns=["SHORT"], errors='ignore', inplace=True)
    df_joinedData_period["period"] = pd.to_datetime(df_joinedData_period["period"])
    df_joinedData_period["year_month"] = df_joinedData_period["period"].dt.strftime("%Y_%m")

    # Crear columnas que no vengan, dependiendo de las bases

    if base_path == "beliv_centro_america/aguas":
        df_joinedData_period['sub_brand'] = "MARCA"
    if base_path == "beliv_ecuador/aguas":
        df_joinedData_period['sub_brand'] = "MARCA"
        df_joinedData_period['segment'] = df_joinedData_period['GAS'] + " " + df_joinedData_period['TIPO']
        df_joinedData_period.drop(columns=["GAS","TIPO"], errors='ignore', inplace=True)
        if "PERSONAL/FAMILIAR" in df_joinedData_period.columns:
            df_joinedData_period.drop(columns=["EMPAQUE/ENVASE."], errors='ignore', inplace=True)
            df_joinedData_period.rename(columns={"PERSONAL/FAMILIAR":"occasion"},inplace=True)
    if base_path == "beliv_ecuador/energizantes":
        df_joinedData_period["segment"] = "ENERGÍA"

    # Crear las columnas estaticas
    df_joinedData_period['geographical_base'] = base_path.split("/")[0]
    df_joinedData_period['base'] = "csd" if base_path.split("/")[1] == "gaseosas" else base_path.split("/")[1]

    # Borrar columnas que no sean necesarias
    df_joinedData_period = df_joinedData_period.drop(columns=list_to_delete, errors='ignore')
    return df_joinedData_period

# COMMAND ----------

bases=["beliv_centro_america/aguas",
       "beliv_centro_america/jugos_nectares",
       "beliv_ecuador/aguas",
       "beliv_ecuador/energizantes",
       "beliv_ecuador/gaseosas"
       ]

base_name_file = {
    "beliv_centro_america/aguas": "cam_aguas",
    "beliv_centro_america/jugos_nectares": "cam_jnsd",
    "beliv_ecuador/aguas": "ec_aguas",
    "beliv_ecuador/energizantes": "ec_energizantes",
    "beliv_ecuador/gaseosas": "ec_gaseosas"
}

Dias = 2

# COMMAND ----------

dates_files = []
for base in bases:
	base_path = settings.PATH_NIELSEN+base
	# Buscar si existe un archivo entrante en la fecha buscando en los datos del periodo
	complete_path = base_path + "/per/"
	lista=azConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=complete_path,extension='csv')
	if len(lista)==0:
		print(f"No se encontraron archivos en {complete_path}")
		continue
	for i in range(len(lista)):
		dates_files.append([base_path,lista[i].replace(base_path+"/per/","")[:10]])
dates_files

# COMMAND ----------

columnas_eliminar=[
# ["beliv_centro_america/jugos_nectares","2023/07/10","MARCAS"],
]

def deleteSpecificColumns(df,columnas_eliminar,base,date):
    # si la base y la columna se encuentran en la lista de columnas a eliminar
    if base in base_path and date in base_date[1]:
        for column in columnas_eliminar:
            if column[0] in base and column[1] in date:
                df.drop(column[2], axis=1, inplace=True)
    return df

# COMMAND ----------

dbutils.jobs.taskValues.set(key = 'status', value = 'stop')
for base_date in dates_files:
    dbutils.jobs.taskValues.set(key = 'status', value = 'continue')
    print("="*100)
    print("="*100)
    print("Procesando base: ",base_date[0])
    print("Procesando fecha: ",base_date[1])
    start = time.time()
    # Extract metadata
    base_path = base_date[0].replace(settings.PATH_NIELSEN,"")
    date = base_date[1]

    df_joinedData,facts_measure = getJoinedData(base_path,date)
    facts_columns = facts_measure["SHORT"].to_list()
    facts_measure_units = dict(zip(facts_measure['SHORT'], facts_measure['to_absolute']))

    deleteSpecificColumns(df_joinedData,columnas_eliminar,base_path,base_date[1])

    print("|-> Antes del melt toma ",time.time()-start)

    # Recorrer las filas del dataframe conjunto
    for row_per in df_joinedData["per_code"].unique():
        start = time.time()
        print(" |   ........................................................................................   |")
        print(" |-> Inicio de lectura de Mes",row_per)
        df_joinedData_period = df_joinedData[df_joinedData['per_code'] == row_per].copy()
        df_joinedData = df_joinedData[df_joinedData['per_code'] != row_per].copy()

        df_joinedData_period = cleaData(df_joinedData_period,base_path)

        all_columns_nofacts = [col for col in df_joinedData_period.columns if col not in facts_columns]

        melt_time = time.time()
        df = pd.melt(df_joinedData_period, id_vars=all_columns_nofacts,value_vars=facts_columns,var_name='kpi',value_name='value')
        df['to_absolute'] = df['kpi'].map(facts_measure_units)
        print(" |-> Hasta el melt toma ",time.time()-start," El tiempo de melt fue de ",time.time()-melt_time)

        del df_joinedData_period
        gc.collect()

        # Select and convert columns
        df = rename_dataframe_columns(df, dict_nielsen_beliv)

        load_path="nielsen/"+base_path+"/"+date+"/"+base_name_file[base_path]+"_"+df["year_month"].unique()[0]
        df.drop(columns=["year_month"], errors='ignore', inplace=True)

        end = time.time()
        print(" |-> Fin de carga del mes :", (end-start), "s")
        print(" |-> Carga de datos a:\n",load_path)
        azConnection.upload_dataframe(df,load_path,settings.PROCESADOS_CONTAINER_NAME)
        del df
        gc.collect()
    del df_joinedData
    gc.collect()

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento de Nielsen RPA', ignore=False)
