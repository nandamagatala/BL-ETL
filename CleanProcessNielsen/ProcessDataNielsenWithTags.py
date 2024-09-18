# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas==2.1.0
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet

%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from sys import getsizeof
import pandas as pd
import time
import sys
import warnings
from datetime import datetime
warnings.filterwarnings("ignore")
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
# not limits of columns
pd.set_option('display.max_columns', None)

# COMMAND ----------

class Settings():
    # ENVIRONMENT
    #try:
    #    env_mode = dbutils.widgets.get('ENV_MODE')
    #except:
    #    env_mode = "kvBelivDataProd"
    # STORAGE CLOUD
    DLBELIVDATA_NAME ="dlbelivdataprod"
    DLBELIVDATA_KEY_CONNECTION ="RvATTFM6WOKosdVRYx6750rySSj/zbsCKnyPULftDECHzO+WLofKo8Dez8tN0BOXLlzqliSEUBhR+AStIW7Rwg=="
    DLBELIVDATA_CONNECTION ="DefaultEndpointsProtocol=https;AccountName=dlbelivdataprod;AccountKey=RvATTFM6WOKosdVRYx6750rySSj/zbsCKnyPULftDECHzO+WLofKo8Dez8tN0BOXLlzqliSEUBhR+AStIW7Rwg==;EndpointSuffix=core.windows.net"
    # CONTAINER
    PROCESADOS_CONTAINER_NAME ="zona-procesados"
    CRUDOS_CONTAINER_NAME ="zona-crudos"
    # LOG
    LOG_CONTAINER ="logs"
    LOG_FILE ="log_"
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

# COMMAND ----------

dict_nielsen_rpa = {
    # |-> hier_num
    'HIER_NUM':['hier_num',str],
    # |-> hier_level_num
    'HIER_LEVEL_NUM':['hier_level_num',str],
    # |-> segment
    "SEGMENTO-6":['segment',str], # VERSIÓN PARA, beliv_centro_america/jugos_nectares
    "SEGMENTO-4":['segment',str], # VERSIÓN PARA, beliv_centro_america/aguas
    #       segment no existe para beliv_ecuador/aguas
    #       segment no existe para beliv_ecuador/energizantes
    "SEGMENTO SABORES":['segment',str], # VERSIÓN PARA, beliv_ecuador/gaseosas
    # |-> producer
    "FABRICANTE":['producer',str],
    # |-> brand
    "MARCA":['brand',str],
    # |-> sub_brand
    #         sub_brand no existe para beliv_centro_america/aguas
    "SUBMARCA":['sub_brand',str], # VERSIÓN PARA, beliv_centro_america/jugos_nectares y beliv_ecuador/gaseosas
    #         sub_brand no existe para beliv_ecuador/aguas
    #         sub_brand no existe para beliv_ecuador/energizantes
    # |-> container
    "ENVASE":['container',str],   # VERSIÓN PARA, beliv_centro_america/aguas
    "ENVASE-1":['container',str], # VERSIÓN PARA, beliv_centro_america/jugos_nectares
    "EMPAQUE/ENVASE.":['container',str], # VERSIÓN PARA, beliv_ecuador/aguas
    "EMPAQUE/ENVASE":['container',str], # VERSIÓN PARA, beliv_ecuador/energizantes
    #          container no existe para beliv_ecuador/gaseosas
    # |-> size
    "TAMANOS":['size',str], # VERSIÓN PARA, beliv_centro_america/aguas y
    "TAMANO-29":['size',str], # VERSIÓN PARA, beliv_centro_america/jugos_nectares
    "PESO":['size',str], # VERSIÓN PARA, beliv_ecuador/aguas, beliv_ecuador/energizantes y beliv_ecuador/gaseosas
    # |-> flavor
    "SABOR":['flavor',str], # VERSIÓN PARA, beliv_ecuador/aguas y beliv_ecuador/gaseosas
    #     flavor no existe para beliv_centro_america/aguas
    #     flavor no existe para beliv_centro_america/jugos_nectares
    #     flavor no existe para beliv_ecuador/energizantes
    # DATOS CONCISTENTES
    "geographical_base":['geographical_base',str],
    "base":['base',str],
    "source_name":['source_name',str],
    "period":['period',"date"],
    "mkt_tag":['mkt_tag',str],
    "prod_tag":['prod_tag',str],
    "per_tag":['per_tag',"date"],
    "kpi":['kpi',str],
    "value":['value',float],
    "mkt_code":['mkt_code',str],
    "per_code":['per_code',str],
    "prod_code":['prod_code',str],
    "ingest_date":['ingest_date',"date"],
    "year":['year',int],
    "report_date":['report_date',"date"]
}

# COMMAND ----------

Dias = 10

# COMMAND ----------

COLUMNAS = {
    "beliv_centro_america/aguas": {
    },
    "beliv_centro_america/jugos_nectares": {
    },
    "beliv_ecuador/aguas": {
    },
    "beliv_ecuador/energizantes": {
    },
    "beliv_ecuador/gaseosas":{
    },
}

# COMMAND ----------

dates_files = []
for base in COLUMNAS.keys():
	base_path = settings.PATH_NIELSEN+base
	# Buscar si existe un archivo entrante en la fecha buscando en los datos del periodo
	complete_path = base_path + "/per/"
	lista=azConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=complete_path,extension='csv')
	if len(lista)==0:
		print(f"No se encontraron archivos en {complete_path}")
		continue
	# append [base_path,lista[0].replace(base_path+"/per/","")[:10]]
	dates_files.append([base_path,lista[0].replace(base_path+"/per/","")[:10]])
dates_files

# COMMAND ----------

for base_date in dates_files:
	# Extract metadata
	base_path = base_date[0].replace(settings.PATH_NIELSEN,"")
	date = base_date[1]
	# DESCARGAS
	#############################################################################################################
	# Find filename DIM
	file_path_dim = "nielsen/"+base_path + "/dim/" + date
	fl_path=azConnection.blobs_from(container=settings.CRUDOS_CONTAINER_NAME,basePath=file_path_dim,extension='csv')[0]
	# Download file
	df_dim = azConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=fl_path,sep='|',encoding='ISO-8859-1')
	print("Lectura de Dim")
	#############################################################################################################
	# Find filename DIM
	file_path_fact = "nielsen/"+base_path + "/fact_data/" + date
	fl_path=azConnection.blobs_from(container=settings.CRUDOS_CONTAINER_NAME,basePath=file_path_fact,extension='csv')[0]
	# Download file
	df_fact = azConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=fl_path,sep='|',encoding='ISO-8859-1')
	print("Lectura de Fact Data")
	#############################################################################################################
	# Find filename DIM
	file_path_fct = "nielsen/"+base_path + "/fct/" + date
	fl_path=azConnection.blobs_from(container=settings.CRUDOS_CONTAINER_NAME,basePath=file_path_fct,extension='csv')[0]
	# Download file
	df_fct = azConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=fl_path,sep='|',encoding='ISO-8859-1')
	print("Lectura de Fct")
	#############################################################################################################
	# Find filename DIM
	file_path_mkt = "nielsen/"+base_path + "/mkt/" + date
	fl_path=azConnection.blobs_from(container=settings.CRUDOS_CONTAINER_NAME,basePath=file_path_mkt,extension='csv')[0]
	# Download file
	df_mkt = azConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=fl_path,sep='|',encoding='ISO-8859-1')
	print("Lectura de MKT")
	#############################################################################################################
	# Find filename DIM
	file_path_per = "nielsen/"+base_path + "/per/" + date
	fl_path=azConnection.blobs_from(container=settings.CRUDOS_CONTAINER_NAME,basePath=file_path_per,extension='csv')[0]
	# Download file
	df_per = azConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=fl_path,sep='|',encoding='ISO-8859-1')
	print("Lectura de PER")
	#############################################################################################################
	# Find filename DIM
	file_path_prod = "nielsen/"+base_path + "/prod/" + date
	fl_path=azConnection.blobs_from(container=settings.CRUDOS_CONTAINER_NAME,basePath=file_path_prod,extension='csv')[0]
	# Download file
	df_prod = azConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=fl_path,sep='|',encoding='ISO-8859-1')
	#############################################################################################################

	print(f'size before none of file_dim {getsizeof(df_dim)} file_fact_data {getsizeof(df_fact)} file_fct {getsizeof(df_fct)} file_mkt {getsizeof(df_mkt)} file_per {getsizeof(df_per)} file_prod {getsizeof(df_prod)}')

	# Transformaciones
	df_fact.rename(columns={'MKT_TAG':'mkt_code','PROD_TAG':'prod_code','PER_TAG':'per_code'}, inplace=True)

	columns = df_fct[['TAG', 'SHORT']].copy().set_index('TAG').to_dict()
	columnas_prod = COLUMNAS[base_path]

	print("prod columns name1:",df_prod.columns)
	df_prod.rename(columns=columnas_prod, inplace=True)
	print("df_prod columns name2:",df_prod.columns)

	if base_path == "nielsen/beliv_ecuador/aguas":
		df_prod['GAS_TIPO'] = df_prod['GAS'] + " " + df_prod['TIPO']

	for raw_per_tag in df_per['TAG'].unique():
		df_temporal = df_fact[df_fact['per_code'] == raw_per_tag].copy()
		df_fact = df_fact[df_fact['per_code'] != raw_per_tag].copy()

		per_tag = df_per[df_per['TAG'] == raw_per_tag]['SHORT'].values[0]
		report_date = df_per[df_per['TAG'] == raw_per_tag]['report_date'].values[0]

		## COLOCANDO PERIODO EN LA VARIABLE GLOBAL
		str_period_temporal = getDate(per_tag)
		period_temporal = pd.to_datetime(str_period_temporal)
		print(str_period_temporal)

		print('obtener columnas por tag y short')
		df_temporal.columns = df_temporal.columns.to_series().map(lambda key: columns.get("SHORT").get(key) if key in columns.get("SHORT") else key)
		print('aplicar actualización de nombre de columnas')
		df_temporal["mkt_tag"] = df_temporal["mkt_code"].map(df_mkt.set_index("TAG")["SHORT"])
		print('mkt_tag actualizar los valores de tag a short')
		df_temporal["per_tag"] = df_temporal["per_code"].map(df_per.set_index("TAG")["SHORT"])
		print('per_tag actualizar los valores de tag a short')

		columns_temp = list(df_temporal.columns)


		start = time.time()
		df = pd.melt(df_temporal, id_vars=columns_temp[0:3]+columns_temp[-2:],value_vars=columns_temp[3:-2],var_name='kpi',value_name='value')
		end = time.time()
		print("melt :", (end-start), "s")
		df['geographical_base'] = base_path.split("/")[0]
		df['base'] = "csd" if base_path.split("/")[1] == "gaseosas" else base_path.split("/")[1]
		df['period'] = period_temporal
		#df['period'] = df['period'].dt.date
		#df['ingest_date'] = pd.to_datetime(actual_date)
		#df['ingest_date'] = df['ingest_date'].dt.date
		df['year'] = period_temporal.year
		df['report_date'] = pd.to_datetime(report_date)
		#df['report_date'] = df['report_date'].dt.date
		df['source_name'] = 'beliv'

		# Este for es para agregar las columnas de la tabla de productos

		for v in columnas_prod.values():
			df[v] = df['prod_code'].map(df_prod.set_index('TAG')[v])

		if base_path == "beliv_centro_america/aguas":
			df['sub_brand'] = "MARCA"
		if base_path == "beliv_ecuador/aguas":
			df["segment"] = df["prod_code"].map(df_prod.set_index("TAG")["GAS_TIPO"])
		if base_path == "beliv_ecuador/energizantes":
			df["segment"] = "ENERGÍA"

		df["prod_tag"] = df["prod_code"].map(df_prod.set_index("TAG")["SHORT"])
  
		load_path="nielsen/"+base_path+"/"+date+"/nielsen_"+str(per_tag.replace(" ","_")).lower()
		azConnection.upload_dataframe(df,load_path,settings.PROCESADOS_CONTAINER_NAME)
	break
