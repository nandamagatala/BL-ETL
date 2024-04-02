# Databricks notebook source
# MAGIC %pip install sqlalchemy

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from datetime import datetime,timedelta,date
from sqlalchemy import create_engine
from urllib.parse import quote_plus
# Variables
from mapeo_querys_crudos import querys_to_lake as qtl
from generales import AzureConnection
from generales import GlobalLog
import configparser
import pandas as pd
import os


class Settings():
	config = configparser.ConfigParser()
	config.read('config.ini')
	# MYSQL CREDENTIALS
	DB_NAME		= ""
	DB_HOST		= "db-beliv.mysql.database.azure.com"
	DB_USER		= "datateam"
	DB_DRIVER	= "{ODBC Driver 17 for SQL Server}"
	DB_PASS		= "yW7R26FPN6KCm^jJ84G#a7YOf"
	DB_CA_PATH	= "../DigiCertGlobalRootCA.crt.pem"
	DB_PORT		= "3306"
	# STORAGE CLOUD
	DLBELIVDATA_CONNECTION		= "DefaultEndpointsProtocol=https;AccountName=dlbelivdataprod;AccountKey=RvATTFM6WOKosdVRYx6750rySSj/zbsCKnyPULftDECHzO+WLofKo8Dez8tN0BOXLlzqliSEUBhR+AStIW7Rwg==;EndpointSuffix=core.windows.net"
	STORAGE_CRUDOS_CONTAINER_NAME		= "zona-crudos"
	# LOG
	LOG_CONTAINER = "logs"
	LOG_FILE      = "log_"


settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='R&D')

GLOBALLOG.info(msg='Inicio de carga R&D',ignore=True,zonaDestino='zona-crudos',origen='MySQL')
try:
	azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
	azureConnection.connect()
	GLOBALLOG.info(msg='LAKE CONNECTED',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
except Exception as e:
	GLOBALLOG.error(msg=f'Error trying to connect to azure:  ' + str(e),optExcInfo=True)

try:
	ssl_args = {'ssl':{'ca': settings.DB_CA_PATH}}
	engine_str="mysql://datateam:yW7R26FPN6KCm%5EjJ84G%23a7YOf@db-beliv.mysql.database.azure.com:3306/?ssl=true"
	engine = create_engine(engine_str,connect_args=ssl_args)
	GLOBALLOG.info(msg='DATABASE MYSQL CONNECTED',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
except Exception as e:
	GLOBALLOG.error(msg=f'Error trying to connect to MySQL:  ' + str(e),optExcInfo=True)

# COMMAND ----------

#sactual_date=datetime.today().strftime('%Y/%m/%d')
yesterday = date.today() - timedelta(days=1)
yesterday='2022/01/01'
for i in qtl:
	tabla=str(i['tabla'])[:-1]
	GLOBALLOG.info(msg='starting table reading: ' +str(tabla),ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
	try:
		with engine.connect() as conn:
			result_status = conn.exec_driver_sql(i['query'].format(yesterday,yesterday))
		print(result_status)
		#result_status=engine.execute(i['query'].format(yesterday,yesterday))
		reading_result = result_status.fetchall()
		data_f = pd.DataFrame(reading_result)
		for j in range(len(data_f.columns)):
			column=data_f.columns[j]
			data_f[column]=data_f[column].astype(i['tipos'][j])
		print('-> leidos: ' + str(data_f.shape[0]) + '  filas y ' + str(data_f.shape[1]) + ' columnas ')
		GLOBALLOG.info(msg='-> leidos: ' + str(data_f.shape[0]) + '  filas y ' + str(data_f.shape[1]) + ' columnas ',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
	except Exception as e:
		GLOBALLOG.error(msg=f'Error trying reading table {tabla} from MySQL:  ' + str(e),optExcInfo=True)
	try:
		output_path=i['esquema']+tabla+'/'
		azureConnection.upload_dataframe(tabla,data_f,output_path,i['zona'])
		print('datos cargados a: ' + str(i['zona'])+str(output_path)+str(tabla)+'.parquet')
		GLOBALLOG.info(msg='datos cargados a: ' + str(i['zona'])+str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
	except Exception as e:
		GLOBALLOG.error(msg=f'Error trying upload parquet {tabla}:  ' + str(e),optExcInfo=True)

GLOBALLOG.info(msg='Fin de carga R&D',ignore=True,zonaDestino='zona-crudos',origen='MySQL')
