# Databricks notebook source
# Instalación de sqlalchemy y pymysql para conectar al MySQL de R&D
%pip install sqlalchemy
%pip install pymysql

# COMMAND ----------

# Reinicio de Python para solucionar posibles errores
dbutils.library.restartPython()

# COMMAND ----------

# Librerías necesarias
import os
import configparser
import pandas as pd
from datetime import datetime,timedelta,date
from sqlalchemy import create_engine
from urllib.parse import quote_plus

# Variables necesarias
from mapeo_querys_crudos import querys_to_lake as qtl
from generales import AzureConnection
from generales import GlobalLog

# Clase Settings para el proceso de lectura
class Settings():
	config = configparser.ConfigParser()
	config.read("config.ini")
    # ENVIRONMENT
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
	# MYSQL CREDENTIALS
	DB_NAME		= ""
	DB_HOST		= "db-beliv.mysql.database.azure.com"
	DB_USER		= "datateam"
	DB_DRIVER	= "{ODBC Driver 17 for SQL Server}"
	DB_PASS		= "yW7R26FPN6KCm^jJ84G#a7YOf" # Azure keys
	DB_CA_PATH	= "DigiCertGlobalRootCA.crt.pem" # Azure keys RYD-DB-CERTIFCATE
	DB_PORT		= "3306"
	# STORAGE CLOUD
    DLBELIVDATA_CONNECTION = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME  = os.environ.get('CRUDOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
    LOG_FILE      = os.environ.get('LOG_FILE')

# Instancia de las configuraciones y fecha de hoy
settings = Settings()
actual_date = datetime.today().strftime("%Y/%m/%d").replace("/0","/")

# Instancia de GlobalLog para hacer los logs del proceso
GLOBALLOG = GlobalLog(
    STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
    LOG_CONTAINER=settings.LOG_CONTAINER,
    LOG_FILE=settings.LOG_FILE,
    actual_date=actual_date,
    fuente="R&D",
)

# Log del inicio de la carga de R&D
GLOBALLOG.info(msg="Inicio de carga R&D", ignore=True, zonaDestino="zona-crudos", origen="MySQL")

# Conexión a Azure y manejo de errores
try:
	azureConnection = AzureConnection(settings.DLBELIVDATA_CONNECTION)
	azureConnection.connect()
	GLOBALLOG.info(msg="LAKE CONNECTED", ignore=True, zonaDestino=settings.CRUDOS_CONTAINER_NAME, origen="MySQL")
except Exception as e:
	GLOBALLOG.error(msg=f"Error trying to connect to azure: {e}", optExcInfo=True)

# Conexión a la base de datos de MySQL
try:
	ssl_args = { "ssl": { "ca": settings.DB_CA_PATH } }
	engine_str = "mysql+pymysql://datateam:yW7R26FPN6KCm%5EjJ84G%23a7YOf@db-beliv.mysql.database.azure.com:3306/?ssl=true"
	engine = create_engine(engine_str, connect_args=ssl_args)
	GLOBALLOG.info(msg="DATABASE MYSQL CONNECTED", ignore=True, zonaDestino=settings.CRUDOS_CONTAINER_NAME, origen="MySQL")
except Exception as e:
	GLOBALLOG.error(msg=f"Error trying to connect to MySQL: {e}", optExcInfo=True)

# COMMAND ----------

# Fecha de ayer para buscar datos
yesterday = date.today() - timedelta(days=1)
yesterday = "2022/01/01"

# Iteración sobre los queries a realizar
for i in qtl:

	# Tabla a la que pertenece el query
	tabla = str(i["tabla"])[:-1]
	GLOBALLOG.info(msg="starting table reading: " + str(tabla), ignore=True, zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME, origen="MySQL")

	# Código para la extracción de datos de las tablas de MySQL
	try:

		# Conexión y ejecución del query
		with engine.connect() as conn:
			result_status = conn.exec_driver_sql(i['query'].format(yesterday, yesterday))

		# Conversión del resultado a dataframe de pandas
		reading_result = result_status.fetchall()
		data_f = pd.DataFrame(reading_result)

		# Casteo de las columnas a los tipos especificados
		for j in range(len(data_f.columns)):
			column = data_f.columns[j]
			data_f[column] = data_f[column].astype(i["tipos"][j])

		# Log del archivo leído
		print(f"-> Leídos: {data_f.shape[0]} filas y {data_f.shape[1]} columnas")
		GLOBALLOG.info(msg=f"-> Leídos: {data_f.shape[0]} filas y {data_f.shape[1]} columnas", ignore=True, zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME, origen="MySQL")

	# Log de errores en la lectura del archivo
	except Exception as e:
		GLOBALLOG.error(msg=f"Error trying reading table {tabla} from MySQL: {e}", optExcInfo=True)

	# Código para la carga del dataframe como parquet a zona de crudos
	try:
		output_path = i["esquema"] + tabla + "/" + tabla
		azureConnection.upload_dataframe(data_f, output_path, i["zona"])
		print(f"Datos cargados a: {i['zona']}{output_path}.parquet")
		GLOBALLOG.info(msg=f"Datos cargados a: {i['zona']}{output_path}{tabla}.parquet", ignore=True, zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME, origen="MySQL")
	except Exception as e:
		GLOBALLOG.error(msg=f'Error trying upload parquet {tabla}: {e}', optExcInfo=True)

# Log de la finalización de la carga de R&D
GLOBALLOG.info(msg="Fin de carga R&D", ignore=True, zonaDestino="zona-crudos", origen="MySQL")
