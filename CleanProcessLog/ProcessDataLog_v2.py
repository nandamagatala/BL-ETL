# Databricks notebook source
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pandas
# MAGIC %pip install xlrd

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime, timedelta
import pandas as pd
import warnings
import logging
import time
import os
##
from pyspark.sql.types import StructType,StructField,StringType,IntegerType,FloatType,DateType,LongType,BooleanType,TimestampType
from pyspark.sql.functions import lower,trim,col,lit,split,upper,when
from delta.tables import DeltaTable
from pyspark.sql.window import Window
import pyspark.sql.functions as F
# Variables
from generales import AzureConnection
from generales import GlobalLog
import configparser
import pytz

warnings.simplefilter("ignore")

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuraciones

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_NAME            =os.environ.get('DLBELIVDATA_NAME')
    DLBELIVDATA_KEY_CONNECTION  =os.environ.get('DLBELIVDATA_KEY_CONNECTION')
    DLBELIVDATA_CONNECTION      =os.environ.get('DLBELIVDATA_CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME =os.environ.get('CRUDOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER    = os.environ.get('LOG_CONTAINER')
    LOG_FILE	     = os.environ.get('LOG_FILE')
    LOG_TABLE        = "beliv_dev.utilities.execution_logs"
    LOG_TABLE_RESUME = "beliv_dev.utilities.execution_logs_resume"
    LOG_TABLE_STATUS = "beliv_dev.utilities.execution_logs_status"
    LOG_TABLE_PROD        = "beliv_prd.utilities.execution_logs"
    LOG_TABLE_RESUME_PROD = "beliv_prd.utilities.execution_logs_resume"
    LOG_TABLE_STATUS_PROD = "beliv_prd.utilities.execution_logs_status"

    
settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')
print(datetime.today())

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='Logs')

#GLOBALLOG.info(msg='Inicio de lectura de Logs',ignore=False,zonaDestino='zona-procesados',origen='Logs')

pz = pytz.timezone('America/Guatemala')
horas_diff = int(pz.utcoffset(datetime.now()).total_seconds() / 3600) * -1

# COMMAND ----------

try:
	azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
	azureConnection.connect()
except Exception as e:
	GLOBALLOG.error(msg=f'Error trying to connect to azure: ' + str(e),optExcInfo=True)

spark.conf.set(f"fs.azure.account.key.{settings.DLBELIVDATA_NAME}.dfs.core.windows.net",settings.DLBELIVDATA_KEY_CONNECTION)
connection_process_url = f"abfss://{settings.CRUDOS_CONTAINER_NAME}@{settings.DLBELIVDATA_NAME}.dfs.core.windows.net/"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Esquemas

# COMMAND ----------

schema = StructType([StructField('log_timestamp', StringType(), True),
					 StructField('zone',          StringType(), True),
					 StructField('origin',        StringType(), True),
					 StructField('source',        StringType(), True),
					 StructField('type',          StringType(), True),
					 StructField('file',          StringType(), True),
					 StructField('content',       StringType(), True),
					 StructField('is_started',    BooleanType(), True),
					 StructField('is_ended',      BooleanType(), True),
					 StructField('is_completed',  BooleanType(), True),
					 StructField('duration',      FloatType(), True),
					 StructField('state_txt',     StringType(), True),
                     StructField('date',          TimestampType(), True),
					 StructField('date_complete', StringType(), True),
                     StructField('year',          IntegerType(), True),
                     StructField('percentage',    FloatType(), True)
                    ])

schema_resume = StructType([StructField('log_timestamp', StringType(), True),
					 StructField('zone',          StringType(), True),
					 StructField('origin',        StringType(), True),
					 StructField('source',        StringType(), True),
					 StructField('type',          StringType(), True),
					 StructField('file',          StringType(), True),
					 StructField('content',       StringType(), True),
					 StructField('is_started',    BooleanType(), True),
					 StructField('is_ended',      BooleanType(), True),
					 StructField('is_completed',  BooleanType(), True),
					 StructField('duration',      FloatType(), True),
					 StructField('date',          TimestampType(), True),
                     StructField('date_complete', StringType(), True),
                     StructField('year',          IntegerType(), True),
                     StructField('percentage',    FloatType(), True)
                    ])

schema_status = StructType([StructField('source',						StringType(), True),
							StructField('zona-crudos_log_timestamp',	StringType(), True),
							StructField('zona-crudos_date_complete',	StringType(), True),
							StructField('zona-crudos_percentage',		FloatType(), True),
							StructField('zona-procesados_log_timestamp',StringType(), True),
							StructField('zona-procesados_date_complete',StringType(), True),
							StructField('zona-procesados_percentage',	FloatType(), True),
							StructField('zona-resultados_log_timestamp',StringType(), True),
							StructField('zona-resultados_date_complete',StringType(), True),
							StructField('zona-resultados_percentage',	FloatType(), True),
							StructField('ingest_date',					DateType(), True)
							])

# COMMAND ----------

def incremental_function(df_historical,df_updates,incremental_columns):
    df_updates_uniques=df_updates.select(incremental_columns).distinct()
    df_historical=df_historical.join(df_updates_uniques,incremental_columns,how='left_anti')
    df_updates=df_updates.select(df_historical.columns)
    df_historical=df_historical.union(df_updates)
    return df_historical

def funcion_incremental_spark(df_spark,incremental_columns,table_name):
    df_spark_uniques=df_spark.select(incremental_columns).distinct()
    condition = " and ".join([f"t.{col} = s.{col}" for col in incremental_columns])
    print('condition: ',condition)
    DeltaTable.forName(spark, table_name).alias("t") \
              .merge(df_spark_uniques.alias("s"), condition) \
              .whenMatchedDelete() \
              .execute()

def uniformidad_tipos(spark_frame,schema,current_date=None):
    columnas = spark_frame.columns
    for i in columnas:
        flag_cast = False
        for columna_cast in schema:
            if columna_cast.name==i:
                spark_frame = spark_frame.withColumn(i, spark_frame[i].cast(columna_cast.dataType))
                flag_cast = True
        if flag_cast == False:
            print('Columna no encontrada', i)
    if current_date is not None:
        spark_frame=spark_frame.withColumn("ingest_date", lit(current_date))
        spark_frame=spark_frame.withColumn("ingest_date", spark_frame["ingest_date"].cast(DateType()))
    return spark_frame

# COMMAND ----------

Dias=2

# COMMAND ----------

# MAGIC %md
# MAGIC # Execution Logs

# COMMAND ----------

logs = pd.DataFrame([])
lista= azureConnection.blobs_from(dias=Dias,container=settings.LOG_CONTAINER,basePath='',extension='csv')
df_logs = spark.createDataFrame([],schema)
for file in lista:
    print('_________   ' + file+ '   __________')
    filename=str(file).split('/')[-1]
    path_log=str(settings.LOG_CONTAINER+'/'+file).replace(filename,'')
    iteracion=azureConnection.download_file_to_dataframe(settings.LOG_CONTAINER,file)
    iteracion['log_timestamp']=filename.split('.')[0]
    iteracion.rename(columns={'zona':'zone',
                              'origen':'origin',
                              'fuente':'source',
                              'tipo':'type',
                              'archivo':'file',
                              'codigo_fuente':'source_code',
                              'linea':'line',
                              'excepcion':'exception',
                              'mensaje':'message',
                              'contenido':'content'},inplace=True)
    is_started = 'Inicio' in ''.join(iteracion['message'])
    is_ended = 'Fin' in ''.join(iteracion['message'])
    is_completed = is_started and is_ended

    x = {"log_timestamp":[filename.split('.')[0]],
         "zone":[iteracion['zone'][0]],
         "origin":[iteracion['origin'][0]],
         "source":[iteracion['source'][0]],
         "type":[iteracion['type'].iloc[-1]],
         "file":[iteracion['file'].iloc[-1]],
         "content":[iteracion['content'].iloc[-1]],
         "is_started":[is_started],
         "is_ended":[is_ended],
         "is_completed":[is_completed],
         "duration":[iteracion['timestamp'].max()-iteracion['timestamp'].min()],
         }

    df_x = pd.DataFrame(x)
    df_x['date']=df_x['log_timestamp'].astype(str).str.split('_').str[1].astype(int)
    df_x['date']=pd.to_datetime(df_x['date'],unit='s')
    df_x['date']=df_x['date']-pd.Timedelta(hours=horas_diff)
    df_x['year']=df_x['date'].dt.year
    df_x['percentage']=df_x['is_started']*50+df_x['is_ended']*50
    df_x['date_complete']=df_x['date'].astype(str)
    df_spark = spark.createDataFrame(df_x)
    df_spark = df_spark.withColumn("state_txt", when(col("is_completed"), 'Completado').otherwise('Fallido'))
    df_spark = df_spark.select(df_logs.columns)
    df_logs  = df_logs.union(df_spark)

print('Finalización de la lectura de logs')
df_logs = df_logs.withColumn("zone", lower(col("zone")))
df_logs = df_logs.withColumn("source", upper(col("source")))
df_logs = uniformidad_tipos(df_logs,schema)

# COMMAND ----------

columnas_incrementales=['log_timestamp']
funcion_incremental_spark(df_logs,columnas_incrementales,settings.LOG_TABLE)
funcion_incremental_spark(df_logs,columnas_incrementales,settings.LOG_TABLE_PROD)
df_logs.write.format("delta").mode("append").saveAsTable(settings.LOG_TABLE)
df_logs.write.format("delta").mode("append").saveAsTable(settings.LOG_TABLE_PROD)
display(df_logs)

# COMMAND ----------

# MAGIC %md
# MAGIC # Execution Logs Resume

# COMMAND ----------

df_logs=df_logs.drop('date_complete','state_txt')
# Renombrar columnas date with complete date
df_logs_resume=df_logs.withColumnRenamed('date','date_complete')
df_logs_resume=df_logs_resume.withColumn('date', df_logs_resume['date_complete'].cast('date'))

df_logs_resume_flow=df_logs_resume.withColumn('row_number', F.row_number().over(Window.partitionBy('source','zone').orderBy(F.desc('date_complete'))))
df_logs_resume_flow=df_logs_resume_flow.filter(df_logs_resume_flow['row_number']==1)
df_logs_resume_flow=df_logs_resume_flow.drop('row_number')
df_logs_resume_flow=df_logs_resume_flow.orderBy(F.desc('date'))

df_logs_resume=df_logs_resume.withColumn('row_number', F.row_number().over(Window.partitionBy('source','zone','date').orderBy(F.desc('date_complete'))))
df_logs_resume=df_logs_resume.filter(df_logs_resume['row_number']==1)
df_logs_resume=df_logs_resume.drop('row_number')
df_logs_resume=df_logs_resume.orderBy(F.desc('date_complete'))

# COMMAND ----------

columnas_incrementales_status=['source','date','zone']
df_logs_resume = uniformidad_tipos(df_logs_resume,schema_resume)
funcion_incremental_spark(df_logs_resume,columnas_incrementales,settings.LOG_TABLE_RESUME)
funcion_incremental_spark(df_logs_resume,columnas_incrementales,settings.LOG_TABLE_RESUME_PROD)
df_logs_resume.write.format("delta").mode("append").saveAsTable(settings.LOG_TABLE_RESUME)
df_logs_resume.write.format("delta").mode("append").saveAsTable(settings.LOG_TABLE_RESUME_PROD)
df_logs_resume.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Execution Logs Status

# COMMAND ----------

df_sourceFlow=df_logs_resume_flow.groupBy('source').pivot('zone').agg(F.first('log_timestamp'),F.first('date_complete'),F.first('percentage'))

df_sourceFlow=df_sourceFlow.withColumnRenamed('zona-crudos_first(log_timestamp)'     ,'zona-crudos_log_timestamp') \
                            .withColumnRenamed('zona-crudos_first(date_complete)'    ,'zona-crudos_date_complete') \
                            .withColumnRenamed('zona-crudos_first(percentage)'       ,'zona-crudos_percentage') \
                            .withColumnRenamed('zona-procesados_first(log_timestamp)','zona-procesados_log_timestamp') \
                            .withColumnRenamed('zona-procesados_first(date_complete)','zona-procesados_date_complete') \
                            .withColumnRenamed('zona-procesados_first(percentage)'   ,'zona-procesados_percentage') \
                            .withColumnRenamed('zona-resultados_first(log_timestamp)','zona-resultados_log_timestamp') \
                            .withColumnRenamed('zona-resultados_first(date_complete)','zona-resultados_date_complete') \
                            .withColumnRenamed('zona-resultados_first(percentage)'   ,'zona-resultados_percentage')
# add column with ingestion date
df_sourceFlow=df_sourceFlow.withColumn('ingest_date',F.current_date())

# COMMAND ----------

columnas_incrementales_status=['source']
df_sourceFlow = df_sourceFlow.drop("null_first(log_timestamp)","null_first(date_complete)","null_first(percentage)")
df_sourceFlow = uniformidad_tipos(df_sourceFlow,schema_status)
funcion_incremental_spark(df_sourceFlow,columnas_incrementales_status,settings.LOG_TABLE_STATUS)
funcion_incremental_spark(df_sourceFlow,columnas_incrementales_status,settings.LOG_TABLE_STATUS_PROD)
df_sourceFlow.write.format("delta").mode("append").saveAsTable(settings.LOG_TABLE_STATUS)
df_sourceFlow.write.format("delta").mode("append").saveAsTable(settings.LOG_TABLE_STATUS_PROD)
display(df_sourceFlow)
