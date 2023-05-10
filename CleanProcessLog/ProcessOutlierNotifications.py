# Databricks notebook source
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pandas
# MAGIC %pip install xlrd
# MAGIC %pip install Office365-REST-Python-Client

# COMMAND ----------

from pyspark.sql.types import StructType,StructField,StringType,IntegerType,FloatType,DateType,LongType,BooleanType,TimestampType
from pyspark.sql.functions import lower,trim,col,lit,split,upper
from delta.tables import DeltaTable
from pyspark.sql.window import Window
import pyspark.sql.functions as F
from datetime import datetime,timedelta
from generales import AzureConnection
from generales import GlobalLog
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File
import pandas as pd
import numpy as np
import logging
import json
import sys
import io
import os

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_NAME            =os.environ.get('DLBELIVDATA_NAME')
    DLBELIVDATA_KEY_CONNECTION  =os.environ.get('DLBELIVDATA_KEY_CONNECTION')
    DLBELIVDATA_CONNECTION      =os.environ.get('DLBELIVDATA_CONNECTION')
    # CONTAINER
    RESULTADOS_CONTAINER_NAME=os.environ.get('RESULTADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER    = os.environ.get('LOG_CONTAINER')
    LOG_FILE	     = os.environ.get('LOG_FILE')
    # TABLAS DE ALMACENAMIENTO
    name_metadata_columns="beliv_prd.utilities.metadata_columns"

settings = Settings()

azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
azureConnection.connect()

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='Notificaciones de Calidad de datos')

GLOBALLOG.info(msg='Inicio de procesamiento de notificaciones de calidad de datos',ignore=True,zonaDestino='zona-procesados',origen='zona-procesados')

spark.conf.set(f"fs.azure.account.key.{settings.DLBELIVDATA_NAME}.dfs.core.windows.net",settings.DLBELIVDATA_KEY_CONNECTION)

# COMMAND ----------

class GetSharepoint():
    def __init__(self, url, client_id, client_secret, file_url, file_name):
        self.url = url
        self.client_id = client_id
        self.client_secret = client_secret
        self.file_url = file_url
        self.file_name = file_name
        
    def connectSharepoint(self):
        try:
            auth = AuthenticationContext(self.url)
            auth.acquire_token_for_app(client_id=self.client_id, client_secret=self.client_secret)
            return auth
        except Exception as e:
            print(e)

    def getFile(self, auth):
        try:
            client = ClientContext(self.url, auth)
            data = File.open_binary(client, self.file_url)
            if data.status_code != 200:
                print("No se encontro el archivo")
                return
            return data
        except Exception as e:
            print(e)

def get_file_sharepoint(url, client_id, client_secret, file_url, file_name):
    get_dictionary = GetSharepoint(url, client_id, client_secret, file_url, file_name)
    auth = get_dictionary.connectSharepoint()
    if not auth:
        return
    data = get_dictionary.getFile(auth)
    if not data:
        return
    bytes_data = io.BytesIO()
    bytes_data.write(data.content)
    bytes_data.seek(0) #set file object to start
    return bytes_data

# COMMAND ----------

url = "https://mariposacbc.sharepoint.com/sites/BelivData/"
client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
file_url="/sites/BelivData/Shared%20Documents/DATA/DATA/Documentos%20Calidad%20de%20Datos/MetricasCalidad.xlsx"
file_data = get_file_sharepoint(url, client_id, client_secret, file_url, 'MetricasCalidad.xlsx')
Metricas = pd.read_excel(file_data, sheet_name=0)

# COMMAND ----------

schema_metadataColumns = StructType([StructField('tableName', StringType(), True),
                                     StructField('version', StringType(), True),
                                     StructField('clusterId', StringType(), True),
                                     StructField('columnName', StringType(), True),
                                     StructField('maxValue', StringType(), True),
                                     StructField('minValue', StringType(), True),
                                     StructField('numRecords', IntegerType(), True),
                                     StructField('nullCount', IntegerType(), True),
                                     StructField('flagNotified', StringType(), True),
                                     StructField('maxFloat', FloatType(), True),
                                     StructField('minFloat', FloatType(), True),
                                     StructField('media', FloatType(), True),
                                    ])

# COMMAND ----------

Metricas = Metricas.iloc[23:,:]
listado_tablas = Metricas[['Ruta de tabla','Fuente']].drop_duplicates().reset_index(drop=True)
listado_tablas = listado_tablas.values.tolist()

# COMMAND ----------

def try_floatSpark(x):
    x = x.collect()
    for i in range(len(x)):
        try:
            x[i]=float(x[i])
        except:
            x[i]=None
    return x

# outliers spark only positive values
def outliersSpark(df, column):
    # convertir columna a float
    df = df.withColumn(column, df[column].cast("float"))
    # Eliminar valores nulos
    df = df.filter(df[column].isNotNull())
    # calcular percentiles
    quantiles = df.approxQuantile(column, [0.1, 0.9], 0.0)
    # calcular IQR
    IQR = quantiles[1] - quantiles[0]
    # calcular lower bound siempre positivo
    lower_bound = quantiles[0] - (1.5 * IQR)
    lower_bound = 0 if lower_bound < 0 else lower_bound
    # calcular upper bound
    upper_bound = quantiles[1] + (1.5 * IQR)
    return lower_bound, upper_bound

def desgloseColumnas(metricas,allColumnsHistorical,allColumnsNotified):
    allOutliers=spark.createDataFrame([],schema_metadataColumns)
    for i in range(len(metricas)):
        row=metricas.iloc[i]
        column=row['Columna']
        print(f"-------------------------------- {column} -----------------------------")
        allColumnsFiltered=allColumnsHistorical.filter(allColumnsHistorical["columnName"]==column)
        # si la columna no existe en el dataframe de metricas calcular outliers del spark dataframe allColumnsHistorical filtrando valor "column" en columna "columnName"
        if allColumnsFiltered.count() > 0:
            if row['nivel por ingesta de nulos'] > 0:
                print('-> Nulos')
                lower_bound, upper_bound = outliersSpark(allColumnsFiltered, "nullCount")
                #display(allColumnsFiltered)
                print('|->',lower_bound, upper_bound)
                outRange=allColumnsNotified.filter((allColumnsNotified["columnName"]==column) & ((allColumnsNotified["nullCount"] < lower_bound) | (allColumnsNotified["nullCount"] > upper_bound)))
                if outRange.count() == 0:
                    print('*******  No hay outliers  ************')
                    #display(allColumnsNotified)
                else:
                    print('* outliers *')
                    display(outRange)
                    #allOutliers=allOutliers.union(outRange)
            if row['nivel por media de datos'] > 0:
                print('-> Media de valores')
                # crear una columna maxFloat la funcion try_floatSpark
                allColumnsFiltered=allColumnsFiltered.withColumn("maxFloat", allColumnsFiltered["maxValue"].cast("float"))
                allColumnsFiltered=allColumnsFiltered.withColumn("minFloat", allColumnsFiltered["minValue"].cast("float"))
                allColumnsNotified=allColumnsNotified.withColumn("maxFloat", allColumnsNotified["maxValue"].cast("float"))
                allColumnsNotified=allColumnsNotified.withColumn("minFloat", allColumnsNotified["minValue"].cast("float"))
                allColumnsFiltered=allColumnsFiltered.withColumn("media", (allColumnsFiltered["maxFloat"]-allColumnsFiltered["minFloat"])/2)
                allColumnsFiltered=allColumnsFiltered.na.fill(0)
                # if all columns are nulls display all columns
                #display(allColumnsFiltered)
                lower_bound, upper_bound = outliersSpark(allColumnsFiltered, "media")
                print(lower_bound, upper_bound)
                allColumnsNotified=allColumnsNotified.withColumn("media", (allColumnsNotified["maxFloat"]-allColumnsNotified["minFloat"])/2)
                outRange=allColumnsNotified.filter((allColumnsNotified["columnName"]==column) & ((allColumnsNotified["media"] < lower_bound) | (allColumnsNotified["media"] > upper_bound)))
                # if out range is empty display all columns
                if outRange.count() == 0:
                    print('*******  No hay outliers  ************')
                    #display(allColumnsNotified)
                else:
                    print('* outliers *')
                    display(outRange)
                    #allOutliers=allOutliers.union(outRange)
            if row['nivel por conteo de registros'] > 0:
                print('-> Cantidad de registros')
                lower_bound, upper_bound = outliersSpark(allColumnsFiltered, "numRecords")
                #display(allColumnsFiltered)
                print(lower_bound, upper_bound)
                outRange=allColumnsNotified.filter((allColumnsNotified["columnName"]==column) & ((allColumnsNotified["numRecords"] < lower_bound) | (allColumnsNotified["numRecords"] > upper_bound)))
                if outRange.count() == 0:
                    print('*******  No hay outliers  ************')
                    #display(allColumnsNotified)
                else:
                    print('* outliers *')
                    display(outRange)
                    #allOutliers=allOutliers.union(outRange)
                #return allOutliers
        else:
            return None

def funcion_incremental_spark(df_spark,incremental_columns,table_name):
    df_spark_uniques=df_spark.select(incremental_columns).distinct()
    condition = " and ".join([f"t.{col} = s.{col}" for col in incremental_columns])
    DeltaTable.forName(spark, table_name).alias("t") \
            .merge(df_spark_uniques.alias("s"), condition) \
            .whenMatchedDelete() \
            .execute()

cantidadTablas=len(listado_tablas)
columnas_incrementales=['tableName','version','flagNotified']
for i in range(cantidadTablas):
    internalTableName,tableName=listado_tablas[i][0],listado_tablas[i][1]
    print('<','-'*50,'>')
    print('<',internalTableName,'>')
    try:
        allColumnsHistorical=spark.sql(f"SELECT * FROM {settings.name_metadata_columns} WHERE tableName = '{internalTableName}' AND flagNotified='S'")
        allColumnsNotified=spark.sql(f"SELECT * FROM {settings.name_metadata_columns} WHERE tableName = '{internalTableName}' AND flagNotified='N'")
    except:
        print('Sin Outliers ->',internalTableName)
        continue

    # if result is none update all columns in dataframe allColumnsNotified with flagNotified="S"
    if allColumnsHistorical.count() > 0:
        print('-'*50)
        print(allColumnsHistorical)
        result = desgloseColumnas(Metricas[Metricas["Ruta de tabla"]==internalTableName],allColumnsHistorical,allColumnsNotified)
        if result is None:
            print(result)
    #allColumnsNotified=allColumnsNotified.withColumn("flagNotified",lit("S"))
    #allColumnsNotified.write.format("delta").mode("append").saveAsTable(settings.name_metadata_columns)
    #allColumnsNotified=allColumnsNotified.withColumn("flagNotified",lit("N"))
    #funcion_incremental_spark(allColumnsNotified.select(allColumnsNotified.columns),columnas_incrementales,settings.name_metadata_columns)

# COMMAND ----------

GLOBALLOG.info(msg='Inicio de procesamiento de notificaciones de calidad de datos',ignore=True,zonaDestino='zona-procesados',origen='zona-procesados')
