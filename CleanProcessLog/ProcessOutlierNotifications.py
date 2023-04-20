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
    #DLBELIVDATA_NAME            =os.environ.get('DLBELIVDATA_NAME')
    #DLBELIVDATA_KEY_CONNECTION  =os.environ.get('DLBELIVDATA_KEY_CONNECTION')
    #DLBELIVDATA_CONNECTION      =os.environ.get('DLBELIVDATA_CONNECTION')

    DLBELIVDATA_CONNECTION="DefaultEndpointsProtocol=https;AccountName=dlbelivdataprod;AccountKey=RvATTFM6WOKosdVRYx6750rySSj/zbsCKnyPULftDECHzO+WLofKo8Dez8tN0BOXLlzqliSEUBhR+AStIW7Rwg==;EndpointSuffix=core.windows.net"
    DLBELIVDATA_KEY_CONNECTION="RvATTFM6WOKosdVRYx6750rySSj/zbsCKnyPULftDECHzO+WLofKo8Dez8tN0BOXLlzqliSEUBhR+AStIW7Rwg=="
    DLBELIVDATA_NAME="dlbelivdataprod"
    metadataTable="beliv_dev.utilities.metadata_tables"
    metadataVersions="beliv_dev.utilities.metadata_versions"
    metadataColumns="beliv_dev.utilities.metadata_versionColumns"
    RESULTADOS_CONTAINER_NAME="zona-resultados"

    LOG_CONTAINER="logs"
    LOG_FILE="log_"
    tables=[{'Ventas No CBC':'beliv_prd.commercial.nocbc_sales'}]
    name_metadata_tables="beliv_dev.utilities.metadata_tables"
    name_metadata_version="beliv_dev.utilities.metadata_version"
    name_metadata_columns="beliv_dev.utilities.metadata_columns"

settings = Settings()

azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
azureConnection.connect()

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='Ventas No CBC')

GLOBALLOG.info(msg='Inicio de procesamiento No CBC',ignore=True,zonaDestino='zona-procesados',origen='zona-crudos')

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

listado_tablas = Metricas[['Nombre tabla','tabla']].drop_duplicates().reset_index(drop=True)
listado_tablas = listado_tablas.values.tolist()

# COMMAND ----------

def try_floatSpark(x):
    # len to Column
    x = x.collect()
    # recorrer spark column y convertir a float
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
    quantiles = df.approxQuantile(column, [0.25, 0.75], 0.0)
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
                display(allColumnsFiltered)
                print('|->',lower_bound, upper_bound)
                outRange=allColumnsNotified.filter((allColumnsNotified["columnName"]==column) & ((allColumnsNotified["nullCount"] < lower_bound) | (allColumnsNotified["nullCount"] > upper_bound)))
                if outRange.count() == 0:
                    print('*******  No hay outliers  ************')
                    display(allColumnsNotified)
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
                display(allColumnsFiltered)
                lower_bound, upper_bound = outliersSpark(allColumnsFiltered, "media")
                print(lower_bound, upper_bound)
                allColumnsNotified=allColumnsNotified.withColumn("media", (allColumnsNotified["maxFloat"]-allColumnsNotified["minFloat"])/2)
                outRange=allColumnsNotified.filter((allColumnsNotified["columnName"]==column) & ((allColumnsNotified["media"] < lower_bound) | (allColumnsNotified["media"] > upper_bound)))
                # if out range is empty display all columns
                if outRange.count() == 0:
                    print('*******  No hay outliers  ************')
                    display(allColumnsNotified)
                else:
                    print('* outliers *')
                    display(outRange)
                    #allOutliers=allOutliers.union(outRange)
            if row['nivel por conteo de registros'] > 0:
                print('-> Cantidad de registros')
                lower_bound, upper_bound = outliersSpark(allColumnsFiltered, "numRecords")
                display(allColumnsFiltered)
                print(lower_bound, upper_bound)
                outRange=allColumnsNotified.filter((allColumnsNotified["columnName"]==column) & ((allColumnsNotified["numRecords"] < lower_bound) | (allColumnsNotified["numRecords"] > upper_bound)))
                if outRange.count() == 0:
                    print('*******  No hay outliers  ************')
                    display(allColumnsNotified)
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
    allColumnsHistorical=spark.sql(f"SELECT * FROM {settings.name_metadata_columns} WHERE tableName = '{tableName}' AND flagNotified='S'")
    allColumnsNotified=spark.sql(f"SELECT * FROM {settings.name_metadata_columns} WHERE tableName = '{tableName}' AND flagNotified='N'")
    # if result is none update all columns in dataframe allColumnsNotified with flagNotified="S"
    if allColumnsHistorical.count() > 0:
        result = desgloseColumnas(Metricas[Metricas["Nombre tabla"]==internalTableName],allColumnsHistorical,allColumnsNotified)
        if result is None:
            print(result)
    #allColumnsNotified=allColumnsNotified.withColumn("flagNotified",lit("S"))
    #allColumnsNotified.write.format("delta").mode("append").saveAsTable(settings.name_metadata_columns)
    #allColumnsNotified=allColumnsNotified.withColumn("flagNotified",lit("N"))
    #funcion_incremental_spark(allColumnsNotified.select(allColumnsNotified.columns),columnas_incrementales,settings.name_metadata_columns)

# COMMAND ----------

import json
import msal

import requests

client_id = '***'
client_secret = '***'
tenant_id = '***'
authority = f"https://login.microsoftonline.com/{tenant_id}"

app = msal.ConfidentialClientApplication(
    client_id=client_id,
    client_credential=client_secret,
    authority=authority)

scopes = ["https://graph.microsoft.com/.default"]

result = None
result = app.acquire_token_silent(scopes, account=None)

if not result:
    print(
        "No suitable token exists in cache. Let's get a new one from Azure Active Directory.")
    result = app.acquire_token_for_client(scopes=scopes)

# if "access_token" in result:
#     print("Access token is " + result["access_token"])


if "access_token" in result:
    userId = "***"
    endpoint = f'https://graph.microsoft.com/v1.0/users/{userId}/sendMail'
    toUserEmail = "***"
    email_msg = {'Message': {'Subject': "Test Sending Email from Python",
                             'Body': {'ContentType': 'Text', 'Content': "This is a test email."},
                             'ToRecipients': [{'EmailAddress': {'Address': toUserEmail}}]
                             },
                 'SaveToSentItems': 'true'}
    r = requests.post(endpoint,
                      headers={'Authorization': 'Bearer ' + result['access_token']}, json=email_msg)
    if r.ok:
        print('Sent email successfully')
    else:
        print(r.json())
else:
    print(result.get("error"))
    print(result.get("error_description"))
    print(result.get("correlation_id"))

# COMMAND ----------

#display(allColumnsNotified)
