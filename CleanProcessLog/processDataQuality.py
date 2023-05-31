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
    # LOG
    LOG_CONTAINER    = os.environ.get('LOG_CONTAINER')
    LOG_FILE	     = os.environ.get('LOG_FILE')
    # CONTENEDOR
    RESULTADOS_CONTAINER_NAME=os.environ.get('RESULTADOS_CONTAINER_NAME')
    # TABLAS DE ALMACENAMIENTO
    name_metadata_tables="beliv_prd.utilities.metadata_tables"
    name_metadata_version="beliv_prd.utilities.metadata_versions"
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
                    fuente='Calidad de datos')

GLOBALLOG.info(msg='Inicio de procesamiento de calidad de datos',ignore=True,zonaDestino='zona-resultados',origen='zona-procesados')

spark.conf.set(f"fs.azure.account.key.{settings.DLBELIVDATA_NAME}.dfs.core.windows.net",settings.DLBELIVDATA_KEY_CONNECTION)

# COMMAND ----------

schema_metadata = StructType([StructField('tableName', StringType(), True), #####
                              StructField('internalTableName', StringType(), True), 
                              StructField('version', IntegerType(), True), 
                              StructField('location', StringType(), True), #####
                              StructField('partitions', StringType(), True), #####
                              StructField('totalRows', IntegerType(), True), #####
                              StructField('size', FloatType(), True), #####
                              StructField('lastModified', TimestampType(), True), #####
                            ])

schema_metadataVersions = StructType([StructField('tableName', StringType(), True), ###
                                      StructField('version', IntegerType(), True), ###
                                      StructField('dateUpdate', TimestampType(), True), ###
                                      #StructField('sizeTable', StringType(), True),
                                      StructField('sizeOperation', StringType(), True), ###
                                      StructField('operation', StringType(), True), ###
                                      #StructField('notebook', StringType(), True), 
                                      #StructField('job', StringType(), True),
                                      StructField('clusterId', StringType(), True), ###
                                      StructField('affectedRows', IntegerType(), True), ###
                                      StructField('executionTimeMs', IntegerType(), True) ###
                                    ])

# columnName	numRecords	minValue	maxValue	nullCount	clusterId	version	tableName	flagNotified
schema_metadataColumns = StructType([StructField('columnName', StringType(), True),
                                     StructField('numRecords', IntegerType(), True),
                                     StructField('minValue', StringType(), True),
                                     StructField('maxValue', StringType(), True),
                                     StructField('nullCount', IntegerType(), True),
                                     StructField('clusterId', StringType(), True),
                                     StructField('version', StringType(), True),
                                     StructField('tableName', StringType(), True),
                                     StructField('flagNotified', StringType(), True)
                                    ])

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
client_id = "8d265b77-34ca-4eb8-aad2-d4ae6753abae" #os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
client_secret = "go2J7CFE/r2ueWdY/qFBFmUIObIYXiTliOe5ej/nABw="# os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
file_url="/sites/BelivData/Shared%20Documents/DATA/DATA/Documentos%20Calidad%20de%20Datos/MetricasCalidad.xlsx"
file_data = get_file_sharepoint(url, client_id, client_secret, file_url, 'MetricasCalidad.xlsx')
Metricas = pd.read_excel(file_data, sheet_name=0)

# COMMAND ----------

listado_tablas = Metricas[['Ruta de tabla','Fuente']].drop_duplicates().reset_index(drop=True)
listado_tablas = listado_tablas.values.tolist()

# COMMAND ----------

def get_details_table(internalTableName):
    #tableName=??
    #version =??
    detailTable =spark.sql(f"DESCRIBE DETAIL {internalTableName}")
    #display(detailTable)
    location    =detailTable.select("location").first()[0]
    partitions  =detailTable.select("partitionColumns").first()[0]
    size        =detailTable.select("sizeInBytes").first()[0]
    lastModified=detailTable.select("lastModified").first()[0]
    totalRows   =spark.sql(f"SELECT COUNT(*) FROM {internalTableName}").first()[0]
    return {'location':location,'partitions':partitions,'size':size,'lastModified':lastModified,'totalRows':totalRows}

def getRangeVersions(internalTableName):
    internalVersion=spark.sql(f"SELECT max(version) FROM {settings.name_metadata_tables} WHERE internalTableName = '{internalTableName}'")
    try:
        latestInternalVersion=internalVersion.first()[0]
        if latestInternalVersion == None:
            latestInternalVersion=0
    except:
        latestInternalVersion=0
    latestVersion =spark.sql(f"DESCRIBE HISTORY {internalTableName} LIMIT 1").select("version").first()[0]
    if latestVersion-latestInternalVersion>1000:
        latestInternalVersion=latestVersion-1001
    return [latestInternalVersion,latestVersion]

# COMMAND ----------

def processMetada(file,clusterId):
    commitRow=file.iloc[0,0]
    jsonRow=json.loads(commitRow)
    affectedRows = 0
    sizeOperation= 0
    executionTimeMs=0
    statsComplete=None
    clusterId= None
    if "commitInfo" in jsonRow:
        commitInfo=pd.DataFrame(jsonRow).T
        commitInfo=commitInfo.reset_index()
        operation=commitInfo['operation'][0]
        operationMetris=pd.DataFrame(jsonRow["commitInfo"]["operationMetrics"],index=[0])
        if operation == "UPDATE":
            operationMetris['executionTimeMs'] = operationMetris['executionTimeMs'].astype(float)
            affectedRows=float(operationMetris['numUpdatedRows'][0])
            executionTimeMs=float(operationMetris['executionTimeMs'][0])
        if operation == "DELETE":
            affectedRows=float(operationMetris['numDeletedRows'][0])*-1
            executionTimeMs=float(operationMetris['executionTimeMs'][0])
        if operation == "WRITE":
            affectedRows=float(operationMetris['numOutputRows'][0])
            sizeOperation=float(operationMetris['numOutputBytes'][0])
            executionTimeMs=0
        if operation == "CREATE OR REPLACE TABLE AS SELECT" or operation == "CREATE TABLE AS SELECT":
            affectedRows=float(operationMetris['numOutputRows'][0])
            sizeOperation=float(operationMetris['numOutputBytes'][0])
            executionTimeMs=0
        if operation == "OPTIMIZE":
            sizeOperation=float(operationMetris['numRemovedBytes'][0]) - float(operationMetris['numAddedBytes'][0])
            affectedRows=0
            executionTimeMs=0
            statsComplete=pd.DataFrame()
        if operation == "MERGE":
            operationMetris['executionTimeMs'] = operationMetris['executionTimeMs'].astype(float)
            operationMetris['numTargetRowsDeleted'] = operationMetris['numTargetRowsDeleted'].astype(float)
            operationMetris['numTargetRowsInserted']= operationMetris['numTargetRowsInserted'].astype(float)
            affectedRows=float(operationMetris['numTargetRowsDeleted'][0]-operationMetris['numTargetRowsInserted'][0])
            executionTimeMs=float(operationMetris['executionTimeMs'][0])
        if operation not in ("DELETE","WRITE","OPTIMIZE","MERGE","CREATE OR REPLACE TABLE AS SELECT","CREATE TABLE AS SELECT","UPDATE"):
            print("|-"*50)
            print("OPERATION NOT FOUND",operation)
            print("|-"*50)
    if operation == "UPDATE":
        sizeA=0
        sizeR=0
        for i in range(1,file.shape[0]):
            fRow=file.iloc[i,0]
            jsonRow=json.loads(fRow)
            if "add" in jsonRow:
                sizeA +=jsonRow["add"]["size"]
            if "remove" in jsonRow:
                sizeR +=jsonRow["remove"]["size"]
        sizeOperation=sizeA-sizeR
        statsComplete=pd.DataFrame()
    if operation == "DELETE":
        sizeA=0
        sizeR=0
        for i in range(1,file.shape[0]):
            fRow=file.iloc[i,0]
            jsonRow=json.loads(fRow)
            if "add" in jsonRow:
                sizeA +=jsonRow["add"]["size"]
                jsonRow["add"]["stats"]=json.loads(jsonRow["add"]["stats"])
            if "remove" in jsonRow:
                sizeR +=jsonRow["remove"]["size"]
        sizeOperation=sizeA-sizeR
        statsComplete=pd.DataFrame()
    if operation == "CREATE OR REPLACE TABLE AS SELECT" or operation == "CREATE TABLE AS SELECT":
        statsComplete=pd.DataFrame()
        sizeA=0
        sizeR=0
        for i in range(1,file.shape[0]):
            fRow=file.iloc[i,0]
            jsonRow=json.loads(fRow)
            if "add" in jsonRow:
                sizeA +=jsonRow["add"]["size"]
                jsonRow["add"]["stats"]=json.loads(jsonRow["add"]["stats"])
                stats=pd.DataFrame(jsonRow["add"]["stats"])
                stats=stats.reset_index()
                stats=stats.rename(columns={"index":"columnName"})
                statsComplete=statsComplete.append(stats)
            if "remove" in jsonRow:
                sizeR +=jsonRow["remove"]["size"]
        if statsComplete.shape[0]==0:
            statsComplete=pd.DataFrame(columns=["columnName","numRecords","minValues","maxValues","nullCount"])
        else:
            statsComplete['maxValues']=statsComplete['maxValues'].astype(str)
            statsComplete['minValues']=statsComplete['minValues'].astype(str)
            statsComplete=statsComplete.groupby("columnName",as_index=False).agg({"numRecords":"sum","minValues":"min","maxValues":"max","nullCount":"sum"})
            statsComplete=statsComplete.reset_index(drop=True)
        sizeOperation=sizeA-sizeR
    if operation == "WRITE":
        statsComplete=pd.DataFrame()
        for rowN in range(1,file.shape[0]):
            fRow=file.iloc[rowN,0]
            jsonRow=json.loads(fRow)
            if "add" in jsonRow:
                jsonRow["add"]["stats"]=json.loads(jsonRow["add"]["stats"])
                stats=pd.DataFrame(jsonRow["add"]["stats"])
                stats=stats.reset_index()
                stats=stats.rename(columns={"index":"columnName"})
                statsComplete=statsComplete.append(stats)
            else:
                print('****  No Add  ****')
        if statsComplete.shape[0]==0:
            statsComplete=pd.DataFrame(columns=["columnName","numRecords","minValues","maxValues","nullCount"])
        else:
            statsComplete['maxValues']=statsComplete['maxValues'].astype(str)
            statsComplete['minValues']=statsComplete['minValues'].astype(str)
            statsComplete=statsComplete.groupby("columnName",as_index=False).agg({"numRecords":"sum","minValues":"min","maxValues":"max","nullCount":"sum"})
            statsComplete=statsComplete.reset_index(drop=True)
    if operation == "MERGE":
        print('Its a Merge')
        #affectedRows=0
        #sizeOperation=0
        #executionTimeMs=0
        #statsComplete=pd.DataFrame()
    return {"affectedRows":affectedRows,
            "sizeOperation":sizeOperation,
            "executionTimeMs":executionTimeMs,
            "operation":operation,
            "statsComplete":statsComplete,
            "clusterId":clusterId}

def get_details_version(historyVersions,location):
    listVersions=historyVersions.select("version").distinct().collect()
    listVersions=[version[0] for version in listVersions]
    listVersions.sort()
    allProcessData=pd.DataFrame()
    allColumnsData=pd.DataFrame()
    #lista_by=listVersions[listVersions.index(2650):]
    lista_by=listVersions[:]
    for version in lista_by:
        print('  |-> Iniciando procesamiento Version:',version)
        clusterId=historyVersions.filter(historyVersions.version==version).select("clusterId").first()[0]
        timestamp=historyVersions.filter(historyVersions.version==version).select("timestamp").first()[0]
        filename=f"_delta_log/{version:0>20}.json"
        #print('    |-> Version:',version,'clusterId:',clusterId)
        pathFile=f"{location}/{filename}"
        #print("    |-> Metadata leida")
        nueva_lectura = azureConnection.download_file_to_dataframe(container=settings.RESULTADOS_CONTAINER_NAME,path=pathFile)
        #print('    |-> Archivo descargado',version)
        dataProcesada = processMetada(nueva_lectura,clusterId)
        #print('    |-> Finalizacion de procesamiento',version)
        columnsData=dataProcesada["statsComplete"]
        if columnsData is not None:
            columnsData["clusterId"]=dataProcesada["clusterId"]
            columnsData['version']=version
            allColumnsData=allColumnsData.append(columnsData)
        print('    |-> Append de all data',version)
        allProcessData=allProcessData.append(pd.DataFrame({"affectedRows":dataProcesada["affectedRows"],
                                                           "sizeOperation":dataProcesada["sizeOperation"],
                                                           "executionTimeMs":dataProcesada["executionTimeMs"],
                                                           "operation":dataProcesada["operation"],
                                                           "version":version,
                                                           "dateUpdate":timestamp,
                                                           "clusterId":clusterId},index=[0]))
        # {'affectedRows': -5059.0, 'sizeOperation': 0, 'executionTimeMs': 12302.0, 'operation': 'MERGE', 'statsComplete': None, 'clusterId': None}
    return {"allProcessData":allProcessData,"allColumnsData":allColumnsData}

# COMMAND ----------

df_tablas = spark.createDataFrame([],schema_metadata)
df_tablas = pd.DataFrame()
df_versions = spark.createDataFrame([],schema_metadataVersions)
df_versions = pd.DataFrame()
df_columns = spark.createDataFrame([],schema_metadataColumns)
df_columns = pd.DataFrame()

cantidadTablas=len(listado_tablas)
for i in range(cantidadTablas):
    internalTableName,tableName=listado_tablas[i][0],listado_tablas[i][1]
    print('|','-'*75,'|')
    print(internalTableName,tableName)
    if internalTableName != "beliv_prd.commercial.nocbc_sales":
        continue
    detailsTable=get_details_table(internalTableName)
    filePath=detailsTable['location'].split('.net/')[1]
    if detailsTable['partitions'] == []:
        detailsTable['partitions'] = pd.NA
    else:
        detailsTable['partitions'] = ','.join(detailsTable['partitions'])
    latestInternalVersion,latestVersion=getRangeVersions(internalTableName)
    print('Versión Inicial :',latestInternalVersion,'Versión Final',latestVersion)
    if (latestVersion-latestInternalVersion) < 0:
        latestInternalVersion=0
    historyVersions=spark.sql(f"DESCRIBE HISTORY {internalTableName} LIMIT {latestVersion-latestInternalVersion}")
    historyVersions=historyVersions.select("version","timestamp","operation","job","notebook","clusterId")
    historyVersions=historyVersions.withColumn("jobId",historyVersions.job.jobId)
    historyVersions=historyVersions.withColumn("notebookId",historyVersions.notebook.notebookId)
    data=get_details_version(historyVersions,filePath)
    allProcessData=data["allProcessData"]
    allProcessData["tableName"]=internalTableName
    allProcessData.rename(columns={'timestamp':'dateUpdate'},inplace=True)
    allColumnsData=data["allColumnsData"]
    allColumnsData["tableName"]=internalTableName
    allColumnsData.rename(columns={'minValues':'minValue','maxValues':'maxValue'},inplace=True)
    if allColumnsData.shape[0]>0:
        allColumnsData['minValue']=allColumnsData['minValue'].astype(str)
        allColumnsData['maxValue']=allColumnsData['maxValue'].astype(str)
        print('Sin datos historicos')

    df_tabla=pd.DataFrame({"tableName":tableName,
                            "internalTableName":internalTableName,
                            "location":detailsTable['location'],
                            "partitions":detailsTable['partitions'],
                            "totalRows":detailsTable['totalRows'],
                            "size":detailsTable['size'],
                            "lastModified":pd.to_datetime(detailsTable['lastModified']),
                            "version":latestVersion},index=[0])
    df_tablas=df_tablas.append(df_tabla)
    df_versions=df_versions.append(allProcessData)
    df_columns =df_columns.append(allColumnsData)

# COMMAND ----------

def uniformidad_tipos(spark_frame,schema):
    columnas = spark_frame.columns
    for i in columnas:
        flag_cast = False
        for columna_cast in schema:
            if columna_cast.name==i:
                spark_frame = spark_frame.withColumn(i, spark_frame[i].cast(columna_cast.dataType))
                flag_cast = True
        if flag_cast == False:
            print('Columna no encontrada', i)
    return spark_frame

# COMMAND ----------

def funcion_incremental_spark(df_spark,incremental_columns,table_name):
    df_spark_uniques=df_spark.select(incremental_columns).distinct()
    condition = " and ".join([f"t.{col} = s.{col}" for col in incremental_columns])
    DeltaTable.forName(spark, table_name).alias("t") \
            .merge(df_spark_uniques.alias("s"), condition) \
            .whenMatchedDelete() \
            .execute()

# COMMAND ----------

columnas_incrementales=['tableName']
if df_tablas.shape[0]>0:
    df_tablas['partitions'] = df_tablas['partitions'].replace(pd.NA, '---')
    df_tablas = spark.createDataFrame(df_tablas)
    display(df_tablas)
    df_tablas = uniformidad_tipos(df_tablas,schema_metadata)
    funcion_incremental_spark(df_tablas,columnas_incrementales,settings.name_metadata_tables)
    df_tablas.write.format("delta").mode("append").saveAsTable(settings.name_metadata_tables)

# COMMAND ----------

columnas_incrementales=['tableName','version']
if df_versions.shape[0]>0:
    df_versions=spark.createDataFrame(df_versions)
    display(df_versions)
    df_versions=uniformidad_tipos(df_versions,schema_metadataVersions)
    funcion_incremental_spark(df_versions,columnas_incrementales,settings.name_metadata_version)
    df_versions.write.format("delta").mode("append").saveAsTable(settings.name_metadata_version)


# COMMAND ----------

columnas_incrementales=['tableName','version']
if df_columns.shape[0]>0:
    df_columns['flagNotified']="N"
    df_columns['numRecords']=df_columns['numRecords'].astype(int)
    df_columns['nullCount']=df_columns['nullCount'].astype(int)
    df_columns['version']=df_columns['version'].astype(int)
    df_columns['tableName']=df_columns['tableName'].astype(str)
    df_columns['minValue']=df_columns['minValue'].astype(str)
    df_columns['minValue']=df_columns['minValue'].astype(str)
    df_columns=spark.createDataFrame(df_columns,schema=schema_metadataColumns)
    display(df_columns)
    df_columns=uniformidad_tipos(df_columns,schema_metadataColumns)
    funcion_incremental_spark(df_columns,columnas_incrementales,settings.name_metadata_columns)
    df_columns.write.format("delta").mode("append").saveAsTable(settings.name_metadata_columns)

# COMMAND ----------

GLOBALLOG.info(msg='Fin de procesamiento de calidad de datos',ignore=True,zonaDestino='zona-resultados',origen='zona-procesados')
