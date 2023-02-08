# Databricks notebook source
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pandas
# MAGIC %pip install xlrd

# COMMAND ----------

from pyspark.sql.types import StructType,StructField,StringType,IntegerType,FloatType,DateType,LongType,BooleanType,TimestampType
from pyspark.sql.functions import lower,trim,col,lit,split,upper
from delta.tables import DeltaTable
from pyspark.sql.window import Window
import pyspark.sql.functions as F
import datetime
import os
from generales import AzureConnection
import pandas as pd
import json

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
    tables=[{'Ventas No CBC':'beliv_prd.commercial.nocbc_sales'}]

settings = Settings()

azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
azureConnection.connect()
spark.conf.set(f"fs.azure.account.key.{settings.DLBELIVDATA_NAME}.dfs.core.windows.net",settings.DLBELIVDATA_KEY_CONNECTION)

# COMMAND ----------

schema_metadata = StructType([StructField('tableName', StringType(), True), #####
                              StructField('internalTableName', StringType(), True), 
                              StructField('version', IntegerType(), True), 
                              StructField('location', StringType(), True), #####
                              StructField('partitions', StringType(), True), #####
                              StructField('totalRows', StringType(), True), #####
                              StructField('size', StringType(), True), #####
                              StructField('lastModified', StringType(), True) #####
                            ])

schema_metadataVersions = StructType([StructField('tableName', StringType(), True),
                                      StructField('version', IntegerType(), True),
                                      StructField('dateUpdate', TimestampType(), True),
                                      StructField('sizeTable', StringType(), True),
                                      StructField('sizeOperation', StringType(), True),

                                      StructField('operation', StringType(), True),
                                      StructField('notebook', StringType(), True),
                                      StructField('job', StringType(), True),
                                      StructField('cluster', StringType(), True),
                                      StructField('affectedRows', StringType(), True),
                                      StructField('executionTimeMs', StringType(), True),
                                    ])

schema_metadataColumns = StructType([StructField('tableName', StringType(), True),
                                     StructField('version', StringType(), True),
                                     StructField('column', StringType(), True),
                                     StructField('maxValue', StringType(), True),
                                     StructField('minValue', StringType(), True),
                                     StructField('nullsCount', StringType(), True),
                                     StructField('notNullsCount', StringType(), True)
                                    ])

# COMMAND ----------

def get_details_table(internalTableName):
    #tableName=??
    #version =??
    detailTable =spark.sql(f"DESCRIBE DETAIL {internalTableName}")
    display(detailTable)
    location    =detailTable.select("location").first()[0]
    partitions  =detailTable.select("partitionColumns").first()[0]
    size        =detailTable.select("sizeInBytes").first()[0]
    lastModified=detailTable.select("lastModified").first()[0]
    totalRows   =spark.sql(f"SELECT COUNT(*) FROM {internalTableName}").first()[0]
    return {'location':location,'partitions':partitions,'size':size,'lastModified':lastModified,'totalRows':totalRows}

def getRangeVersions(internalTableName):
    internalVersion=spark.sql(f"SELECT version FROM {settings.metadataTable} WHERE tableName = '{internalTableName}'")
    try:
        latestInternalVersion=internalVersion.first()[0]
    except:
        latestInternalVersion=0
    latestVersion =spark.sql(f"DESCRIBE HISTORY {internalTableName} LIMIT 1").select("version").first()[0]
    return [latestInternalVersion,latestVersion]

# COMMAND ----------

def processMetada(file):
    commitRow=file.iloc[0,0]
    jsonRow=json.loads(commitRow)
    if "commitInfo" in jsonRow:
        commitInfo=pd.DataFrame(jsonRow).T
        commitInfo=commitInfo.reset_index()
        operation=commitInfo['operation'][0]
        operationMetris=pd.DataFrame(jsonRow["commitInfo"]["operationMetrics"],index=[0])
        if operation == "DELETE":
            affectedRows=float(operationMetris['numDeletedRows'][0])*-1
            executionTimeMs=float(operationMetris['executionTimeMs'][0])
        if operation == "WRITE":
            affectedRows=float(operationMetris['numOutputRows'][0])
            sizeOperation=float(operationMetris['numOutputBytes'][0])
            executionTimeMs=0
        if operation == "OPTIMIZE":
            sizeOperation=float(operationMetris['numRemovedBytes'][0]) - float(operationMetris['numAddedBytes'][0])
            affectedRows=0
            executionTimeMs=0
            statsComplete=pd.DataFrame()
        if operation == "MERGE":
            affectedRows=float(operationMetris['numTargetRowsDeleted'][0]-operationMetris['numTargetRowsInserted'][0])
            executionTimeMs=float(operationMetris['executionTimeMs'][0])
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

    if operation == "WRITE":
        statsComplete=pd.DataFrame()
        for rowN in range(1,file.shape[0]):
            fRow=file.iloc[rowN,0]
            jsonRow=json.loads(fRow)
            if "add" in jsonRow:
                jsonRow["add"]["stats"]=json.loads(jsonRow["add"]["stats"])
                stats=pd.DataFrame(jsonRow["add"]["stats"])
                stats=stats.reset_index()
                stats=stats.rename(columns={"index":"ColumnName"})
                statsComplete=statsComplete.append(stats)
            else:
                print('No Add')
        statsComplete=statsComplete.groupby("ColumnName",as_index=False).agg({"numRecords":"sum","minValues":"min","maxValues":"max","nullCount":"sum"})
        statsComplete=statsComplete.reset_index(drop=True)
    if operation == "MERGE":
        affectedRows=0
        sizeOperation=0
        executionTimeMs=0
        statsComplete=pd.DataFrame()
        print("I'ts a MERGE")
    if operation == "UPDATE":
        affectedRows=0
        sizeOperation=0
        executionTimeMs=0
        statsComplete=pd.DataFrame()
        print("I'ts a UPDATE")
    return {"affectedRows":affectedRows,"sizeOperation":sizeOperation,"executionTimeMs":executionTimeMs,"operation":operation,"statsComplete":statsComplete}

def get_details_version(historyVersions,location):
    listVersions=historyVersions.select("version").distinct().collect()
    listVersions=[version[0] for version in listVersions]
    listVersions.sort()
    allProcessData=pd.DataFrame()
    allColumnsData=pd.DataFrame()
    for version in listVersions[1300:]:
        filename=f"_delta_log/{version:0>20}.json"
        print('.'*50)
        print(version)
        pathFile=f"{location}/{filename}"
        nueva_lectura = azureConnection.download_file_to_dataframe(container=settings.RESULTADOS_CONTAINER_NAME,path=pathFile)
        dataProcesada = processMetada(nueva_lectura)
        columnsData=dataProcesada["statsComplete"]
        columnsData['version']=version
        allColumnsData=allColumnsData.append(columnsData)
        allProcessData=allProcessData.append(pd.DataFrame({"affectedRows":dataProcesada["affectedRows"],
                                                           "sizeOperation":dataProcesada["sizeOperation"],
                                                           "executionTimeMs":dataProcesada["executionTimeMs"],
                                                           "operation":dataProcesada["operation"],
                                                           "version":version},index=[0]))
    return {"allProcessData":allProcessData,"allColumnsData":allColumnsData}

# COMMAND ----------

df_tablas = spark.createDataFrame([],schema_metadata)
df_versions = spark.createDataFrame([],schema_metadata)
#df_columns=pd.DataFrame()
cantidadTablas=len(settings.tables)
for i in range(cantidadTablas):
    tableName = list(settings.tables[i].keys())[i]
    internalTableName = settings.tables[i][tableName]
    detailsTable=get_details_table(internalTableName)
    filePath=detailsTable['location'].split('.net/')[1]
    latestInternalVersion,latestVersion=getRangeVersions(internalTableName)
    historyVersions=spark.sql(f"DESCRIBE HISTORY {internalTableName} LIMIT {latestVersion-latestInternalVersion}")
    display(historyVersions)
    historyVersions=historyVersions.select("version","timestamp","operation","job","notebook","clusterId")
    historyVersions=historyVersions.withColumn("jobId",historyVersions.job.jobId)
    historyVersions=historyVersions.withColumn("notebookId",historyVersions.notebook.notebookId)
    data=get_details_version(historyVersions,filePath)
    allProcessData=data["allProcessData"]
    allColumnsData=data["allColumnsData"]
    allColumnsData["tableName"]=tableName
    allProcessData["tableName"]=tableName
    #df.write.format("delta").mode("append").saveAsTable(settings.metadataVersions)
    #tablas = (tableName,internalTableName,detailsTable['location'],detailsTable['partitions'],detailsTable['totalRows'],detailsTable['size'],detailsTable['lastModified'],latestVersion)

# COMMAND ----------

allColumnsData.tail(25)

# COMMAND ----------

allProcessData
