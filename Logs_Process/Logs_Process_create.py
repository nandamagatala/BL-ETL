# Databricks notebook source
from delta.tables import *
import os
spark.conf.set("fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net",os.environ.get('AZURE_KEY'))

# COMMAND ----------

DeltaTable.createOrReplace(spark) \
    .tableName("LOGS_HORARIOS") \
    .addColumn("pmo", "STRING") \
    .addColumn("project", "STRING") \
    .addColumn("source", "STRING") \
    .addColumn("zone", "STRING") \
    .addColumn("periodicity", "STRING") \
    .addColumn("execution_date", "TIMESTAMP") \
    .property("description", "Tabla de los horarios de los logs") \
    .location("abfss://logs@dlbelivdataprod.dfs.core.windows.net/horarios/") \
    .execute()
