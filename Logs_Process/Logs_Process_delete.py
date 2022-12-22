# Databricks notebook source
from delta.tables import *
import os
spark.conf.set("fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net",os.environ.get('AZURE_KEY'))

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS default.LOGS_HORARIOS;
