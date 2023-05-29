# Databricks notebook source
from delta.tables import *
import os

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_NAME            =os.environ.get('DLBELIVDATA_NAME')
    DLBELIVDATA_KEY_CONNECTION  =os.environ.get('DLBELIVDATA_KEY_CONNECTION')

settings = Settings()
spark.conf.set(f"fs.azure.account.key.{settings.DLBELIVDATA_NAME}.dfs.core.windows.net",settings.DLBELIVDATA_KEY_CONNECTION)

# COMMAND ----------

# MAGIC %sql
# MAGIC USE beliv_prd.utilities;
# MAGIC CREATE TABLE IF NOT EXISTS metadata_tables
# MAGIC   (tableName      STRING,
# MAGIC    internalTableName STRING,
# MAGIC    version        INT,
# MAGIC    location       STRING,
# MAGIC    partitions     STRING,
# MAGIC    totalRows      INT,
# MAGIC    size           FLOAT,
# MAGIC    lastModified   TIMESTAMP)

# COMMAND ----------

# MAGIC %sql
# MAGIC USE beliv_prd.utilities;
# MAGIC CREATE TABLE IF NOT EXISTS metadata_versions
# MAGIC   (tableName      STRING,
# MAGIC    version        INT,
# MAGIC    dateUpdate     TIMESTAMP,
# MAGIC    sizeOperation  STRING,
# MAGIC    operation      STRING,
# MAGIC    clusterId      STRING,
# MAGIC    affectedRows   INT,
# MAGIC    executionTimeMs INT)

# COMMAND ----------

# MAGIC %sql
# MAGIC USE beliv_prd.utilities;
# MAGIC CREATE TABLE IF NOT EXISTS metadata_versions
# MAGIC   (tableName      STRING,
# MAGIC    version        STRING,
# MAGIC    clusterId      STRING,
# MAGIC    columnName     STRING,
# MAGIC    maxValue       STRING,
# MAGIC    minValue       STRING,
# MAGIC    numRecords     INT,
# MAGIC    nullCount      INT,
# MAGIC    flagNotified   STRING)

# COMMAND ----------

# MAGIC %sql
# MAGIC USE beliv_dev.utilities;
# MAGIC --drop table if exists metadata_tables;
# MAGIC --drop table if exists metadata_versionColumns;
