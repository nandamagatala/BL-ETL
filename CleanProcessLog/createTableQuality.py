# Databricks notebook source
from delta.tables import *
import os

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_NAME            =os.environ.get('STORAGE_DLBELIVDATA_NAME_PRD')
    DLBELIVDATA_KEY_CONNECTION  =os.environ.get('AZURE_KEY')

settings = Settings()
spark.conf.set(f"fs.azure.account.key.{settings.DLBELIVDATA_NAME}.dfs.core.windows.net",settings.DLBELIVDATA_KEY_CONNECTION)

# COMMAND ----------

# MAGIC %sql
# MAGIC USE beliv_dev.utilities;
# MAGIC CREATE TABLE IF NOT EXISTS metadata_tables
# MAGIC    (tableName         STRING,
# MAGIC     internalTableName STRING,
# MAGIC     version           int,
# MAGIC     location          STRING,
# MAGIC     partitions        STRING,
# MAGIC     totalRows         int,
# MAGIC     size              float,
# MAGIC     lastModified        TIMESTAMP
# MAGIC     );

# COMMAND ----------

# MAGIC %sql
# MAGIC USE beliv_dev.utilities;
# MAGIC CREATE TABLE IF NOT EXISTS metadata_versionColumns
# MAGIC    (tableName      STRING,
# MAGIC     version        int,
# MAGIC     dateUpdate     TIMESTAMP
# MAGIC     size           float,
# MAGIC 
# MAGIC     operation      STRING,
# MAGIC     notebook       STRING,
# MAGIC     job            STRING,
# MAGIC     cluster        STRING,
# MAGIC     affectedRows   int,
# MAGIC 
# MAGIC     column         STRING,
# MAGIC     maxValue       STRING,
# MAGIC     minValue       STRING,
# MAGIC     nullsCount     int,
# MAGIC     notNullsCount  int,
# MAGIC     );

# COMMAND ----------

# MAGIC %sql
# MAGIC USE beliv_dev.utilities;
# MAGIC --drop table if exists metadata_tables;
# MAGIC --drop table if exists metadata_versionColumns;
