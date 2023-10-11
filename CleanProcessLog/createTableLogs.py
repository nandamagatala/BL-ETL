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
# MAGIC CREATE TABLE IF NOT EXISTS execution_logs
# MAGIC    (log_timestamp STRING,
# MAGIC     zone          STRING,
# MAGIC     origin        STRING,
# MAGIC     source        STRING,
# MAGIC     type          STRING,
# MAGIC     file          STRING,
# MAGIC     content       STRING,
# MAGIC     is_started    BOOLEAN,
# MAGIC     is_ended      BOOLEAN,
# MAGIC     is_completed  BOOLEAN,
# MAGIC     state_txt     STRING,
# MAGIC     duration      FLOAT,
# MAGIC     date_complete STRING,
# MAGIC     date          TIMESTAMP,
# MAGIC     year          INT,
# MAGIC     percentage    FLOAT
# MAGIC     );

# COMMAND ----------

# MAGIC %sql
# MAGIC USE beliv_prd.utilities;
# MAGIC CREATE TABLE IF NOT EXISTS execution_logs_status
# MAGIC     (source                          STRING,
# MAGIC      `zona-crudos_log_timestamp`     STRING,
# MAGIC      `zona-crudos_date_complete`     STRING,
# MAGIC      `zona-crudos_percentage`        FLOAT,
# MAGIC      `zona-procesados_log_timestamp` STRING,
# MAGIC      `zona-procesados_date_complete` STRING,
# MAGIC      `zona-procesados_percentage`    FLOAT,
# MAGIC      `zona-resultados_log_timestamp` STRING,
# MAGIC      `zona-resultados_date_complete` STRING,
# MAGIC      `zona-resultados_percentage`    FLOAT,
# MAGIC      `otros_log_timestamp`           STRING,
# MAGIC      `otros_date_complete`           STRING,
# MAGIC      `otros_percentage`              FLOAT,
# MAGIC      ingest_date                     DATE
# MAGIC     )

# COMMAND ----------

# MAGIC %sql
# MAGIC USE beliv_prd.utilities;
# MAGIC CREATE TABLE IF NOT EXISTS logs_horarios
# MAGIC     ( pmo            STRING,
# MAGIC       project        STRING,
# MAGIC       source         STRING,
# MAGIC       zone           STRING,
# MAGIC       periodicity    STRING,
# MAGIC       execution_date TIMESTAMP
# MAGIC     )

# COMMAND ----------

# MAGIC %sql
# MAGIC USE beliv_prd.utilities;
# MAGIC drop table if exists logs_horarios;
# MAGIC drop table if exists execution_logs;
# MAGIC drop table if exists execution_logs_status;

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from logs_horarios;
# MAGIC delete from execution_logs;
# MAGIC delete from execution_logs_status;
