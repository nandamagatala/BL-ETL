# Databricks notebook source
import os
import pandas as pd
from datetime import date
from pyspark.sql.functions import *
from pyspark.sql.types import StringType

# COMMAND ----------

key_connection_datalake = os.environ.get('DLBELIVDATA_KEY_CONNECTION')
MBEWTableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/MBEW_Valoracion_Materiales/" + str(date.today().year) + "/" + str(date.today().month) + "/" + '29' + "/"
T030TableOrigin = "abfss://zona-crudos@dlbelivdataprod.dfs.core.windows.net/SAP/SAP_ECC/T030_Tabla_de_cuentas_estandar_agrupadas/" + str(date.today().year) + "/" + date.today().strftime("%m") + "/01/"

# COMMAND ----------

spark.conf.set("fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net", key_connection_datalake)

# COMMAND ----------

df_mbew = spark.read.load(MBEWTableOrigin, format='parquet', header=True)
df_t030 = spark.read.load(T030TableOrigin, format='parquet', header=True)

# COMMAND ----------

df_mbew = df_mbew.select(col("BWKEY"), col("MATNR"), col("LBKUM"), col("VERPR"), col("STPRS"), col("SALK3"),col("BKLAS"), col("TIMESTAMP"))
print(df_t030.count())
df_t030 = df_t030.filter(df_t030.KTOSL == "BSX")
print(df_t030.count())
df_t030 = df_t030.select(col("KTOPL"), col("BWMOD"), col("BKLAS"), col("KONTS"))

# COMMAND ----------

df_mbew = df_mbew.dropDuplicates(["MATNR","BWKEY", "LBKUM"])

df_mbew.groupby("TIMESTAMP", "BWKEY").count().sort(col("count").desc()).show()

# COMMAND ----------

pd.to_datetime(f"{str(col('TIMESTAMP'))[:4]}/{str(col('TIMESTAMP'))[4:6]}/{str(col('TIMESTAMP'))[6:8]}")

# COMMAND ----------

#conditions = when(col("TIMESTAMP") > 0, pd.to_datetime(f"{str(col('TIMESTAMP'))[:4]}/{str(col('TIMESTAMP'))[4:6]}/{str(col('TIMESTAMP'))[6:8]}")).otherwise("")
#df_spark = df_mbew.withColumn("date", conditions)
df_spark = df_mbew.toPandas()
df_spark['date'] = [pd.to_datetime(x[:4] + "/" + x[4:6] + "/" + x[6:8]) for x in df_spark['TIMESTAMP']]
df_spark.head()

# COMMAND ----------

df_spark = df_mbew.withColumn("TIMESTAMP",df_mbew.TIMESTAMP.cast(StringType()))

conditions = when(col("TIMESTAMP") != '0E-18', concat(col('TIMESTAMP')[0:4], lit('/'), col('TIMESTAMP')[5:2], lit('/'), col('TIMESTAMP')[7:2])).otherwise("0")
df_spark = df_spark.withColumn("date", conditions)

df_spark = df_spark.withColumn("date_2",to_date(col("date"), "yyyy/MM/dd"))

# COMMAND ----------

df_spark.filter(df_spark.TIMESTAMP == '0E-18').show(vertical = True)

# COMMAND ----------

df_spark = df_mbew.withColumn("date",to_date(col("TIMESTAMP"), "YYYYMMDDhhmmss"))
df_spark.show(vertical=True)

# COMMAND ----------

pd.set_option("display.max_columns", None)
df_mbew.filter((df_mbew.MATNR  == "BA000351") & (df_mbew.BWKEY  == "EC01") ).toPandas()

# COMMAND ----------

df_t001 = spark.sql('select organization_code, currency_code, chart_account from beliv_prd.catalogs.vw_organization_beliv_latest')
df_t001k = spark.sql('''select
  valuation_area,
  organization_code,
  valuation_grouping_code
from
  beliv_prd.catalogs.relation_location_organization_beliv
where
  ingest_date = (
    select
      max(ingest_date)
    from
      beliv_prd.catalogs.relation_location_organization_beliv
  );''')

# COMMAND ----------

df_fusion = df_mbew.join(df_t001k, df_mbew.BWKEY == df_t001k.valuation_area, how='left')
df_fusion = df_fusion.join(df_t001, df_fusion.organization_code == df_t001.organization_code, how='left')


# COMMAND ----------

df_fusion.count()

# COMMAND ----------

df_fusion.show(n=2, truncate=False, vertical=True)

# COMMAND ----------

df_fusion = df_fusion.join(df_t030, (df_fusion["chart_account"] == df_t030["KTOPL"]) & ( df_fusion["valuation_grouping_code"] == df_t030["BWMOD"]) & ( df_fusion["BKLAS"] == df_t030["BKLAS"]), how='left')

# COMMAND ----------

df_fusion.count()

# COMMAND ----------

df_fusion.show(n=2, truncate=False, vertical=True)

# COMMAND ----------

df_t030.groupby("KTOPL", "BWMOD", "BKLAS").count().sort(col("count").desc()).show()

# COMMAND ----------

df_t030.filter((df_t030.KTOPL  == "CAPC") & (df_t030.BWMOD  == "0003") & (df_t030.BKLAS  == "6540")).show()

# COMMAND ----------


