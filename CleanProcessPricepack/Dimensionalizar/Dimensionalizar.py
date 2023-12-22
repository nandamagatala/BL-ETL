# Databricks notebook source
# MAGIC %run ./SaveProcessToSharepointList

# COMMAND ----------

from pyspark.sql.functions import monotonically_increasing_id

table = "beliv_prd.syndicated_data.stg_pricepack_app" 

# Extract unique countries
dimensions = {
    'country':{'dimension':'country', 'sharepoint':'Pricepack Country', 'df':None}
    , 'channel': {'dimension':'channel', 'sharepoint':'Pricepack Channel', 'df':None}
    , 'supply_chain': {'dimension':'supply_chain', 'sharepoint':'Pricepack Supply Chain','df':None}
    , 'category':{'dimension':'category', 'sharepoint':'Pricepack Category','df':None}
    , 'brand': {'dimension':'brand', 'sharepoint':'Pricepack Brand', 'df':None}
    , 'producer': {'dimension':'producer', 'sharepoint':'Pricepack Producer', 'df':None}
    , 'packaging': {'dimension':'packaging', 'sharepoint':'Pricepack Packaging', 'df':None}
}



# COMMAND ----------

def get_dimension(dimension):
    df_dimension = spark.sql(f"SELECT DISTINCT UPPER({dimension}) as {dimension} FROM {table} where country ='GUATEMALA'")

    # Add an auto-incremental ID
    df_dimension = df_dimension.withColumn(f'{dimension}_id', monotonically_increasing_id())
    return df_dimension

# COMMAND ----------

 
for key, value in dimensions.items():
    df = get_dimension(value['dimension'])
    dimensions[key]['df'] = df.sort(value['dimension'])


# COMMAND ----------

df_fact = spark.sql(f"SELECT * FROM {table} where country ='GUATEMALA'")


# COMMAND ----------

import pyspark.sql.functions as f
for key, value in dimensions.items():
    df_fact = df_fact.withColumn(value['dimension'], f.upper(f.col(value['dimension'])))
    df_fact = df_fact.join(value['df'], [key], "left")


# COMMAND ----------

import os
import sys
from datetime import datetime

# COMMAND ----------

url = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
actual_date = datetime.today().strftime('%Y/%m/%d')
save_process = SaveProcessToSharepointList(url, client_id, client_secret, actual_date)
save_process.configureClientContext()

# COMMAND ----------

list_title = os.environ.get('PRICEPACK_LIST_TITLE')
print(list_title)

for key, value in dimensions.items():
    sharepoint_list = save_process.getList(value['sharepoint'])
    df = dimensions[key]['df']
    items_per_batch = 10
    save_process.deleteFromList(sharepoint_list, f"")
    save_process.insertIntoList(sharepoint_list, df, items_per_batch)


# COMMAND ----------

df_brands_producer=df_fact.select('producer','brand', 'producer_id', 'brand_id').distinct()

# COMMAND ----------

sharepoint_list = save_process.getList('Pricepack Brand Producer')
df = df_brands_producer.sort('producer','brand')
items_per_batch = 10
save_process.deleteFromList(sharepoint_list, f"")
save_process.insertIntoList(sharepoint_list, df, items_per_batch)

# COMMAND ----------


