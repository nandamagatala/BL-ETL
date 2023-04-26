# Databricks notebook source
# MAGIC %pip install pandas
# MAGIC %pip install cron-converter
# MAGIC %pip install openpyxl

# COMMAND ----------

import pandas as pd
import os
import io

from cron_converter import Cron
from datetime import datetime, date
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File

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

url = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
file_url = "/sites/BelivData/Shared%20Documents/DATA/DATA/Documentos%20reportes%20LOGS/horarios_de_ejecuci%C3%B3n_fuentes.xlsx"
file_data = get_file_sharepoint(url, client_id, client_secret, file_url, 'horarios_de_ejecución_fuentes.xlsx')
horarios_df = pd.read_excel(file_data, sheet_name=0)

# COMMAND ----------

horarios_df = horarios_df.astype(str)

horarios_df['cron_sintax'] = horarios_df[['MINUTO', 'HORA', 'DÍA DEL MES', 'MES DEL AÑO', 'DÍA DE LA SEMANA']].agg(' '.join, axis=1) 

# COMMAND ----------

horarios_df.head()

# COMMAND ----------

cron_instance = Cron()
reference_now = datetime.now()
reference_next_month = pd.to_datetime(reference_now) + pd.DateOffset(months=1)

horarios_new_df = pd.DataFrame(columns=['pmo', 'project', 'source', 'zone', 'periodicity', 'execution_date'])

for id, row in horarios_df.iterrows():
     try:
         cron_instance.from_string(row['cron_sintax'])
     except:
         print(row['cron_sintax'])
         continue
    schedule = cron_instance.schedule(reference_now)
    date = pd.to_datetime(schedule.next().isoformat())
    while date < reference_next_month:
        horarios_new_df = horarios_new_df.append({'pmo': row['PMO'],
                                                  'project': row['PROYECTO'],
                                                  'source': row['FUENTE'],
                                                  'zone': row['ZONA'],
                                                  'periodicity': row['Periodicidad'],
                                                  'execution_date': date},
                                                 ignore_index=True)
        #print(row['PMO'] + '-' + row['PROYECTO'] + '-' + row['FUENTE'] + '-' + row['ZONA'] + '-' + row['Periodicidad'] + '-' + str(date))
        date = pd.to_datetime(schedule.next().isoformat())
horarios_new_df.head()

# COMMAND ----------

df_spark = spark.createDataFrame(horarios_new_df)
df_spark.show()

# COMMAND ----------

table = f"abfss://logs@dlbelivdataprod.dfs.core.windows.net/horarios/"
spark.conf.set("fs.azure.account.key.dlbelivdataprod.dfs.core.windows.net",os.environ.get('DLBELIVDATA_CONNECTION'))
try:
    df_spark.write.format("delta").mode("append").save(table)
except Exception as e:
    print(e)
