# Databricks notebook source
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pandas
# MAGIC %pip install xlrd

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
from pyspark.sql.functions import lit
from datetime import time as dtime
import requests, uuid, json
import pandas as pd
import numpy as np
import warnings
import logging
import calendar
import time
import io
import os
# Variables
from generales import AzureConnection
from generales import GlobalLog
warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_NAME            =os.environ.get('DLBELIVDATA_NAME')
    DLBELIVDATA_KEY_CONNECTION  =os.environ.get('DLBELIVDATA_KEY_CONNECTION')
    DLBELIVDATA_CONNECTION      =os.environ.get('DLBELIVDATA_CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     =os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME =os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    # RUTAS DISTRIBUIDORES
    DIRECCION_ALMACENAMIENTO= "no_cbc/reporte_de_ventas"
    china =f"{DIRECCION_ALMACENAMIENTO}/china/"
    # TABLA ALMACENAMIENTO
    CHINESE_TRANSLATION_TABLE="beliv_dev.utilities.chinese_translation"
    # TRANSLATION
    KEY_API_TRANSLATION = os.environ.get('KEY_API_TRANSLATION')
    

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='No CBC China')

GLOBALLOG.info(msg='Inicio de procesamiento de No CBC China',ignore=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conexiones

# COMMAND ----------

# MAGIC %md
# MAGIC #### Conexión para descarga y spark

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

spark.conf.set(f"fs.azure.account.key.{settings.DLBELIVDATA_NAME}.dfs.core.windows.net",settings.DLBELIVDATA_KEY_CONNECTION)
current_date = datetime.now().strftime("%Y-%m-%d")

# COMMAND ----------

# MAGIC %md
# MAGIC # Funciones

# COMMAND ----------

# MAGIC %md
# MAGIC ### Funciones para traducción

# COMMAND ----------

def isChinese(s):
    for c in s:
        if '\u4e00' <= c <= '\u9fa5':
            return True
    return False

def countChineseCaracters(df):
    count=0
    for col in df.columns:
        if df[col].dtype == object:
            for i in range(len(df[col])):
                if isChinese(df[col][i]):
                    count+=1
                if count==100:
                    break
    return count

def convertToDfMaped(df):
    df=df.astype(str)
    df_mapeado=pd.DataFrame(columns=['chinese_text','indice','tipo'])
    # primero, se crea un dataframe con los nombres de las columnas del df
    for col in range(len(df.columns)):
        df_columnas = pd.DataFrame({'chinese_text':df.columns[col],'indice':col,'tipo':'columna'},index=[col])
        df_mapeado=pd.concat([df_mapeado,df_columnas])
        notTranslate = False
        try:
            df[df.columns[col]].astype(float)
            notTranslate = True
        except Exception as e:
            try:
                df[df.columns[col]].astype('datetime64[ns]')
                notTranslate = True
            except Exception as e:
                pass
            pass
        if notTranslate:
            continue
        for row in range(len(df)):
            df_celdas = pd.DataFrame({'chinese_text':df.iloc[row,col],'indice':str(row)+','+str(col),'tipo':'celda'},index=[col])
            df_mapeado=pd.concat([df_mapeado,df_celdas])
    return df_mapeado

def dfTranslatedToOrigin(dfTranslated,dfOriginal):
    # 1. Las columnas originales se reemplazan por las traducidas
    columnsTranslated = dfTranslated[dfTranslated['tipo']=='columna']
    columnsTranslated.reset_index(drop=True,inplace=True)
    for col in range(len(columnsTranslated)):
        if columnsTranslated['chinese_text'][col] in dfOriginal.columns:
            dfOriginal.rename(columns={columnsTranslated['chinese_text'][col]:columnsTranslated['english_text'][col]},inplace=True)
    cellsTranslated = dfTranslated[dfTranslated['tipo']=='celda']
    cellsTranslated.reset_index(drop=True,inplace=True)
    # 2. Las celdas originales se reemplazan por las traducidas
    for row in range(len(cellsTranslated)):
        indice = cellsTranslated['indice'][row].split(',')
        valor = cellsTranslated['english_text'][row]
        dfOriginal.iloc[int(indice[0]),int(indice[1])] = valor
    return dfOriginal

# COMMAND ----------

# MAGIC %md
# MAGIC ### Api de Traducción

# COMMAND ----------

endpoint = "https://api.cognitive.microsofttranslator.com"
location = "eastus2"
constructed_url = endpoint + '/translate'

# traducción de español a ingles
params = {
    'api-version': '3.0',
    'from': 'zh-Hans',
    'to': ['en']
}

headers = {
    'Ocp-Apim-Subscription-Key': settings.KEY_API_TRANSLATION,
    'Ocp-Apim-Subscription-Region': location,
    'Content-type': 'application/json',
    'X-ClientTraceId': str(uuid.uuid4())
}

def translate(text):
    text = str(text).strip()
    if text == 'NaT' or text == 'N/A' or text == 'None' or text == 'NA':
        return pd.NaT
    try:
        text=float(text)
        return text
    except:
        pass
    body = [{
        'text': text
    }]
    request = requests.post(constructed_url, params=params, headers=headers, json=body)
    response = request.json()
    return response[0]['translations'][0]['text']

def translateColumn(df, column,assignColumn):
    print("Traduciendo columna: " + column)
    df[assignColumn] = df[column].apply(translate)
    return df 

# COMMAND ----------

# MAGIC %md
# MAGIC # Limpieza

# COMMAND ----------

def main(df_entrada,file_type):
    if "header" == file_type:
        # dividir la columna "Payment method" en 3 columnas, el nombre de la columna se encuentra antes de ":" y el valor despues de ":", las columnas se separan por ","
        if "支付详情" in df_entrada.columns:
            df_entrada["支付详情"] = df_entrada["支付详情"].apply(lambda x: str(x).split("，"))
            df_entrada["支付详情"] = df_entrada["支付详情"].apply(lambda x: [str(i).split("：") for i in x])
            # Nuevas columnas: "Payment method","payment order number","amout"
            df_entrada["支付方式"] = df_entrada["支付详情"].apply(lambda x: x[0][1])
            df_entrada["支付单号"] = df_entrada["支付详情"].apply(lambda x: x[1][1])
            df_entrada["金额"] = df_entrada["支付详情"].apply(lambda x: x[2][1])
            df_entrada.drop(columns=["支付详情"],inplace=True)
            df_entrada.reset_index(drop=True,inplace=True)
    # copy df_entrada
    # 1. Se estandarizan los valores nulos para dejar datos mas limpios
    df_entrada=df_entrada.replace('="null"',np.nan)
    df_entrada=df_entrada.replace('=""',np.nan)
    df_entrada=df_entrada.replace("'null",np.nan)
    df_entrada=df_entrada.replace('="','',regex=True)
    df_entrada=df_entrada.replace('"$',"",regex=True)
    # 0.5 Copia de archivo orginal para no sobreescribir infomación que no se necesite traducir
    df_original = df_entrada.copy()
    df_entrada=df_entrada.replace('No:',"",regex=True)
    print("1. ")
    # 2. Se convierte el dataframe a un dataframe mapeado con las columnas que tienen caracteres chinos
    dfToConvert=convertToDfMaped(df_entrada)
    dfToConvert=dfToConvert.reset_index(drop=True)
    print("2. ")
    # 3. De las columnas que tienen caracteres chinos, se filtran las que no son traducibles
    dfToConvert['containsChinese']=dfToConvert['chinese_text'].apply(lambda x: isChinese(x))
    dfTranslated=dfToConvert[dfToConvert['containsChinese']==True]
    print("3. ")
    # 4. Se quitan todas las filas que sean duplicadas y tener solo valores nulos
    toTranslate=dfTranslated[['chinese_text']].drop_duplicates()
    toTranslate=toTranslate.sort_values(by=['chinese_text'])
    print("4. ")
    # 5. Se lee la tabla que contiene las traducciones
    sparkChineseTranslation = spark.sql(f"select chinese_text,english_text from {settings.CHINESE_TRANSLATION_TABLE}")
    dfChineseTranslation = sparkChineseTranslation.toPandas()
    print("5. ")
    # 6. Se hace un merge de la tabla de traducciones con los valores a traducir
    toTranslate = toTranslate.merge(dfChineseTranslation,how='left',left_on='chinese_text',right_on='chinese_text')
    print("6. ")
    # 7. Se filtran las traducciones que no se encontraron
    notTranslated = toTranslate[toTranslate['english_text'].isnull()]
    print("7. ")
    # 8. Se traducen los valores que no se encontraron
    notTranslated = translateColumn(notTranslated,'chinese_text','english_text')
    print("8. ")
    # 9. Se unen las traducciones encontradas con las traducciones nuevas
    toTranslate = toTranslate[toTranslate['english_text'].notnull()]
    toTranslate = toTranslate.append(notTranslated[['chinese_text','english_text']])
    print("9. ")
    # 10. Las nuevas traducciones se guardan en la tabla de traducciones
    if notTranslated.shape[0]>0:
        print("|-> Textos no traducidos: ",notTranslated.shape)
        notTranslated = spark.createDataFrame(notTranslated)
        notTranslated = notTranslated.withColumn("ingest_date", lit(current_date))
        notTranslated = notTranslated.withColumn("ingest_date", notTranslated["ingest_date"].cast("date"))
        notTranslated.write.format("delta").mode("append").saveAsTable(settings.CHINESE_TRANSLATION_TABLE)
    print("10. ")
    # 11 Se hace un merge de las traducciones con el dataframe mapeado
    dfTranslated = dfTranslated.merge(toTranslate,how='left',left_on='chinese_text',right_on='chinese_text')
    print("11. ")
    # 12 Se convierte el dataframe mapeado a un dataframe con las columnas traducidas
    df_original=dfTranslatedToOrigin(dfTranslated,df_original)
    print("12. ")
    if file_type == "detail":
        df_original.rename(columns={"Master order buyer message":"Buyer message",
                                    "Master order notes":"Order notes",
                                    "Master order number":"Order number",
                                    "Item Id","id"},inplace=True)
        df_original.drop(columns=["Tracking number",
                                  #"Master order number",
                                  "Order creation time",
                                  "Order payment time",
                                  "Order status",
                                  "Payment payable by the buyer",
                                  "Payment tracking number",
                                  "Logistics companies",
                                  "Master order buyer message",
                                  "Master order notes",
                                  "Phased order information",
                                  "Shipping time",
                                  "The amount actually paid by the buyer"],inplace=True,errors='ignore')
        df_original.columns = "item_" + df_original.columns
    # rename all columns convert to lower
    df_original.columns = df_original.columns.str.lower()
    # replace space for _
    df_original.columns = df_original.columns.str.replace(' ','_')
    # replace: '-' for '_'
    df_original.columns = df_original.columns.str.replace('-','_')
    # replace : for ''
    df_original.columns = df_original.columns.str.replace(':','')
    # if in columns
    return df_original
    """
    limpieza=No_CBC()
        df_nocbc= limpieza.funcion_limpieza(df_entrada,diccionario,sourceOrigin,file_name,fechaPath)
        print('salida shape : '+ str(df_nocbc.shape))
        print('outputPath: '+'zona-procesados/'+ str(filename))
        if 'sales_date' in df_nocbc.columns:
            df_nocbc['year']=df_nocbc['sales_date'].dt.year
            df_nocbc = df_nocbc.applymap(lambda x: x.upper() if type(x) is str else x)
        return df_nocbc
    else:
        print("Posiblemente la inserción de una carpeta")
    """

# COMMAND ----------

# MAGIC %md
# MAGIC # Lectura automatizada

# COMMAND ----------

Dias=5
lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.china,extension='csv')
for file in lista:
    print('________   ' + file+ '   ________')
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,encoding="gb2312")
    if "OrderList" in file:
        df_china = main(lecture,"header")
    if "OrderDetailList" in file:
        df_china = main(lecture,"detail")
    print(str(file.split('.')[0]).replace(' ',''))
    azureConnection.upload_dataframe(df_china,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

df_china
