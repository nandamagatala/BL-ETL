# Databricks notebook source
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install msoffcrypto-tool
# MAGIC %pip install pandas
# MAGIC %pip install openpyxl
# MAGIC %pip install fsspec
# MAGIC %pip install xlrd
# MAGIC %pip install msoffcrypto-tool

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
from pyspark.sql.functions import lit
import requests, uuid, json
import pandas as pd
import numpy as np
import warnings
import logging
import calendar
import fsspec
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
    DICCIONARIO = "no_cbc/reporte_de_ventas/diccionario/"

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
    #print(df.columns)
    for col in range(len(df.columns)):
        #print("1. ", col)
        df_columnas = pd.DataFrame({'chinese_text':df.columns[col],'indice':col,'tipo':'columna'},index=[col])
        df_mapeado=pd.concat([df_mapeado,df_columnas])
        notTranslate = False
        #print("2. ", col)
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
        #print("3. ", col)
        if notTranslate:
            continue
        #print("4. ", col)
        for row in range(len(df)):
            df_celdas = pd.DataFrame({'chinese_text':df.iloc[row,col],'indice':str(row)+','+str(col),'tipo':'celda'},index=[col])
            df_mapeado=pd.concat([df_mapeado,df_celdas])
    return df_mapeado

def dfTranslatedToOrigin(dfTranslated,dfOriginal,language):
    # 1. Las columnas originales se reemplazan por las traducidas
    columnsTranslated = dfTranslated[dfTranslated['tipo']=='columna']
    columnsTranslated.reset_index(drop=True,inplace=True)
    for col in range(len(columnsTranslated)):
        if columnsTranslated['chinese_text'][col] in dfOriginal.columns:
            dfOriginal.rename(columns={columnsTranslated['chinese_text'][col]:columnsTranslated[language][col]},inplace=True)
    cellsTranslated = dfTranslated[dfTranslated['tipo']=='celda']
    cellsTranslated.reset_index(drop=True,inplace=True)
    # 2. Las celdas originales se reemplazan por las traducidas
    for row in range(len(cellsTranslated)):
        indice = cellsTranslated['indice'][row].split(',')
        valor = cellsTranslated[language][row]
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
    #print("Traduciendo columna: " + column)
    df[assignColumn] = df[column].apply(translate)
    return df 

# COMMAND ----------

# MAGIC %md
# MAGIC # Limpieza

# COMMAND ----------

distinct_orders = spark.sql("""SELECT DISTINCT order_number from beliv_prd.commercial.chinese_sales""")
distinct_orders = distinct_orders.toPandas()

# COMMAND ----------

def main(df_entrada,file_type,language):
    global distinct_orders
    
    # Función para eliminar caracteres no numéricos en una columna sin modificar el original
    def eliminar_no_numericos(columna):
        return columna.str.extract('(\d+)', expand=False)

    # Verificar si alguna de las columnas está presente en df_entrada.columns
    if '订单编号' in df_entrada.columns:
        df_entrada_temp = df_entrada.copy()  # Crear una copia para no modificar el original
        df_entrada_temp['订单编号2'] = eliminar_no_numericos(df_entrada_temp['订单编号'].astype(str))
        filas_originales = df_entrada.shape[0]
        print(f"Filas originales: {filas_originales}")
        df_entrada_temp = df_entrada_temp.loc[~df_entrada_temp['订单编号2'].isin(distinct_orders['order_number'])]
        filas_eliminadas = filas_originales - df_entrada_temp.shape[0]
        del df_entrada_temp['订单编号2']
        df_entrada = df_entrada_temp
        print(f"Filas con order numbers ya existentes: {filas_eliminadas}")
        print(f"Filas a cargar: {df_entrada_temp.shape[0]}")
        
    elif '主订单编号' in df_entrada.columns:
        df_entrada_temp = df_entrada.copy()  # Crear una copia para no modificar el original
        df_entrada_temp['主订单编号2'] = eliminar_no_numericos(df_entrada_temp['主订单编号'].astype(str))
        filas_originales = df_entrada.shape[0]
        print(f"Filas originales: {filas_originales}")
        df_entrada_temp = df_entrada_temp.loc[~df_entrada_temp['主订单编号2'].isin(distinct_orders['order_number'])]
        filas_eliminadas = filas_originales - df_entrada_temp.shape[0]
        del df_entrada_temp['主订单编号2']
        df_entrada = df_entrada_temp
        print(f"Filas con order numbers ya existentes: {filas_eliminadas}")
        print(f"Filas a cargar: {df_entrada_temp.shape[0]}")

    else:
        print("DATAFRAME NO TIENE ESAS COLUMNAS") 
    
        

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

    if "预计送达时间" in df_entrada.columns:
        df_entrada["预计送达时间"] = df_entrada["预计送达时间"].str.replace("前送达", "").str.strip()
    df_entrada.rename(columns={"商品ID":"产品编号","货品ID":"文章编号"},inplace=True,errors='ignore')
    # copy df_entrada
    #print("1. ")
    # 1. Se estandarizan los valores nulos para dejar datos mas limpios
    df_entrada=df_entrada.replace('="null"',np.nan)
    df_entrada=df_entrada.replace('=""',np.nan)
    df_entrada=df_entrada.replace("'null",np.nan)
    df_entrada=df_entrada.replace('="','',regex=True)
    df_entrada=df_entrada.replace('"$',"",regex=True)
    #print("2. ")
    # 2. Copia de archivo orginal para no sobreescribir infomación que no se necesite traducir
    df_original = df_entrada.copy()
    df_entrada=df_entrada.replace('No:',"",regex=True)
    #print("3. ")
    # 3. Se convierte el dataframe a un dataframe mapeado con las columnas que tienen caracteres chinos
    dfToConvert=convertToDfMaped(df_entrada)
    dfToConvert=dfToConvert.reset_index(drop=True)
    #print("4. ")
    # 4. De las columnas que tienen caracteres chinos, se filtran las que no son traducibles
    dfToConvert['containsChinese']=dfToConvert['chinese_text'].apply(lambda x: isChinese(x))
    dfTranslated=dfToConvert[dfToConvert['containsChinese']==True]
    #print("5. ")
    # 5. Se quitan todas las filas que sean duplicadas y tener solo valores nulos
    toTranslate=dfTranslated[['chinese_text']].drop_duplicates()
    toTranslate=toTranslate.sort_values(by=['chinese_text'])
    #print("6. ")
    # 6. Se lee la tabla que contiene las traducciones
    sparkChineseTranslation = spark.sql(f"SELECT chinese_text,translation AS {language} FROM {settings.CHINESE_TRANSLATION_TABLE} WHERE language='{language}'")
    dfChineseTranslation = sparkChineseTranslation.toPandas()
    #print("7. ")
    # 7. Se hace un merge de la tabla de traducciones con los valores a traducir
    toTranslate = toTranslate.merge(dfChineseTranslation,how='left',left_on='chinese_text',right_on='chinese_text')
    #print("8. ")
    # 8. Se filtran las traducciones que no se encontraron
    notTranslated = toTranslate[toTranslate[language].isnull()]
    #print("9. ")
    # 9. Se traducen los valores que no se encontraron
    notTranslated = translateColumn(notTranslated,'chinese_text',language)
    #print("10. ")
    # 10. Se unen las traducciones encontradas con las traducciones nuevas
    toTranslate = toTranslate[toTranslate[language].notnull()]
    toTranslate = pd.concat([toTranslate,notTranslated[['chinese_text',language]]])
    #print("11. ")
    # 11. Las nuevas traducciones se guardan en la tabla de traducciones
    if notTranslated.shape[0]>0:
        print("|-> Textos no traducidos: ",notTranslated.shape)
        notTranslated.iteritems = notTranslated.items
        notTranslated = spark.createDataFrame(notTranslated)
        notTranslated = notTranslated.withColumn("ingest_date", lit(current_date))
        notTranslated = notTranslated.withColumn("ingest_date", notTranslated["ingest_date"].cast("date"))
        notTranslated = notTranslated.withColumnRenamed(language,"translation")
        notTranslated = notTranslated.withColumn("language", lit(language))
        notTranslated.write.format("delta").mode("append").saveAsTable(settings.CHINESE_TRANSLATION_TABLE)
    #print("12. ")
    # 12 Se hace un merge de las traducciones con el dataframe mapeado
    dfTranslated = dfTranslated.merge(toTranslate,how='left',left_on='chinese_text',right_on='chinese_text')
    #print("13. ")
    # 13 Se convierte el dataframe mapeado a un dataframe con las columnas traducidas
    df_original=dfTranslatedToOrigin(dfTranslated,df_original,language)
    #print("14. ")
    # 14 se renombran las columnas para poder hacer una union posterior
    #print(df_original)
    if file_type == "detail":
        df_original.rename(columns={"Master order buyer message":"Buyer message",
                                    "Master order notes":"Order notes",
                                    "Master order number":"Order number",
                                    "Item Id":"id"},inplace=True,errors='ignore')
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

Dias=3
lista_xlsx = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.china,extension='xlsx')
lista_xls = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.china,extension='xls')
lista_csv = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.china,extension='csv')

lista=lista_xlsx+lista_xls+lista_csv

for file in lista:
    try:
        password = file.split('/')[-1].split('PW：')[1].split('.')[0]
    except:
        try:
            password = file.split('/')[-1].split('pwd ')[1].split(').')[0]
        except:
            password=None
    print('________   ' + file+ '   ________')
    #print(password)

    if "tmall zig" in file.lower():
        lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,encoding="gb18030",password=password,sheet_name="exportorderdetaillist")
    else:
        lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,encoding="gb18030",password=password)

    #print(lecture.shape)
    if lecture is None:
        print("Archivo omitido")
        continue
    if "OrderList" in file:
        df_china = main(lecture,"header",language="english")
        #df_china = main(lecture,"header",language="spanish")
    elif "OrderDetailList" in file:
        df_china = main(lecture,"detail",language="english")
        #df_china = main(lecture,"detail",language="spanish")
    else:
        df_china = main(lecture,"another",language="english")
        #df_china = main(lecture,"another",language="spanish")
    print(str(file.split('.')[0]).replace(' ',''))
    if 'item_amount_of_refund' in df_china.columns:
        df_china['item_amount_of_refund'] = df_china['item_amount_of_refund'].replace('No refund requests',np.nan)
        df_china['item_amount_of_refund'] = df_china['item_amount_of_refund'].astype(float)
    if "talent_id" in df_china.columns:
        df_china['talent_id'] = df_china['talent_id'].astype(str)
    if "item_external_system_number" in df_china.columns:
        df_china['item_external_system_number'] = df_china['item_external_system_number'].astype(str)

    if len(df_china)>0:
        try:
            azureConnection.upload_dataframe(df_china,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)
        except:
            print("No data correcta")

# COMMAND ----------

lista = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.DICCIONARIO,extension='xlsx')
file = [x for x in lista if 'diccionario_china' in x][0]
print('________   ' + file+ '   ________')
lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
diccionario = lecture
diccionario = diccionario.rename(columns={'First item_product_attributes':'item_product_attributes','Quantity':'quantity','Combo name':'combo_name'})
diccionario['item_product_attributes'] = diccionario['item_product_attributes'].str.upper().str.strip()
diccionario['quantity'] = diccionario['quantity'].astype(int)
diccionario['combo_name'] = diccionario['combo_name'].str.upper().str.strip()
azureConnection.upload_dataframe(diccionario,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)


# COMMAND ----------


