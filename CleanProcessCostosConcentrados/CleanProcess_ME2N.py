# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install openpyxl
%pip install pandas
%pip install fsspec
%pip install xlrd
%pip install beautifulsoup4
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from bs4 import BeautifulSoup
import pandas as pd
import warnings
import io
import os
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
pd.set_option('display.max_columns', None)
warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # ENVIRONMENT
    DIAS = 2
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
        DIAS = int(os.environ.get('DIAS_A_REVISAR'))
    except:
        env_mode = "kvBelivDataProd"
    # STORAGE CLOUD
    DLBELIVDATA_NAME           = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-NAME')
    DLBELIVDATA_KEY_CONNECTION = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-KEY-CONNECTION')
    DLBELIVDATA_CONNECTION     = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
    LOG_FILE      = os.environ.get('LOG_FILE')
    # PATH
    sap_me2n_path = "SAP/SAP_ECC/ME2N_doc_compra/"

settings = Settings()

GLOBALLOG = GlobalLog(filename="DOCUMENTOS ME2N",
                      fuente='DOCUMENTOS ME2N',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento de documentos de compra ME2N', ignore=False)

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
	azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
	azureConnection.connect()
except Exception as e:
	GLOBALLOG.error(msg=f'Error trying to connect to azure: ' + str(e),optExcInfo=True)

# COMMAND ----------

columns_selected = ['Doc.compr','Pos','Proveedor/Centro_suministrador','OrgC',
                    'Material','Texto_breve','Fecha_doc','Ce','Alm','Cantidad_ump','UMP',
                    'Cantidad','UMA','Prc.neto','Mon','Valor_neto','Soc']

columns_new_names = {
    'Doc.compr':'document',
    'Pos':'position',
    'Alm':'almacen',
    'codigo_proveedor':'codigo_proveedor',
    'Material':'sku_code',
    'Texto_breve':'sku_description',
    'Fecha_doc':"document_date",
    'Cantidad_ump':"cantidad_ump",
    'Cantidad':"cantidad_uma",
    'Prc.neto':"precio_unitario",
    'Mon':"moneda",
    'Valor_neto':'total',
    'Soc':'soc'
}

def cleanHtmlFile(lecture):
    data = []
    data_index={}
    headers = True
    soup = BeautifulSoup(lecture, 'html.parser')
    tables = soup.find_all("tbody")
    for table in tables:
        count = 0
        if count >3:
            break
        rows = table.find_all('tr')
        if len(rows) == 0:
            continue

        for row in rows:
            columns = row.find_all('td')
            tmp_data = {}
            if count == 0 and headers:
                columns_name = [column.get_text(strip=True).replace(u'\xa0', u'_').replace("Nº","No").replace("ó","o").replace("í","i").rstrip(".") for column in columns]
                columns_name[columns_name.index("Cantidad")] = 'Cantidad_ump'
                data_index = {i:columns_name.index(i) for i in columns_selected}
                headers = False
            elif count > 0:
                raw_data = [column.get_text(strip=True).replace(u'\xa0', u' ') for column in columns]
                tmp_data = {key:raw_data[value] for key, value in data_index.items()}
                tmp_data['UMP'] = "CS" if tmp_data['UMP']=='CJ' else tmp_data['UMP']
                data.append(tmp_data)
            count += 1

    font_table = soup.find_all('font')
    for i in font_table:
        rows = i.find_all("span")
        if len(rows) < 2:
            continue

        for row in rows:
            string_data = row.get_text(strip=True).strip("|")
            array_data = string_data.split("|")
            if len(array_data) < 2:
                continue
            tmp_data = {key:array_data[value].replace(u'\xa0', u' ') for key, value in data_index.items()}
            try:
                int(tmp_data['Pos'])
                data.append(tmp_data)
            except:
                print("skip: ->", tmp_data)
        
    print(len(data))
    if len(data) > 0:
        df = pd.DataFrame(data)
        df[['codigo_proveedor','nombre_proveedor']] = df['Proveedor/Centro_suministrador'].str.split('     ',expand=True)
        df = df.drop(columns=['Proveedor/Centro_suministrador','nombre_proveedor'])
        df['Cantidad_ump'] = df['Cantidad_ump'].str.replace(",","")
        df['Cantidad'] = df['Cantidad'].str.replace(",","")
        df['Valor_neto'] = df['Valor_neto'].str.replace(",","")
        df['Fecha_doc']=df['Fecha_doc'].apply(pd.to_datetime, format="%d.%m.%Y").dt.date
        df = df.rename(columns=columns_new_names)
        return df
    
    return None

# COMMAND ----------

lista = azureConnection.blobs_from(dias=settings.DIAS,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.sap_me2n_path,extension='htm')
for file in lista:
    print('_________   ' + file+ '   __________')
    lecture = azureConnection.download_in_memory(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    df = cleanHtmlFile(lecture)
    display(df)
    print(file.split('.')[0])
    file_name = file.split('.')[0].replace(" ","_").replace(",","")
    print(file_name)
    azureConnection.upload_dataframe(df,file_name,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento de documentos de compra ME2N', ignore=False)
