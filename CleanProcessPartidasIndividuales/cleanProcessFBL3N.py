# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install beautifulsoup4
%pip install openpyxl
%pip install pandas
%pip install fsspec
%pip install xlrd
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
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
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
    sap_fbl3n_path ="SAP/SAP_ECC/partidas_individuales_ctacp/"

settings = Settings()

GLOBALLOG = GlobalLog(filename="PARTIDAS INDIVIDUALES",
                      fuente='PARTIDAS INDIVIDUALES',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento de Partidas Individuales', ignore=False)

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
	azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
	azureConnection.connect()
except Exception as e:
	GLOBALLOG.error(msg=f'Error trying to connect to azure: ' + str(e),optExcInfo=True)

# COMMAND ----------

def cleanXlsxFile(df):
    columns = {
        "Año":"year",
        "Período":"month",
        "Soc.":"organization_code",
        "Cuenta":"account",
        "Nº doc.":"document_code",
        "Cta.CP":"cta_cp",
        "Pos":"position_code",
        "Material":"sku_code",
        "Cantidad":"quantity",
        "UMB":"base_unit_measure",
        # Para el idioma ingles
        "Year":"year",
        "Period":"month",
        "CoCd":"organization_code",
        "Account":"account",
        "DocumentNo":"document_code",
        "Offst.acct":"cta_cp",
        "Itm":"position_code",
        "Material":"sku_code",
        "Quantity":"quantity",
        "BUn":"base_unit_measure"
    }
    
    df = df.rename(columns=columns)
    df['cta_cp'] = df['cta_cp'].astype(str)
    # Eliminar duplicados
    df = df.drop_duplicates()
    return df


column_names = [
    'year', 
    'month', 
    'organization_code', 
    'account', 
    'document_code', 
    'cta_cp', 
    'position_code', 
    'sku_code', 
    'quantity', 
    'base_unit_measure'
]

def cleanHtmlFile(lecture):
    data = []

    soup = BeautifulSoup(lecture, 'html.parser')

    columns_name = []
    headers = True
    tables = soup.find_all("tbody")
    for table in tables:
        count = 0
        rows = table.find_all('tr')
        for row in rows:
            columns = row.find_all("td")

            if count == 0 and headers:
                columns_name = [column.text.strip().replace(u'\xa0', u'_').replace("Nº","No").replace("ó","o").replace("í","i").rstrip(".") for column in columns]
                nums_columns = len(columns_name)
                headers = False
            elif count > 0:
                row_data = [column.text.strip().replace(u'\xa0', u' ') for column in columns]
                if len(row_data) > nums_columns:
                    row_data.pop(len(row_data) - 1)
                num_str = row_data[-2].replace(",","")
                
                if not num_str:
                    num = 0
                elif num_str[-1] == "-":
                    num = float(num_str[:-1]) * -1
                else:
                    num = float(num_str)
                row_data[-2] = num

                data.append(row_data)
            count += 1
        df = pd.DataFrame(data)
    df=df.drop_duplicates()
    # reset index
    df.reset_index(drop=True, inplace=True)

    df.columns = column_names
    return df

# COMMAND ----------

Dias=5
lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.sap_fbl3n_path,extension='xlsx')
for file in lista:
    print('_________   ' + file+ '   __________')
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    df = cleanXlsxFile(lecture)
    azureConnection.upload_dataframe(df,file.split('.')[0],settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

Dias=5

lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.sap_fbl3n_path,extension='htm')
for file in lista:
    print('_________   ' + file+ '   __________')
    lecture = azureConnection.download_in_memory(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    df = cleanHtmlFile(lecture)
    print(file.split('.')[0])
    azureConnection.upload_dataframe(df,file.split('.')[0],settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento de Partidas Individuales', ignore=False)
