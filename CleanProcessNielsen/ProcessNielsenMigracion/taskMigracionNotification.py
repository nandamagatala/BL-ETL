# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install msal
%pip install pandas
%pip install openpyxl
%pip install requests
%pip install Office365-REST-Python-Client
%pip install azure-identity azure-keyvault-secrets
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from sendautomatedemail import SendAutomatedEmail
from azureconnection import AzureConnection
from datetime import date, timedelta
import warnings
import os
warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # ENVIRONMENT
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
    # STORAGE CLOUD
    DLBELIVDATA_CONNECTION    = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')
    # CONTENEDORES
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
    SHARE_CONTAINER_NAME  = "share"#os.environ.get('SHARE_CONTAINER_NAME')
    # INSTANCIA DE DESARROLLO
    CATALOG = dbutils.secrets.get(scope=env_mode, key='CATALOG-DB')

settings = Settings()

# COMMAND ----------

# Conexión a procesados para cargar a procesados
azConnection = AzureConnection(settings.DLBELIVDATA_CONNECTION)
azConnection.connect()

# COMMAND ----------

files_base_gz = azConnection.blobs_from(
    container=settings.SHARE_CONTAINER_NAME,
    basePath="/",
    extension="gz")

# COMMAND ----------

txt_print= "El dia de hoy se han cargado datos en las carpetas: "

txt_print += "<font color='green'>"
for i in files_base_gz:
    txt_print+=i
    if i != files_base_gz[-1]:
        txt_print+=", "
txt_print+="</font>"

# COMMAND ----------

send_email = SendAutomatedEmail(
     dbutils.secrets.get(scope=settings.env_mode, key='TENANT-ID-APPLICATION-KV')
    ,dbutils.secrets.get(scope=settings.env_mode, key='CLIENT-ID-APPLICATION-KV')
    ,dbutils.secrets.get(scope=settings.env_mode, key='CLIENT-SECRET-APPLICATION-KV')
    ,"NielsenMigracionDataEntry"
    ,SendAutomatedEmail.Event.SUCCESS.value)

# COMMAND ----------

send_email.addHTML(SendAutomatedEmail.Section.SUCCESS.value,txt_print)

# COMMAND ----------

if len(files_base_gz) > 0:
    send_email.sendEmail()
