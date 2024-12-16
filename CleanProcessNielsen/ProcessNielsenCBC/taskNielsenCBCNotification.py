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
    DLBELIVDATA_CONNECTION_SFTP = "DefaultEndpointsProtocol=https;AccountName=sftpcontaineraz;AccountKey=YGD8zAiYlxBejAWcoXtZMsu6Asvc7pm9s4JcunmPt4xYOec2OUDk5zGgyIPl4qNMuM+DT/uxjK54+AStB/3GMQ==;EndpointSuffix=core.windows.net"
    # CONTENEDORES
    SFTP_CONTAINER_NAME   = "nielsencbc"#os.environ.get('SFTP_CONTAINER_NAME')
    # INSTANCIA DE DESARROLLO
    CATALOG = dbutils.secrets.get(scope=env_mode, key='CATALOG-DB')

settings = Settings()

# COMMAND ----------

# Conexión a procesados para descargar del almacenamiento SFTP
azConnectionSftp = AzureConnection(settings.DLBELIVDATA_CONNECTION_SFTP)
azConnectionSftp.connect()

# COMMAND ----------

files_base_gz = azConnectionSftp.blobs_from(
    container=settings.SFTP_CONTAINER_NAME,
    basePath="/",
    extension="gz")

# COMMAND ----------

txt_print= "El dia de hoy se han cargado los siguientes archivos para Nielsen CBC: "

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
    ,"NielsenCBCDataEntry"
    ,SendAutomatedEmail.Event.SUCCESS.value)

# COMMAND ----------

send_email.addHTML(SendAutomatedEmail.Section.SUCCESS.value,txt_print)

# COMMAND ----------

if len(files_base_gz) > 0:
    send_email.sendEmail()
