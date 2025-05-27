# Databricks notebook source
# Modo de ejecución del notebook
ENV_MODE = dbutils.widgets.get("ENV_MODE")

# COMMAND ----------

# Token, repositorio y branch de LibraryTools para instalar
token = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-TOKEN")
repo = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-REPO")
branch = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-BRANCH")

# COMMAND ----------

# Instalación de librerías necesarias
%pip install azure-storage-blob
%pip install beautifulsoup4
%pip install openpyxl
%pip install pandas
%pip install fsspec
%pip install xlrd
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

# Proceso para importar librerías de Python
import io
import os
import time
import warnings
import pandas as pd
from bs4 import BeautifulSoup

# COMMAND ----------

# Proceso para importar librerías de LibraryTools
from librarytools import GlobalLog
from azureconnection import AzureConnection

# COMMAND ----------

# Instrucciones que desactivan warnings y el despliegue de dataframes demasiado grandes
pd.set_option("display.max_columns", None)
warnings.simplefilter("ignore")

# COMMAND ----------

# Conexión al data lake de Azure
dl_connection = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-CONNECTION")

# COMMAND ----------

# Variables de entorno de contenedores de Azure
in_container  = dbutils.secrets.get(scope=ENV_MODE, key='CRUDOS-CONTAINER-NAME')
out_container = dbutils.secrets.get(scope=ENV_MODE, key='PROCESADOS-CONTAINER-NAME')
log_container = dbutils.secrets.get(scope=ENV_MODE, key='LOG-CONTAINER')
log_file      = dbutils.secrets.get(scope=ENV_MODE, key='LOG-FILE')

# COMMAND ----------

# Path del cual obtener la información
sap_fbl3n_path = "SAP/SAP_ECC/partidas_individuales_ctacp/"

# COMMAND ----------

# Instancia de GlobalLog para registrar logs del proceso
log = GlobalLog(
    filename="PARTIDAS INDIVIDUALES",
    fuente="PARTIDAS INDIVIDUALES",
    dl_connection=dl_connection,
    log_container=log_container,
    log_file=log_file,
    zona="zona-procesados",
    origen="zona-crudos",
)

# COMMAND ----------

# Log del inicio de procesamiento de Partidas Individuales
log.info("Inicio de procesamiento de Partidas Individuales", ignore=False)

# COMMAND ----------

# Conexión a procesados para cargar a procesados
try:
	azure_connection = AzureConnection(dl_connection)
	azure_connection.connect()
except Exception as e:
	log.error(msg=f"Error trying to connect to azure: {e}", optExcInfo=True)

# COMMAND ----------

# Función para extraer el año de la columna Ejercicio/Período
def extract_year(value):
    if (pd.isnull(value)):
        return None
    value_str = str(value)
    if ("." in value_str):
        return value_str.split(".")[1]
    return value_str

# COMMAND ----------

# Función que transforma un solo valor
def convert_cell(value):
    try:
        # Intenta convertir a float
        float_val = float(value)
        # Intenta convertir a int (maneja posibles overflows si es necesario)
        int_val = int(float_val)
        return int_val
    except (ValueError, TypeError):
        # Si no es numérico, retorna el string o None
        if pd.isnull(value):
            return None
        return str(value)

# COMMAND ----------

# Función para extraer el período de la columna Ejercicio/Período
def extract_period(value):
    if (pd.isnull(value)):
        return None
    value_str = str(value)
    if ("." in value_str):
        return value_str.split(".")[0].lstrip("0")
    return value_str

# COMMAND ----------

# Función que limpia los archivos de Excel que entran con información de partidas
def cleanXlsxFile(df):

    # convertir todo el dataframe a string
    df = df.astype(str)

    # Conversión de la columna Ejercicio/Período a año y período para encajar con el esquema
    if ("Ejercicio/Período" in df.columns):
        df["Year"] = df["Ejercicio/Período"].apply(extract_year)
        df["Period"] = df["Ejercicio/Período"].apply(extract_period)
        df = df.drop(columns=["Ejercicio/Período"])

    # Diccionario con las columnas a renombrar
    columns = {

        # Nombres de las columnas si vienen en español
        "Año": "year",
        "Período": "month",
        "Soc.": "organization_code",
        "Cuenta": "account",
        "Nº doc.": "document_code",
        "Cta.CP": "cta_cp",
        "Pos": "position_code",
        "Material": "sku_code",
        "Cantidad": "quantity",
        "UMB": "base_unit_measure",

        # Nombres de las columnas si vienen en inglés
        "Year": "year",
        "Period": "month",
        "CoCd": "organization_code",
        "Account": "account",
        "DocumentNo": "document_code",
        "Offst.acct": "cta_cp",
        "Itm": "position_code",
        "Material": "sku_code",
        "Quantity": "quantity",
        "BUn": "base_unit_measure",

        # Nombres de las columnas de S4HANA
        "Año": "year",
        "Período": "month",
        "Sociedad": "organization_code",
        "Cuenta de mayor": "account",
        "Nº documento": "document_code",
        "Cta.contrapartida": "cta_cp",
        "Posición": "position_code",
        "Material": "sku_code",
        "Cantidad": "quantity",
        "Unidad medida": "base_unit_measure",
    }

    # Proceso para renombrar las columnas
    df = df.rename(columns=columns)

    # Casteo de la columna cta_cp a string
    df['cta_cp'] = df['cta_cp'].apply(convert_cell)
    df["cta_cp"] = df["cta_cp"].astype(str)

    # Eliminar duplicados
    df = df.drop_duplicates()

    # Retorno del dataframe procesado
    return df

# COMMAND ----------

# Nombres de las columnas de los archivos HTML que entran con información de partidas
column_names = [
    "year",
    "month",
    "organization_code",
    "account",
    "document_code",
    "cta_cp",
    "position_code",
    "sku_code",
    "quantity",
    "base_unit_measure",
]

# COMMAND ----------

# Función que limpia los archivos de HTML que entran con información de partidas
def cleanHtmlFile(lecture):

    # Lista para almacenar las filas del dataframe a crear
    data = []

    # Instancia de BeautifulSoup para leer un archivo HTML
    soup = BeautifulSoup(lecture, "html.parser")

    # Nombres de las columnas y header del archivo
    columns_name = []
    headers = True

    # Búsqueda de la etiqueta HTML tbody, que indica una tabla
    tables = soup.find_all("tbody")

    # Iteración sobre las tablas encontradas en el archivo
    for table in tables:

        # Conteo de filas y obtención de la etiqueta HTML tr, que indica una fila o table row
        count = 0
        rows = table.find_all("tr")

        # Iteración sobre las filas encontradas e la tabla
        for row in rows:

            # Obtención de la etiqueta HTML td, que indica una columna
            columns = row.find_all("td")

            # Obtención y limpieza de los nombres de las columnas
            if ((count == 0) and (headers)):
                columns_name = [
                    column.text.strip() \
                        .replace(u"\xa0", u"_") \
                        .replace("Nº", "No") \
                        .replace("ó", "o") \
                        .replace("í", "i") \
                        .rstrip(".") \
                    for column in columns
                ]
                nums_columns = len(columns_name)
                headers = False

            # Obtención y limpieza de las filas de la tabla
            elif (count > 0):

                # Fila obtenida con el texto limpio
                row_data = [column.text.strip().replace(u"\xa0", u" ") for column in columns]

                # Eliminación de columnas adicionales
                if (len(row_data) > nums_columns):
                    row_data.pop(len(row_data) - 1)

                # Eliminación de comas en valores numéricos
                num_str = row_data[-2].replace(",", "")

                # Si el valor numérico es vacío, se asigna 0, si termina en -, se multiplica por -1, si no, se asigna el valor numérico
                if (not num_str):
                    num = 0
                elif (num_str[-1] == "-"):
                    num = float(num_str[:-1]) * -1
                else:
                    num = float(num_str)

                # Reemplazo del valor numérico con el valor limpio
                row_data[-2] = num

                # Agregación de la fila a la lista de filas
                data.append(row_data)

            # El conteo de filas encontradas aumenta una unidad
            count += 1

        # Instancia del dataframe con la información obtenida de la tabla en el archivo HTML
        df = pd.DataFrame(data)

    # Eliminación de valores duplicados
    df = df.drop_duplicates()

    # Reset index
    df.reset_index(drop=True, inplace=True)

    # Nombres de las columnas para el dataframe
    df.columns = column_names

    # Retorno del dataframe procesado
    return df

# COMMAND ----------

# Cantidad de días a buscar en el data lake de Azure
dias = 5

# COMMAND ----------

# Instancia inicial de la lista de archivos de Excel
excel_files = []

# COMMAND ----------

# Contador de espera
wait_counter = 0

# COMMAND ----------

# Archivos de Excel provenientes de SAP S4HANA
excel_files = azure_connection.blobs_from(dias=dias, container=in_container, basePath=sap_fbl3n_path, extension="xlsx")
excel_s4hana_files = azure_connection.blobs_from(dias=dias, container=in_container, basePath=sap_fbl3n_path, extension="XLSX")

# COMMAND ----------

# Espera de la sociedad A001, que llega al final
while (all(not file.endswith("A001.XLSX") for file in excel_s4hana_files) and (wait_counter < 10)):
    time.sleep(300)
    excel_s4hana_files = azure_connection.blobs_from(dias=dias, container=in_container, basePath=sap_fbl3n_path, extension="XLSX")
    wait_counter += 1

# COMMAND ----------

# Procesamiento de los archivos de Excel de SAP ECC
for file in excel_files:
    print(f"_________   {file}   __________")
    lecture = azure_connection.download_file_to_dataframe(container=in_container, path=file)
    df = cleanXlsxFile(lecture)
    azure_connection.upload_dataframe(df, file.split(".")[0], out_container)

# COMMAND ----------

# Procesamiento de los archivos de Excel de SAP S4HANA
for file in excel_s4hana_files:
    print(f"_________   {file}   __________")
    df = azure_connection.download_file_to_dataframe(container=in_container, path=file)
    df = cleanXlsxFile(df)
    azure_connection.upload_dataframe(df, file.split(".")[0], out_container)

# COMMAND ----------

# Log del fin de procesamiento de Partidas Individuales
log.info("Fin de procesamiento de Partidas Individuales", ignore=False)
