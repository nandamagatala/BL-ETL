# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install openpyxl
%pip install pandas
%pip install fsspec
%pip install xlrd
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
from datetime import time as dtime
import pandas as pd
import numpy as np
import warnings
import logging
import calendar
import time
import io
import os
import re
# Variables
from azureconnection import AzureConnection
from librarytools import GlobalLog
warnings.simplefilter("ignore")

# COMMAND ----------

# MAGIC %md
# MAGIC #Configuraciones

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
    CRUDOS_CONTAINER_NAME     = dbutils.secrets.get(scope=env_mode, key='CRUDOS-CONTAINER-NAME')
    PROCESADOS_CONTAINER_NAME = dbutils.secrets.get(scope=env_mode, key='PROCESADOS-CONTAINER-NAME')
    # LOG
    LOG_CONTAINER = dbutils.secrets.get(scope=env_mode, key='LOG-CONTAINER')
    LOG_FILE      = dbutils.secrets.get(scope=env_mode, key='LOG-FILE')
    # RUTAS DISTRIBUIDORES
    DIRECCION_ALMACENAMIENTO = "no_cbc/reporte_de_ventas"
    DIRECCION_ALMACENAMIENTO_INV = "no_cbc/reporte_de_inventarios"
    diccionario         = f"{DIRECCION_ALMACENAMIENTO}/diccionario/"
    merica              = f"{DIRECCION_ALMACENAMIENTO}/grupo_merica/"
    transmundi          = f"{DIRECCION_ALMACENAMIENTO}/transmundi/"
    impadoel            = f"{DIRECCION_ALMACENAMIENTO}/impadoel/"
    feduro              = f"{DIRECCION_ALMACENAMIENTO}/feduro/"
    iberia              = f"{DIRECCION_ALMACENAMIENTO}/iberia/"
    kasim               = f"{DIRECCION_ALMACENAMIENTO_INV}/kasim/"
    corripio            = f"{DIRECCION_ALMACENAMIENTO_INV}/corripio/"
    refresco            = f"{DIRECCION_ALMACENAMIENTO_INV}/refresco/"

settings = Settings()

GLOBALLOG = GlobalLog(filename="Inventarios",
                      fuente='Inventarios No CBC',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento de Inventarios No CBC', ignore=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conexiones

# COMMAND ----------

# MAGIC %md
# MAGIC #### Conexión para carga

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

# MAGIC %md
# MAGIC # Definiciones de nombres y tipos

# COMMAND ----------

diccionario_feduro={
    'report_date'    :['report_date','date'],            # report_date         # Exist
    'distributor'    :['distributor',str],               # distributor         # Exist
    'company'        :['company',str],                   # company             # Exist
    'CASA'           :['casa_contable',str],             # sku                 # Exist
    'CODIGO'         :['external_sku',str],              # sku                 # Exist
    'DESCRIPCION'    :['external_sku_description',str],  # sku_description     # Exist
    'CBAR'           :['codigo_barras',str],             # brand               # Exist
    'IMUMPR0'        :['categoria_producto',str],        # category_prduct     # Exist
    'CR'             :['cases',float],                   # cases               # Exist
    'inventory_date' :['inventory_date','date'],         # inventory_date      # Exist
    'level'          :['level',str],                     # level               # Exist
    'bodega'         :['warehouse',str],                 # warehouse           # Exist
    'year'           :['year',int],                      # year                # New
}

diccionario_impadoel={
    'report_date'     :['report_date','date'],            # report_date          # New
    'distributor'     :['distributor',str],               # distributor          # New
    'cases'           :['cases',float],                   # cases                # Exist
    'company'         :['company',str],                   # company              # Exist
    'bodega'          :['warehouse',str],                 # warehouse            # Exist
    'level'           :['level',str],                     # level                # Exist
    'NO ARTI IMPADOEL':['external_sku',str],              # sku                  # Exist
    'DESCRIPCION'     :['external_sku_description',str],  # sku_description      # Exist
    'inventory_date'  :['inventory_date','date'],         # inventory_date       # Exist
    'ANIO'            :['year',int],                      # New
    'MES'             :['month',str],                     # New
    'DIA'             :['day',str],                       # New
    'SEMANA'          :['week',str],                      # New
}

diccionario_transmundi={
    'report_date'    :['report_date','date'],           # report_date        # New
    'distributor'    :['distributor',str],              # distributor        # New
    'company'        :['company',str],                  # company            # Exist
    'bodega'         :['warehouse',str],                # warehouse          # Exist
    'REFERENCIA'     :['external_sku',str],             # sku                # Exist
    'DESCRIPCION'    :['external_sku_description',str], # sku_description    # Exist
    'cases'          :['cases',float],                  # inventory_cases    # Exist
    'inventory_date' :['inventory_date','date'],        # inventory_date     # Exist
    'level'          :['level',str],                    # level              # Exist
    'year'           :['year',int],                     # year               # New
}

diccionario_iberia={
    'report_date'     :['report_date','date'],           # report_date       # Exist
    'distributor'     :['distributor',str],              # distributor       # Exist
    'Month Inventory' :['cases',float],                  # cases             # Exist
    'Company'         :['company',str],                  # company           # Exist
    'Code'            :['external_sku',str],             # inventory_units   # Exist
    'Description'     :['external_sku_description',str], # inventory_units   # Exist
    'InventoryDate'   :['inventory_date','date'],        # inventory_date    # Exist
    'bodega'          :['warehouse',str],                # warehouse         # Exist
    'level'           :['level',str],                    # level             # Exist
    'year'            :['year',int],                     # year              # New
}

diccionario_iberia_v2 = {
    "Product Nbr[COProduct]": ["external_sku", str],
    "Product Description[COProduct]": ["external_sku_description", str],
    "Inv Qty (On Hand)": ["cases", float],
    "report_date": ["report_date", "date"],
    "inventory_date": ["inventory_date", "date"],
    "distributor": ["distributor", str],
    "company": ["company", str],
    "level": ["level", str],
    "warehouse": ["warehouse", str],
}

diccionario_kasim={
    'report_date'           :['report_date','date'],           # report_date                # Exist
    'distributor'           :['distributor',str],              # distributor                # Exist
    'company'               :['company',str],                  # company                    # Exist
    'warehouse'             :['warehouse',str],                # warehouse                  # Exist
    'sku_externo'           :['external_sku',str],             # external_sku               # Exist
    'descripción_externo'   :['external_sku_description',str], # sku_description            # Exist
    'Cantidad en cajas'     :['cases',float],                  # inventory_cases            # Exist
    'inventory_date'        :['inventory_date','date'],        # sales_date                 # Exist
    'level'                 :['level',str],                    # level                      # Exist
    'year'                  :['year',int],                     # year                       # New
}

diccionario_merica={
    'fecha_reporte'         :['report_date','date'],           # report_date                # Exist
    #'inventory_date'        :['inventory_date','date'],        # sales_date                 # Exist
    'distribuidor'          :['distributor',str],              # distributor                # Exist
    'company'               :['company',str],                  # company                    # Exist
    'warehouse'             :['warehouse',str],                # warehouse                  # Exist
    'codigo_sku'            :['external_sku',str],             # external_sku               # Exist
    'sku_descripcion'       :['external_sku_description',str], # sku_description            # Exist
    #'venta_unidades'        :['venta_unidades',float],         # sales_date                 # Exist
    'venta_cajas'           :['cases',float],                  # sales_date                 # Exist
    'level'                 :['level',str],                    # level                      # Exist
    'year'                  :['year',int],                     # year                       # New
}

diccionario_kasim_historico={
    'report_date'           :['report_date','date'],           # report_date                # Exist
    'distributor'           :['distributor',str],              # distributor                # Exist
    'company'               :['company',str],                  # company                    # Exist
    'warehouse'             :['warehouse',str],                # warehouse                  # Exist
    'sku_externo'           :['external_sku',str],             # external_sku               # Exist
    'descripción_externo'   :['external_sku_description',str], # sku_description            # Exist
    'Cantidad en cajas'     :['cases',float],                  # inventory_cases            # Exist
    'Fecha'                 :['inventory_date','date'],        # inventory_date             # Exist
    'level'                 :['level',str],                    # level                      # Exist
    'year'                  :['year',int],                     # year                       # New
}

diccionario_corripio={
    'report_date'    :['report_date','date'],           # report_date        # New
    'distributor'    :['distributor',str],              # distributor        # New
    'company'        :['company',str],                  # company            # New
    'warehouse'      :['warehouse',str],                # warehouse          # Exist
    'ITEM'           :['external_sku',str],             # sku                # Exist
    'DESCRIPCION'    :['external_sku_description',str], # sku_description    # Exist
    'Cantidad'       :['cases',float],                  # inventory_cases    # Exist
    'inventory_date' :['inventory_date','date'],        # inventory_date     # Exist
    'level'          :['level',str],                    # level              # Exist
    'year'           :['year',int],                     # year               # New
}

diccionario_refresco={
    'report_date'       :['report_date','date'],           # report_date        # New
    'distributor'       :['distributor',str],              # distributor        # New
    'company'           :['company',str],                  # company            # New
    'warehouse'         :['warehouse',str],                # warehouse          # New
    'Material'          :['external_sku',str],             # sku                # Exist
    'Material Desc'     :['external_sku_description',str], # sku_description    # Exist
    'On Hand Inventory' :['cases',float],                  # inventory_cases    # Exist
    'inventory_date'    :['inventory_date','date'],        # inventory_date     # New
    'level'             :['level',str],                    # level              # New
    'year'              :['year',int],                     # year               # New
}

# COMMAND ----------

# MAGIC %md
# MAGIC # Funciones

# COMMAND ----------

# MAGIC %md
# MAGIC ### Funciones para limpieza

# COMMAND ----------

def resetNameIndex(df):
	dfc=df.copy(deep=True)
	dfc2=pd.DataFrame([])
	for i in range(dfc.shape[1]):
		dfc2[i]=dfc.iloc[:,i]
	dfc2.reset_index(drop=True,inplace=True)
	dfc2.fillna(pd.NaT,inplace=True)
	return dfc2


def buscarFila(busca,df,columna):
    for i in range(df.shape[0]):
        if (str(df[columna][i]).strip()==busca):
            IY=i
            break
        else:
            IY=-1
    return IY


def find_value(df, value):
    for i in range(df.shape[0]):
        for j in range(df.shape[1]):
            if str(df.iloc[i,j]) == value:
                return i,j
    return None,None


def buscarTablaNormal(iX,iY,df):
    dfc=df.copy(deep=True)
    for i in range(iY,dfc.shape[0]):
        if(not pd.isnull(dfc[iX][i])):
            indiceIY=i
            break
    for i in range(indiceIY,dfc.shape[0]):
        if(pd.isnull(dfc[iX][i])):
            indiceFY=i-1
            break
        else:
            indiceFY=i
    for i in range(iX,dfc.shape[1]):
        if(pd.isnull(dfc[i][indiceIY])):
            indiceFX=i-1
            break
        else:
            indiceFX=i
    dfTerminado=dfc.loc[indiceIY:indiceFY,iX:indiceFX]
    dfTerminado.rename(columns=dfTerminado.iloc[0],inplace=True)
    dfTerminado=dfTerminado[1:]
    if (0 in dfTerminado.columns):
        dfTerminado.drop(0,inplace=True,axis=1)
    dfTerminado.reset_index(drop=True,inplace=True)
    return dfTerminado


def convertirATabla(df,encabezados,ListaAgregar,dfTabla):
	dfTerminado = pd.DataFrame()
	for i in range(len(encabezados)):
		dfA = pd.DataFrame([])
		for k in range(dfTabla.shape[1]):
			dfA['C'+str(k)]=dfTabla[k]
		dfA['nombre']=encabezados[i]
		for j in range(ListaAgregar.shape[0]):
			dfA['e'+str(j)]=ListaAgregar[i][j]
		dfA['valor']=df[encabezados[i]]
		dfTerminado = pd.concat([dfTerminado,dfA])
	dfTerminado.reset_index(drop=True,inplace=True)
	return dfTerminado

# COMMAND ----------

# MAGIC %md
# MAGIC ### Limpieza por fuente

# COMMAND ----------

def limpieza_feduro(df_feduro, filename):

    # Acción para remover headers y renombrar archivo a minúsculas
    df_feduro = df_feduro.rename(columns=df_feduro.iloc[0])
    df_feduro = df_feduro.iloc[1:]
    filename = str(filename).lower()

    # Obtención del nombre del archivo con fecha limpia
    filename = filename.replace("inv.beliv", "Inv. beliv")
    filename_t = str(filename.replace(filename.split(" ")[0], "").replace(filename.split(" ")[1], "")).strip()
    filename_t = filename_t.replace(".xlsx", "")

    # Diccionario de traducción de meses de español a inglés
    meses = {
        "enero": "january",
        "febrero": "february",
        "marzo": "march",
        "abril": "april",
        "mayo": "may",
        "junio": "june",
        "julio": "july",
        "agosto": "august",
        "septiembre": "september",
        "octubre": "october",
        "noviembre": "november",
        "diciembre": "december",
    }

    # Iteración sobre los meses y reemplazo
    for mes in meses.keys():
        if mes in filename_t:
            filename_t = filename_t.replace(mes, meses[mes])

    # Conversión del nombre de la fecha a DATE
    filename_t = " ".join(filename_t.split(" ")[-3:])
    filename_t = datetime.strptime(filename_t, "%d %B %Y").strftime("%Y-%m-%d")

    # Valores de columnas de fechas y nivel de stock
    df_feduro['inventory_date'] = filename_t
    df_feduro['inventory_date'] = pd.to_datetime(df_feduro['inventory_date'])
    df_feduro['report_date'] = filename_t
    df_feduro["level"] = "TOTAL"
    df_feduro["bodega"] = "FEDURO"
    df_feduro["year"] = df_feduro["inventory_date"].dt.year

    # Retorno del dataframe limpio
    return df_feduro

def limpieza_impadoel(df_impadoel,filename,path_date):
    df_impadoel.reset_index(drop=True,inplace=True)
    df_impadoel.drop(['UPC','EAN','SEMANA'], axis=1, inplace=True)
    df_impadoel = df_impadoel.rename(columns={"EXIST. FINAL":"IMPA DOEL"})
    df_impadoel = pd.melt(df_impadoel,id_vars=['NO ARTI IMPADOEL','DESCRIPCION','DIA','MES','ANIO'], var_name='bodega', value_name='cases')
    df_impadoel["level"]="WAREHOUSE"
    df_impadoel.loc[df_impadoel['bodega'].str.contains('IMPA DOEL'), 'level'] = "TOTAL"
    df_impadoel['cases'] = df_impadoel['cases'].str.replace(',','').astype(float)
    df_impadoel['cases'] = df_impadoel['cases'].fillna(0)
    df_impadoel['report_date'] = path_date
    df_impadoel["inventory_date"] = df_impadoel["DIA"].astype(str) +"/" + df_impadoel["MES"].astype(str) + "/" + df_impadoel["ANIO"].astype(str) 
    df_impadoel["inventory_date"] = pd.to_datetime(df_impadoel["inventory_date"], format="%d/%m/%Y")
    return df_impadoel

def limpieza_corripio(df_corripio, filename):
    # Extraer fecha
    match = re.search(r"(\d{1,2})\s([a-zA-Z]+)\s(\d{4})", filename)
    
    if match:
        day = int(match.group(1))
        month_str = match.group(2).upper()
        year = int(match.group(3))
        
        months = {
            "ENERO": 1, "FEBRERO": 2, "MARZO": 3, "ABRIL": 4,
            "MAYO": 5, "JUNIO": 6, "JULIO": 7, "AGOSTO": 8,
            "SEPTIEMBRE": 9, "OCTUBRE": 10, "NOVIEMBRE": 11, "DICIEMBRE": 12
        }
        
        month = months.get(month_str)
        path_date = datetime(year, month, day)

    df_filtered = df_corripio.drop(columns=['Unnamed: 0', 'Unnamed: 1'])
    df_filtered = df_filtered[~df_filtered.apply(lambda row: row.astype(str).str.contains('Total', case=False).any(), axis=1)]
    df_cleaned = df_filtered.drop([0, 1])
    df_cleaned.columns = ['ITEM', 'DESCRIPCION', 'Inventario Disponible', 'Aduanas+ Transito',
                        'Almacen externo DPW', 'Almacen externo NODO', 'Pedido pendiente']

    columns_to_pivot = ['Inventario Disponible', 'Aduanas+ Transito', 'Almacen externo DPW', 'Almacen externo NODO', 'Pedido pendiente']
    df_pivoted = pd.melt(df_cleaned, id_vars=['ITEM', 'DESCRIPCION'], value_vars=columns_to_pivot,
                        var_name='warehouse', value_name='Cantidad')
    df_pivoted['level'] = df_pivoted['warehouse'].apply(lambda x: 'Total' if x == 'Inventario Disponible' else 'Warehouse')
    
    try:
        fecha=path_date.strftime('%Y-%m-%d')
    except:
        fecha=datetime.now().strftime('%Y-%m-%d')
    df_pivoted["report_date"]=fecha
    df_pivoted["report_date"]=pd.to_datetime(df_pivoted["report_date"], errors='coerce')
    df_pivoted["inventory_date"] = fecha
    df_pivoted["year"]=df_pivoted["report_date"].dt.year

    df_corripio = df_pivoted.dropna(subset=['ITEM'], how='any')

    return df_corripio


def limpieza_transmundi(df_transmundi, filename):

    # Extracción de la fecha de reporte en el nombre del archivo
    report_date = filename.split(".")[0].split("_")[-1]

    # Extracción y casteo de la fecha del archivo como date
    try:
        report_date = pd.to_datetime(report_date, format="%d-%m-%Y").date()
    except:
        report_date = datetime.now().strftime("%Y-%m-%d")

    # Eliminación de headers para dejar columnas
    if ("DESCRIPCION" not in df_transmundi.columns):
        df_transmundi.columns = df_transmundi.iloc[0]
        df_transmundi = df_transmundi.drop(df_transmundi.index[0])

    # Obtención del gran total según totales de bodegas
    if ("Grand Total" not in df_transmundi.columns):
        df_transmundi["Grand Total"] = df_transmundi.iloc[:, 2:].sum(axis=1)

    # Eliminación de filas con totales
    column_names = ["DESCRIPCION", "REFERENCIA"]
    for column in column_names:
        if ("total" in str(df_transmundi[column].iloc[-1]).strip().lower()):
            df_transmundi = df_transmundi.drop(df_transmundi.index[-1])

    # Transformación de bodegas a columnas diferentes
    df_transmundi = df_transmundi.rename(columns={"Grand Total": "TRANSMUNDI"})
    df_transmundi = pd.melt(df_transmundi, id_vars=["DESCRIPCION", "REFERENCIA"], var_name="bodega", value_name="cases")
    df_transmundi = df_transmundi[~df_transmundi["bodega"].isin(["TRANSMUNDI", "Total general"])]

    # Limpieza del código de SKU externo
    df_transmundi["REFERENCIA"] = df_transmundi["REFERENCIA"].astype(str)
    df_transmundi["REFERENCIA"] = df_transmundi["REFERENCIA"].str.replace(".0", "")

    # Nivel de almacen en el que llega el inventario
    df_transmundi["level"] = "WAREHOUSE"

    # Limpieza de bodegas
    df_transmundi.loc[df_transmundi["bodega"].str.contains("TRANSMUNDI"), "level"] = "TOTAL"

    # Fechas de reporte e inventario, junto con año
    df_transmundi["report_date"] = report_date
    df_transmundi["inventory_date"] = report_date
    df_transmundi["inventory_datetime"] = pd.to_datetime(df_transmundi["inventory_date"])
    df_transmundi["year"] = df_transmundi["inventory_datetime"].dt.year
    df_transmundi = df_transmundi.drop(["inventory_datetime"], axis=1)

    # Retorno del dataframe limpio
    return df_transmundi

def limpieza_iberia(df_iberia):
    # DATE
    InventoryDate=df_iberia.columns.tolist()[0]
    InventoryDate=InventoryDate.split("Days")[1].strip()[:10]
    InventoryDate=InventoryDate.split("/")[1]+"/"+InventoryDate.split("/")[0]+"/"+InventoryDate.split("/")[2]
    try:
        fileProduct = df_iberia.iloc[4,0].split(":")[2].split("\\")[0]
    except:
        fileProduct = None
    if ("modifiers" in df_iberia.iloc[6,0].lower()):
        df_iberia=df_iberia.drop([6])
    if ("modifiers" in df_iberia.iloc[7,0].lower()):
        df_iberia=df_iberia.drop([7])
    if ("created" in df_iberia.iloc[3,0].lower()):
        df_iberia=df_iberia.drop([3])

    InventoryDate=pd.to_datetime(InventoryDate)
    df_iberia=resetNameIndex(df_iberia)
    #####################
    IY=8
    for i in range(df_iberia.shape[1]):
        if (not pd.isnull(df_iberia[i][IY])):
            if (not pd.isnull(df_iberia[i][IY+1])):
                df_iberia[i][IY]=df_iberia[i][IY]+" "+df_iberia[i][IY+1]
                df_iberia[i][IY+1]=pd.NaT
            if (not pd.isnull(df_iberia[i][IY+2])):
                df_iberia[i][IY]=df_iberia[i][IY]+" "+df_iberia[i][IY+2]
                df_iberia[i][IY+2]=pd.NaT
    df_iberia.drop([IY+1,IY+2],inplace=True,axis=0)
    df_iberia=resetNameIndex(df_iberia)
    #####################
    dfTerminado=buscarTablaNormal(0,8, df_iberia)
    if ("total" in dfTerminado.iloc[-1,0].lower()):
        dfTerminado.drop(dfTerminado.shape[0]-1,inplace=True)
    if (dfTerminado.columns[0]==dfTerminado.columns[1]):
        lista=dfTerminado.columns.tolist()
        lista[0]='Region'
        dfTerminado.columns=lista
    if "Product Description[COProduct]" not in dfTerminado.columns:
        dfTerminado['Product Description[COProduct]']=':'+dfTerminado['Size[COProduct]']
    for i in range(dfTerminado.shape[0]):
        if (pd.isnull(dfTerminado['Product Description[COProduct]'][i])):
            if (pd.isnull(dfTerminado['Size[COProduct]'][i])):
                dfTerminado.drop(i,inplace=True)
            else:
                dfTerminado['Product Description[COProduct]'][i]=':'+dfTerminado['Size[COProduct]'][i]
    dfTerminado['InventoryDate']=InventoryDate
    ################
    dfTerminado['Code']=dfTerminado['Product Description[COProduct]'].str.split(':').str[0]
    dfTerminado['Description']=dfTerminado['Product Description[COProduct]'].str.split(':').str[1]
    dfTerminado['Product Description[COProduct]']=dfTerminado['Product Description[COProduct]'].str.strip()
    dfTerminado['Code']=dfTerminado['Code'].str.strip()
    dfTerminado['Description']=dfTerminado['Description'].str.strip()
    columns=["Company","1 Month Qty Shipped This","InventoryDate","1 Month Inv Qty (On Hand) This","Month to Date Inv Qty (On Hand) This","Code","Description"]
    for i in columns:
        if i not in dfTerminado.columns:
            dfTerminado[i]=pd.NA
    dfTerminado=dfTerminado[columns]
    dfTerminado.reset_index(drop=True,inplace=True)
    for i in range(dfTerminado.shape[0]):
        if (pd.isnull(dfTerminado['1 Month Inv Qty (On Hand) This'][i])):
            dfTerminado['1 Month Inv Qty (On Hand) This'][i]=dfTerminado['Month to Date Inv Qty (On Hand) This'][i]
    dfTerminado.drop('Month to Date Inv Qty (On Hand) This',axis=1,inplace=True)
    dfTerminado["1 Month Inv Qty (On Hand) This"]=dfTerminado["1 Month Inv Qty (On Hand) This"].astype(str)
    dfTerminado["1 Month Inv Qty (On Hand) This"]=dfTerminado["1 Month Inv Qty (On Hand) This"].replace('<NA>','0')
    dfTerminado.rename(columns={"1 Month Inv Qty (On Hand) This":"Month Inventory"},inplace=True)
    dfTerminado.drop('1 Month Qty Shipped This',axis=1,inplace=True)
    dfTerminado['Company']=dfTerminado['Company'].astype(str)
    dfTerminado['Company']=dfTerminado['Company'].str.split(':').str[0]
    dfTerminado['Company']=dfTerminado['Company'].str.strip()
    ############################################################################
    dfCode=dfTerminado[dfTerminado['Company']=='01']
    dfCode=dfCode[dfCode['Code']!='']
    dfTerminado=dfTerminado[dfTerminado['Company']!='01']
    dfTerminado=pd.concat([dfTerminado,dfCode])
    ############################################################################
    # if company == "01" or company == "03" or company == "06"
    dfTerminado['Company']=dfTerminado['Company'].replace('01','New York')
    dfTerminado['Company']=dfTerminado['Company'].replace('03','New York')
    dfTerminado['Company']=dfTerminado['Company'].replace('06','New York')
    dfTerminado['Company']=dfTerminado['Company'].replace('02','New England')
    dfTerminado['Company']=dfTerminado['Company'].replace('07','New England')
    dfTerminado['Company']=dfTerminado['Company'].replace('04','NORTH SHORE')
    dfTerminado['Company']=dfTerminado['Company'].replace('09','CHICAGO')
    dfTerminado['Company']=dfTerminado['Company'].replace('<NA>',np.nan)
    dfTerminado['Company']=dfTerminado['Company'].replace(np.nan,fileProduct)
    dfTerminado['level']='WAREHOUSE'
    dfTerminado['bodega']=dfTerminado['Company']
    dfTerminado['year']=dfTerminado['InventoryDate'].dt.year
    return dfTerminado

company_dictionary = {
    "01": "NEW YORK",
    "02": "NEW ENGLAND",
    "03": "NEW YORK",
    "04": "NORTH SHORE",
    "06": "NEW YORK",
    "07": "NEW ENGLAND",
}

def limpieza_iberia_v2(df):
    print(df.info())
    df["company"] = df["Company"].apply(
        lambda x: next(
            (v for k, v in company_dictionary.items() if str(x).startswith(k)),
            None
        )
    )
    df["inventory_date"] = pd.to_datetime(datetime.today().date())
    df["Product Description[COProduct]"] = df["Product Description[COProduct]"].apply(lambda x: str(x).split(":")[-1].strip())
    df.drop(columns=["Class[COProduct]", "Company"], inplace=True)
    df["level"] = "WAREHOUSE"
    df["warehouse"] = df["company"]
    df = df[~df.apply(lambda row: row.astype(str).str.lower().eq("totals").any(), axis=1)]
    return df

def limpieza_kasim(df_kasim,filename,column,fechaPath):
    try:
        fecha=fechaPath.strftime('%Y-%m-%d')
    except:
        print("1.1")
        fecha=datetime.now().strftime('%Y-%m-%d')
        print(fecha)
    df_kasim.columns=["sku_externo", "descripción_externo", "Cantidad en cajas"]
    df_kasim = df_kasim[df_kasim['sku_externo'].notna()]
    df_kasim = df_kasim[df_kasim['Cantidad en cajas'].notna()]
    df_kasim['sku_externo'] = df_kasim['sku_externo'].astype(int)
    df_kasim['sku_externo'] = df_kasim['sku_externo'].astype(str)
    df_kasim["report_date"]=fecha
    df_kasim["report_date"]=pd.to_datetime(df_kasim["report_date"])
    df_kasim["inventory_date"]=column
    try:
        df_kasim["inventory_date"]=pd.to_datetime(df_kasim["inventory_date"],format='%Y-%m-%d')
    except:
        df_kasim["inventory_date"]=fecha
    df_kasim["year"]=df_kasim["report_date"].dt.year
    return df_kasim

def limpieza_kasim_historico(df_kasim,filename):
    fecha = "/".join(filename.split('/')[-4:-1])
    try:
        fecha=datetime.strptime(fecha,'%Y%m%d')
        fecha=fecha.strftime('%Y-%m-%d')
    except:
        fecha=datetime.now().strftime('%Y-%m-%d')
    del df_kasim['Código cliente']
    del df_kasim['Mes']
    del df_kasim['sku_interno']
    del df_kasim['descripción_interno']
    df_kasim['Cantidad en cajas'] = df_kasim['Cantidad en cajas'].replace(' -   ', 0)
    df_kasim['Cantidad en cajas'] = df_kasim['Cantidad en cajas'].replace(',', '').astype(float)
    df_kasim["report_date"]=fecha
    df_kasim["year"]=df_kasim["Fecha"].dt.year
    return df_kasim

def limpieza_refresco(df_refresco, filename, fechaPath):
    
    patron = r"\b(\d{2})\.(\d{2})\.(\d{4})\b"
    coincidencia = re.search(patron, filename)

    if coincidencia:
        dia, mes, año = coincidencia.groups()
        fecha = datetime.strptime(f"{dia}.{mes}.{año}", "%d.%m.%Y")
        year = fecha.year
        fecha=fecha.strftime('%Y-%m-%d')
    else:
        print("Error al obtener la fecha se coloca la de hoy")
        fecha=datetime.now().strftime('%Y-%m-%d')
        year = datetime.now().year
    
    df_refresco = df_refresco[['Material', 'Material Desc','On Hand Inventory']]
    df_refresco["report_date"]=fecha
    df_refresco["inventory_date"]=fecha
    df_refresco["year"]=year
    return df_refresco

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clase de Limpieza

# COMMAND ----------

class No_CBC:
    def limpieza_personalizada(self,columna,nombre_columna):
        try:
            columna=columna.astype(str).str.strip()
            if nombre_columna=="sku_description":
                columna=columna.str.replace('"','')
            if nombre_columna=="internal_units_per_box":
                columna=columna.replace('', np.nan)
                columna=columna.fillna(0)
            return columna
        except Exception as e:
            print('error',e)

    def agregar_columnas_especifico(self,archivo,columna,dato):
        archivo[columna]=dato
        return archivo

    def funcion_limpieza(self,dataframeO,diccionario_columnas,nombre_fuente,filename,pathDate=None):
        df_general = pd.DataFrame([])
        column = dataframeO.columns.values[0]
        try:
            try:
                file=dataframeO
                if nombre_fuente=='iberia':
                    try:
                        file=limpieza_iberia(file)
                    except:
                        print("Entrada del nuevo formato de Iberia")
                        file=limpieza_iberia_v2(file)
                    file=self.agregar_columnas_especifico(file,'report_date',pathDate)
                    file=self.agregar_columnas_especifico(file,'distributor','IBERIA')
                file.columns = file.columns.str.strip()
                if ((nombre_fuente == "transmundi") and ("historico" not in filename)):
                    file = limpieza_transmundi(file, filename)
                    file = self.agregar_columnas_especifico(file, "distributor", "TRANSMUNDI")
                    file = self.agregar_columnas_especifico(file, "company", "TRANSMUNDI")
                if ((nombre_fuente == "feduro") and ("historico" not in filename)):
                    filename = str(filename).lower().replace('cierre','01')
                    filename = str(filename).lower().replace('setiembre', 'septiembre')
                    file = limpieza_feduro(file, filename)
                    file = self.agregar_columnas_especifico(file, 'distributor', 'FEDURO')
                    file = self.agregar_columnas_especifico(file, 'company', 'FEDURO')
                if nombre_fuente=='impadoel':
                    file=limpieza_impadoel(file,filename,pathDate)
                    file=self.agregar_columnas_especifico(file,'distributor','IMPA DOEL')
                    file=self.agregar_columnas_especifico(file,'company','IMPA DOEL')
                if nombre_fuente=="corripio":
                    file=limpieza_corripio(file,filename)
                    file=self.agregar_columnas_especifico(file,'company','CORRIPIO')
                    file=self.agregar_columnas_especifico(file,'distributor','CORRIPIO')
                if nombre_fuente=='grupo_merica':
                    file["fecha_reporte"]=pd.to_datetime(file["fecha_reporte"],format="%d-%m-%Y")
                    file["distribuidor"]='GRUPO MERICA'
                    file=self.agregar_columnas_especifico(file,'company','GRUPO MERICA')
                    file=self.agregar_columnas_especifico(file,'warehouse','GRUPO MERICA')
                    file=self.agregar_columnas_especifico(file,'level','TOTAL')
                if nombre_fuente=='kasim' and 'historico' not in filename:
                    file=limpieza_kasim(file,filename,column,pathDate)
                    file=self.agregar_columnas_especifico(file,'distributor','KASIM')
                    file=self.agregar_columnas_especifico(file,'company','KASIM')
                    file=self.agregar_columnas_especifico(file,'warehouse','KASIM')
                    file=self.agregar_columnas_especifico(file,'level','TOTAL')
                elif nombre_fuente=='kasim' and 'historico' in filename:
                    file=limpieza_kasim_historico(file,filename)
                    file=self.agregar_columnas_especifico(file,'distributor','KASIM')
                    file=self.agregar_columnas_especifico(file,'company','KASIM')
                    file=self.agregar_columnas_especifico(file,'warehouse','KASIM')
                    file=self.agregar_columnas_especifico(file,'level','TOTAL')
                elif nombre_fuente=='refresco':
                    file = limpieza_refresco(file,filename,pathDate)
                    file=self.agregar_columnas_especifico(file,'distributor','REFRESCO')
                    file=self.agregar_columnas_especifico(file,'company','REFRESCO')
                    file=self.agregar_columnas_especifico(file,'warehouse','REFRESCO')
                    file=self.agregar_columnas_especifico(file,'level','TOTAL')

                for j in file.columns.to_list():
                    try:
                        new_name=diccionario_columnas[j][0]
                        file.rename(columns={j:new_name},inplace=True)
                        file[new_name]=self.limpieza_personalizada(file[new_name],new_name)
                        if diccionario_columnas[j][1]=='date':
                            print(new_name, file[new_name].unique())
                            file[new_name]=pd.to_datetime(file[new_name].astype(str).str[:10], format='%Y-%m-%d', errors='coerce').dt.date
                        else:
                            file[new_name]=file[new_name].astype(diccionario_columnas[j][1])
                    except Exception as e:
                        print(f"Error en limpieza de columna {j}")
                        print(f"Error {e}")
                if 'external_sku_description' in file.columns.to_list():
                    file['external_sku_description']=file['external_sku_description'].str.upper()
                if 'distributor' in file.columns.to_list():
                    file['company']=file['company'].str.upper()
                    file['distributor']=file['distributor'].str.upper()
                for j in file.columns.to_list():
                    if file[j].dtype=='object':
                        try:
                            file[j]=file[j].str.strip()
                        except:
                            print("columna",j,"no corregida con strip")
                df_general = pd.concat([file,df_general],axis=0)
            except Exception as e:
                print(f"Error en archivo {filename}")
                print(f"Descripción de error {e}")
            df_general.reset_index(drop=True,inplace=True)
            return df_general
        except Exception as e:
            print(f"Error en la fuente {nombre_fuente}")
            print(f"Descripción de error {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Funciones para automatización

# COMMAND ----------

def metadata_path(str_path):
	splitInput=str_path.split('/')
	file_name=splitInput[-1]
	sourceOrigin=splitInput[2]
	return sourceOrigin,file_name


def main(filename, df_entrada, fechaPath=None):
    sourceOrigin, file_name = metadata_path(filename)
    print("----------", sourceOrigin, file_name)
    try:
        print('Entrada shape: ' + str(df_entrada.shape))
    except:
        return None, pd.DataFrame([]), None
    flagDiccionary = True
    if (sourceOrigin == "feduro"):
        diccionario = diccionario_feduro
    elif sourceOrigin == 'iberia':
        diccionario=diccionario_iberia
    elif sourceOrigin == 'corripio':
        diccionario=diccionario_corripio
    elif sourceOrigin == 'impadoel':
        diccionario=diccionario_impadoel
    elif (sourceOrigin == "transmundi"):
        diccionario = diccionario_transmundi
    elif sourceOrigin == 'kasim':
        if ('historico' in filename):
            diccionario = diccionario_kasim_historico
        elif ('historico' not in filename):
            diccionario = diccionario_kasim
    elif sourceOrigin == 'grupo_merica':
        diccionario=diccionario_merica
    elif sourceOrigin == 'refresco':
        diccionario=diccionario_refresco

    if flagDiccionary:
        limpieza = No_CBC()
        df_nocbc = limpieza.funcion_limpieza(df_entrada, diccionario, sourceOrigin, filename, fechaPath)
        print('salida shape : '+ str(df_nocbc.shape))
        print('outputPath: '+'zona-procesados/'+ str(filename))
        if 'inventory_date' in df_nocbc.columns:
            df_nocbc['year'] = pd.to_datetime(df_nocbc['inventory_date']).dt.year
            df_nocbc = df_nocbc.applymap(lambda x: x.upper() if type(x) is str else x)
        print("muestra de la data lista para ir a procesados:")
        print(df_nocbc.head())
        return df_nocbc
    else:
        print("Posiblemente la inserción de una carpeta")

# COMMAND ----------

# MAGIC %md
# MAGIC # Lecturas

# COMMAND ----------

# MAGIC %md
# MAGIC ## Automatizados

# COMMAND ----------

# Definición de cuantos días de lectura se procesaran
Dias = 10

# COMMAND ----------

# MAGIC %md
# MAGIC ### Feduro

# COMMAND ----------

lista = azureConnection.blobs_from(dias=Dias, container=settings.CRUDOS_CONTAINER_NAME, basePath=settings.feduro, extension="xlsx")
for file in lista:
    print("file", file)
    if "inv" in file.lower():
        print('________   ' + file + '   ________')
        fechaPath = pd.to_datetime(file.replace(settings.feduro, "")[:10])
        print("fechaPath", fechaPath)
        lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME, path=file)
        df_nocbc = main(file, lecture, fechaPath)
        file = str(file.replace("Inv.", "Inv").split(".")[0]).replace(" ", "").replace("reporte_de_ventas/", "reporte_de_inventarios/")
        azureConnection.upload_dataframe(df_nocbc, file, settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Corripio

# COMMAND ----------

lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.corripio,extension='xlsx')
for file in lista:
    print('________   ' + file+'   ________')
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sheet_name="INV")
    df_nocbc = main(file,lecture)
    azureConnection.upload_dataframe(df_nocbc,file[:-5],settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Impa doel

# COMMAND ----------

lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.impadoel,extension='csv')
for file in lista:
    if ('factvtaexis_conbodega_diasemanamesanio' in file):
        print('________   ' + file+ '   ________')
        fechaPath=pd.to_datetime(file.replace(settings.impadoel,'')[:10])
        lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
        df_nocbc = main(file,lecture,fechaPath)
        file=str(file.split('.')[0]).replace(' ','').replace('reporte_de_ventas/','reporte_de_inventarios/')
        azureConnection.upload_dataframe(df_nocbc,file,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transmundi

# COMMAND ----------

lista = azureConnection.blobs_from(dias=Dias, container=settings.CRUDOS_CONTAINER_NAME, basePath=settings.transmundi, extension="xlsx")

for file in lista:
    print('________   ' + file + '   ________')
        
    # Fecha de reporte
    report_date = pd.to_datetime(file.split(".")[0].split("_")[-1], format="%d-%m-%Y").date()

    # Lectura del archivo con pestaña stock
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME, path=file, sheet_name="stock")

    # Caso en el que no se encuentre la pestaña stock
    if (lecture is None):
        print("\t-> No se encontró la pestaña stock\n\n")
        continue

    # Limpieza del archivo
    df_nocbc = main(file, lecture, report_date)
    file = str(file.split(".")[0]).replace(" ", "").replace("reporte_de_ventas/", "reporte_de_inventarios/")

    # Subida del archivo
    azureConnection.upload_dataframe(df_nocbc, file, settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Iberia

# COMMAND ----------

lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.iberia,extension='xlsx')
fechaA=None
allCompanies=pd.DataFrame([])
for file in lista:
    fechaPath=pd.to_datetime(file.replace(settings.iberia,'')[:10])
    listaIgnored=['conversion report','pa conversion','n0 ting','ting only','no ting','pa report','dg new england',"nengland all","new england all"]
    if any(x in file.lower() for x in listaIgnored):
        continue
    if fechaA!=fechaPath:
        allCompanies=pd.DataFrame([])
    print('________   ' + file+ '   ________')
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    df_nocbc = main(file, lecture, fechaPath)
    allCompanies=pd.concat([allCompanies,df_nocbc],ignore_index=True)
    if 'external_sku' in allCompanies.columns: allCompanies["external_sku"] = allCompanies["external_sku"].replace("",np.nan)
    file=file.replace(file.split('/')[-1],'allCompanies').replace('reporte_de_ventas/','reporte_de_inventarios/')
    df = spark.createDataFrame(allCompanies)
    display(df)
    print(allCompanies, file.replace(file.split('/')[-1], "allCompanies"))
    azureConnection.upload_dataframe(allCompanies, file.replace(file.split('/')[-1], 'allCompanies'), settings.PROCESADOS_CONTAINER_NAME)
    fechaA=fechaPath

# COMMAND ----------

# MAGIC %md
# MAGIC ### Kasim flujo diario

# COMMAND ----------

lista_xls = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.kasim,extension='xls')
lista_xlsx = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.kasim,extension='xlsx')
lista=lista_xls+lista_xlsx
for file in lista:
    print('________   ' + file+'   ________')
    try:
        lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
        try:
            fechaPath=pd.to_datetime(lecture.columns[1])
        except:
            try:
                fechaPath=pd.to_datetime(lecture.columns[0])
            except:
                fechaPath=pd.to_datetime(file.replace(settings.kasim,'')[:10])
        print(fechaPath)
        df_nocbc = main(file,lecture,fechaPath)
        if len(df_nocbc) > 1:
            azureConnection.upload_dataframe(df_nocbc,os.path.splitext(file)[0],settings.PROCESADOS_CONTAINER_NAME)
    except:
        print("No se pudo leer la hoja Kasim")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Grupo Merica

# COMMAND ----------

lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.merica,extension='csv')
for file in lista:
    if ('dlk-inventarios' in file):
        print('________   ' + file+'   ________')
        try:
            fechaPath=pd.to_datetime(file.replace(settings.merica,'')[:10])
            lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sep=";",encoding="utf-16")
            df_nocbc = main(file,lecture,fechaPath)
            #azureConnection.upload_dataframe(df_nocbc,os.path.splitext(file)[0],settings.PROCESADOS_CONTAINER_NAME)
        except:
            print("No se pudo leer la hoja merica")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Kasim Histórico

# COMMAND ----------

#lista =azureConnection.blobs_from(dias=20,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.kasim,extension='xlsx',historical=True)
#for file in lista:
    #print('________   ' + file+'   ________')
    #try:
        #lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sheet_name="2")
        #df_nocbc = main(file,lecture)
        #azureConnection.upload_dataframe(df_nocbc,os.path.splitext(file)[0],settings.PROCESADOS_CONTAINER_NAME)
    #except:
        #print("No se pudo leer la hoja Kasim")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Refresco

# COMMAND ----------

lista_xls = azureConnection.blobs_from(dias=Dias, container=settings.CRUDOS_CONTAINER_NAME, basePath=settings.refresco, extension='xls')
lista_xlsx = azureConnection.blobs_from(dias=Dias, container=settings.CRUDOS_CONTAINER_NAME, basePath=settings.refresco, extension='xlsx')
lista = lista_xls + lista_xlsx
for file in lista:
    print(file)
    print('________   ' + file+'   ________')
    df_nocbc = None
    try:
        fechaPath=pd.to_datetime(file.replace(settings.refresco,'')[:10])
        lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
        df_nocbc = main(file,lecture,fechaPath)
        azureConnection.upload_dataframe(df_nocbc,os.path.splitext(file)[0],settings.PROCESADOS_CONTAINER_NAME)
    except:
        print("No se pudo leer la hoja de refresco")

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento de inventarios No CBC', ignore=False)
