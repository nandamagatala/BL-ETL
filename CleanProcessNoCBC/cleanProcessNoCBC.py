# Databricks notebook source
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install msoffcrypto-tool
# MAGIC %pip install openpyxl
# MAGIC %pip install pandas
# MAGIC %pip install fsspec
# MAGIC %pip install xlrd

# COMMAND ----------

from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
from datetime import time as dtime
import pandas as pd
import numpy as np
import warnings
import logging
import fsspec
import calendar
import time
import io
import os
# Variables
from generales import AzureConnection
from generales import GlobalLog
warnings.simplefilter("ignore")

# COMMAND ----------

# MAGIC %md
# MAGIC #Configuraciones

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
    merica      =f"{DIRECCION_ALMACENAMIENTO}/grupo_merica/"
    diccionario =f"{DIRECCION_ALMACENAMIENTO}/diccionario/"
    transmundi  =f"{DIRECCION_ALMACENAMIENTO}/transmundi/"
    refresco    =f"{DIRECCION_ALMACENAMIENTO}/refresco/"
    impadoel    =f"{DIRECCION_ALMACENAMIENTO}/impadoel/"
    corripio    =f"{DIRECCION_ALMACENAMIENTO}/corripio/"
    feduro      =f"{DIRECCION_ALMACENAMIENTO}/feduro/"
    iberia      =f"{DIRECCION_ALMACENAMIENTO}/iberia/"
    islena      =f"{DIRECCION_ALMACENAMIENTO}/islena/"
    volio       =f"{DIRECCION_ALMACENAMIENTO}/volio/"
    kasim       =f"{DIRECCION_ALMACENAMIENTO}/kasim/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='Ventas No CBC')

GLOBALLOG.info(msg='Inicio de procesamiento No CBC',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')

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

diccionario_refresco={
    'Report Date':['report_date','date'],                       # report_date         # Exist
    'Distributor':['distributor',str],                          # distributor         # Exist
    'company':['company',str],                                  # company             # Exist
    # Código cliente                                            # client_code         # NotExist
    'Customer number':['client_name',str],                      # client_name         # Exist
    'Customer number - Location (Key)':['address_client',str],  # address_client      # Exist
    'Tier 2':['channel',str],                                   # channel             # Exist
    'Material - Key':['external_sku',str],                      # sku                 # Exist
    'Material - Text':['external_sku_description',str],         # sku_description     # Exist
    'PH2 - Category':['category',str],                          # category            # Exist
    'PH9 - Brand':['brand',str],                                # brand               # Exist
    # Extension de marca                                        # brand_extension     # NotExist
    'Material - Unit Volume in ML (Key)':['ml_per_unit',float], # ml_per_unit         # Exist
    'PH5 - Package Cont.':['package',str],                      # package             # Exist
    # Sabor                                                     # flavor              # NotExist
    'Sales in Units':['sales_units',float],                     # sales_units         # Exist
    'Units per case':['units_per_box',float],                   # units_per_box       # Exist
    'Sales in Cases':['sales_cases',float],                     # sales_cases         # Exist
    'Sales Local Currency':['currency',str],                    # sales               # Exist
    'Billing doc. date':['sales_date','date'],                  # sales_date          # Exist
    # Dias hábiles                                              # days_available      # NotExist
    # Dias transcurridos                                        # days_passed         # NotExist
}

diccionario_transmundi={
    'report_date':['report_date','date'],            # report_date        # New
    'distributor':['distributor',str],               # distributor        # New
    'company':['company',str],                       # company            # Exist
    'CODCLIENTE':['client_code',float],              # client_code        # Exist
    'CLIENTE':['client_name',str],                   # client_name        # Exist
    'ORIGEN':['address_client',str],                 # address_client     # Exist
    'TARIFA':['channel',str],                        # channel            # Exist
    'REFERENCIA':['external_sku',str],               # sku                # Exist
    'DESCRIPCION':['external_sku_description',str],  # sku_description    # Exist
    'categoria':['category',str],                    # category           # New
    'LINEA':['brand',str],                           # brand              # Exist
    # Extensión de marca                             # brand_extension    # NotExist
    'FAMILIA':['ml_per_unit',str],                   # ml_per_unit        # Exist
    # Empaque                                        # package            # NotExist
    # Sabor                                          # flavor             # NotExist
    'Sum of UNIDADESTOTAL':['sales_units',float],    # sales_units        # Exist
    # Unidades por caja                              # units_per_box      # NotExist
    'Sum of CAJA':['sales_cases',float],             # sales_cases        # Exist
    # Venta en moneda local                          # sales              # NotExist
    'FECHAFACTURA':['sales_date','date'],            # sales_date         # Exist
    # dias_habiles                                   # days_available     # NotExist
    # dias_transcurridos                             # days_passed        # NotExist
    'CODVENDEDOR':['vendor_code',float],             # Extra              # Exist
    'VENDEDOR':['vendor_name',str],                  # Extra              # Exist
}

diccionario_volio={
    'Fecha_reporte':['report_date','date'],           # report_date           # Exist
    'distributor':['distributor',str],                # distributor           # New
    'company':['company',str],                        # company               # Exist
    # Código de cliente                               # client_code           # NotExist
    # Nombre de cliente                               # client_name           # NotExist
    # Ubicación                                       # address_client        # NotExist
    # Canal                                           # channel               # NotExist
    'codigo_sku':['external_sku',str],                # sku                   # Exist
    'Descripción':['external_sku_description',str],   # sku_description       # Exist
    # Categoria                                       # category              # NotExist
    # Marca                                           # brand                 # NotExist
    'extensión_de_marca':['extension_marca',str],     # brand_extension       # Exist
    'tamaño (ml)':['ml_per_unit',float],              # ml_per_unit           # Exist
    # Empaque                                         # package               # NotExist
    # Sabor                                           # flavor                # NotExist
    'venta (unidades)':['sales_units',int],           # sales_units           # Exist
    # Unidades por caja                               # units_per_box         # NotExist
    # Ventas en cajas                                 # sales_cases           # NotExist
    # Venta en moneda local                           # sales                 # NotExist
    'fecha_venta':['sales_date','date'],              # sales_date            # Exist
    'Días hábiles':['days_available',int],            # days_available        # Exist
    'Días transcurridos':['days_passed',int],         # days_passed           # Exist
}

"""
diccionario_corripio={
    #'report_date':['report_date','date'],                          # report_date         # New
    'distributor':['distributor',str],                              # distributor         # New
    'company':['company',str],                                      # company             # Exist
    #'canal':['channel',str],                                       # channel             # Exist
    #'external_sku':['external_sku',str],                           # sku                 # Exist
    #'external_sku_description':['external_sku_description',str],   # sku_description     # Exist
    'valor':['sales_cases',float],                                  # sales_cases         # Exist
    'fecha':['sales_date','date'],                                  # sales_date          # Exist
}
"""

diccionario_corripio={
    'fecha':['sales_date','date'],                                  # sales_date          # Exist
    'Fecha_reporte':['report_date','date'],                         # report_date         # New         ###
    'vendedor':['vendor_code',str],                                 # vendor_code         # New         ###
    'nombre_vendedor':['vendor_name',str],                          # vendor_name         # Exist       ###
    'coordinador_Sala':['room_coordinator',str],                    # coordinador_Sala    # New         ###*
    'Supervisor_Sala':['room_supervisor',str],                      # Supervisor_Sala     # New         ###*
    'zona_venta':['sales_zone',str],                                # zona_venta          # New         ###*
    'categoria':['category',str],                                   # category            # New         ###*
    'distributor':['distributor',str],                              # distributor         # New
    'company':['company',str],                                      # company             # Exist
    'codigo_cliente':['client_code',str],                           # client_name         # Exist       ###
    'nombre_cliente':['client_name',str],                           # client_name         # Exist       ###
    'codigo_sku':['external_sku',str],                              # sku                 # Exist       ###
    'desc_articulo':['external_sku_description',str],               # sku_description     # Exist       ###
    'marca':['brand',str],                                          # brand               # Exist       ###
    'sabor':['flavor',str],                                         # flavor              # Exist       ###
    'fact estadisticas':['fact_statistics',float],                  # sales_units         # Exist       ###*
    'cantidad_unidades':['sales_units',float],                      # sales_units         # Exist       ###
    'cantidad_cajas':['sales_cases',float],                         # sales_cases         # Exist       ###
    'ventasMonedaLocal':['sales',float],                            # sales               # Exist       ###
    'ventaMes':['month_sales',float],                               # sales               # Exist       ###*
    'tipo_articulo':['sku_type',str],                               # tipo_articulo       # New         ###*
    'desc_canal':['channel',str],                                   # desc_canal          # New         ###*
    'valor':['sales_cases',float],                                  # sales_cases         # Exist
}

diccionario_impadoel_historico={
    'fecha_reporte':['report_date','date'],            # report_date        # Exist
    'distribuidor':['distributor',str],                # distributor        # Exist
    'company':['company',str],                         # company            # Exist
    'codigo_cliente':['client_code',str],              # client_code        # Exist
    'nombre_cliente':['client_name',str],              # client_name        # Exist
    # Ubicación                                        # address_client     # NotExist
    # Canal                                            # channel            # NotExist
    'codigo_sku':['external_sku',str],                 # sku                # Exist
    'descripcion':['external_sku_description',str],    # sku_description    # Exist
    # Categoría                                        # category           # NotExist
    # Marca                                            # brand              # NotExist
    # Extensión de marca                               # brand_extension    # NotExist
    # Tamaño (ml)                                      # ml_per_unit        # NotExist
    # Empaque                                          # package            # NotExist
    # Sabor                                            # flavor             # NotExist
    # Venta (unidades)                                 # sales_units        # NotExist
    # Unidades por caja                                # units_per_box      # NotExist
    'venta_cajas':['sales_cases',float],               # sales_cases        # Exist
    'venta_moneda_local':['sales',float],              # sales              # Exist
    'fecha_venta':['sales_date','date'],               # sales_date         # Exist
    # Dias hábiles                                     # days_available     # NotExist
    # Dias transcurridos                               # days_passed        # NotExist
}

diccionario_impadoel={
    'report_date':['report_date','date'],               # report_date          # New
    'distributor':['distributor',str],                  # distributor          # New
    'company':['company',str],                          # company              # Exist
    'NO. CLIENTE':['client_code',str],                  # client_code          # Exist
    'NBR. CLIENTE':['client_name',str],                 # client_name          # Exist
    # Ubicación                                         # address_client       # NotExist
    # Canal                                             # channel              # NotExist
    #"ARTICULO"   :['external_sku',str],                # sku                  # Exist
    'ARTICULO':['external_sku_description',str],        # sku_description      # Exist
    # Extensión de marca                                # category             # NotExist
    'NBR MARCA':['brand',str],                          # brand                # Exist
    # Tamaño (ml)                                       # brand_extension      # NotExist
    # Empaque                                           # ml_per_unit          # NotExist
    # Sabor                                             # package              # NotExist
    # Flavor                                            # flavor               # NotExist
    'VENTA REAL(U)':['sales_units',float],              # sales_units          # Exist
    # Unidades por caja                                 # units_per_box        # NotExist
    # Sales Cases                                       # sales_cases          # NotExist
    'VENTA REAL($)':['sales',float],                    # sales                # Exist
    'sales_date':['sales_date','date'],                 # sales_date           # Exist
    # Dias hábiles                                      # days_available       # NotExist
    # Dias transcurridos                                # days_passed          # NotExist
    # Nuevos                                            #
    'CIA'             :['cia',str],                     # New
    'MARCA'           :['marca',str],                   # New
    'VENDEDOR'        :['vendedor',str],                # New
    'NBR. VENDEDOR'   :['nbr_vendedor',str],            # New
    'VENTA NETA(U)'   :['venta_neta_u',str],            # New
    'VENTA NETA($)'   :['venta_neta_d',str],            # New
    'VENTA BRUTA(U)'  :['venta_bruta_u',str],           # New
    'VENTA BRUTA($)'  :['venta_bruta_d',str],           # New
    'IMPA OFERTA(U)'  :['impa_oferta_u',str],           # New
    'PROVE OFERTA(U)' :['prove_oferta_u',str],          # New
    'DESCTO PROVE(U)' :['descto_prove_u',str],          # New
    'DESCTO PROVE(%)' :['descto_prove_p',str],          # New
    'NOMBRE_CIA'      :['cia_name',str],                # New
    'ANIO'            :['year',str],                    # New
    'MES'             :['month',str],                   # New
    'DIA'             :['day',str],                     # New
    'SEMANA'          :['week',str],                    # New
    'RUC'             :['ruc',str],                     # New
    'UPC'             :['upc',str],                     # New
    'EAN'             :['ean',str],                     # New
    'AREA'            :['area',str],                    # area               # New
    'SUCURSAL CLIENTE':['client_office',str],           # client_branch      # New
    'NO CLIENTE'      :['client_code',str],             # client_code        # New
    'CLIENTE'         :['client_name',str],             # client_name        # New
    'TIPO CLIENTE'    :['client_type',str],             # client_type        # New
    'NO ARTI IMPA'    :['external_sku',str],            # external_skuv      # New
}

diccionario_feduro={
    'Report Date':['report_date','date'],              # report_date         # Exist
    'distributor':['distributor',str],                 # distributor         # Exist
    'company':['company',str],                         # company             # Exist
    # Código cliente                                   # client_code         # NotExist
    #'Customer number':['client_name',str],            # client_name         # Exist
    #'Tier 2':['channel',str],                         # channel             # Exist
    'Codigo Producto':['external_sku',str],            # sku                 # Exist
    'Sku Nombre':['external_sku_description',str],     # sku_description     # Exist
    #'PH2 - Category':['category',str],                # category            # Exist
    'Marcas Productos':['brand',str],                  # brand               # Exist
    # Extension de marca                               # brand_extension     # NotExist
    #'PH5 - Package Cont.':['package',str],            # package             # Exist
    # Sabor                                            # flavor              # NotExist
    'U_Fact':['sales_cases',float],                    # sales_units         # Exist
    #'Units per case':['units_per_box',float],         # units_per_box       # Exist
    #'Sales in Cases':['sales_cases',float],           # sales_cases         # Exist
    #'Sales Local Currency':['currency',str],          # sales               # Exist
    'MontoVentas':['sales',float],                     # sales               # Exist
    'Fecha':['sales_date','date'],                     # sales_date          # Exist
    'Casa Contable':['casa_contable',str],             # sales_date          # Exist
    'Categoria Producto':['categoria_producto',str],   # sales_date          # Exist
}

diccionario_kasim={
    'report_date':['report_date','date'],                 # sales_date          # Exist
    'sales_date':['sales_date','date'],                   # report_date         # Exist
    'distributor':['distributor',str],                    # distributor         # Exist
    'company':['company',str],                            # company             # Exist
    # Código cliente                                      # client_code         # NotExist
    #'Customer number':['client_name',str],               # client_name         # Exist
    #'Tier 2':['channel',str],                            # channel             # Exist
    'sku':['external_sku',str],                           # sku                 # Exist
    'sku_description':['external_sku_description',str],   # sku_description     # Exist
    #'PH2 - Category':['category',str],                   # category            # Exist
    #'Marcas Productos':['brand',str],                    # brand               # Exist
    # Extension de marca                                  # brand_extension     # NotExist
    #'PH5 - Package Cont.':['package',str],               # package             # Exist
    # Sabor                                               # flavor              # NotExist
    'sales_cases':['sales_cases',float],                  # sales_units         # Exist
    #'Units per case':['units_per_box',float],            # units_per_box       # Exist
    #'Sales in Cases':['sales_cases',float],              # sales_cases         # Exist
    'flavor':['flavor',str],                              # flavor              # Exist
    'size':['size',str],                                  # size                # Exist
    'category':['category',str],                          # category            # Exist
    'address_client':['address_client',str],              # address_client      # Exist
    'month':['sales',str],                                # sales               # Exist
    'days_elapsed':['sales_date',int],                    # sales_date          # Exist
    'business_days':['business_days',int],                # sales_date          # Exist
}

diccionario_iberia={
    'report_date':['report_date','date'],                   # report_date       # Exist
    'distributor':['distributor',str],                      # distributor       # Exist
    'company':['company',str],                              # company           # Exist
    'Description':['external_sku_description',str],         # sales_units       # Exist
    'Code':['external_sku',str],                            # sales_units       # Exist
    '1 Month Qty Shipped This':['sales_cases',float],       # sales_date        # Exist
    '1 Month Inv Qty (On Hand) This':['inventory',float],   # sales             # Exist
    'SalesDate':['sales_date','date'],                      # sales_date        # Exist
    'Company':['company',str],                              # sales_date        # Exist
    'original_company':['original_company',str],            # sales_date        # Exist
}

diccionario_islena={
    'report_date':['report_date','date'],              # report_date       # Exist
    'distributor':['distributor',str],                 # distributor       # Exist
    'Año':['year',str],                                # distributor       # Exist
    'Mes':['month',str],                               # distributor       # Exist
    'Descripcion':['external_sku_description',str],    # sales_units       # Exist
    'Sabor':['flavor',str],                            # sales_date        # Exist
    'Venta CJF':['sales_cases',float],                 # sales_date        # Exist
    'Venta Unidad':['sales_units',float],              # sales_date        # Exist
    'sales_date':['sales_date','date'],                # sales_date        # Exist
    'Nombre Cliente':['client_name',str],              # client_name       # Exist
    'company':['company',str],                         # sales_date        # Exist
}

diccionario_merica={
    'fecha_reporte':['report_date','date'],             # report_date         # Exist
    'distribuidor':['distributor',str],                 # distributor         # Exist
    'codigo_cliente':['client_code',str],               # client_code         # Exist
    'nombre_cliente':['client_name',str],               # client_name         # Exist
    'codigo_sku':['external_sku',str],                  # sku                 # Exist
    'sku_descripcion':['external_sku_description',str], # sku_description     # Exist
    'venta_unidades':['sales_units',float],             # sales_units         # Exist
    'venta_cajas':['sales_cases',float],                # sales_cases         # Exist
    'venta_moneda_local':['sales',float],               # sales               # Exist
    'fecha_venta':['sales_date','date'],                # sales_date          # Exist
    'company':['company',str],                          # compay              # Exist
    'original_company':['original_company',str],        # original_company    # Exist
    'DELEGACION':["delegacion", str]                    # delegacion          # Exist
}

diccionario_diccionario={
    'sku'                        :['internal_sku',str],
    'codigo_sku_externo'         :['external_sku',str],             # sku
    'distribuidor'               :['external_distributor',str],
    'descripcion_sku_externo'    :['external_sku_description',str], # sku_description
    'descripcion_sku'            :['internal_sku_description',str],
    'categoria'                  :['internal_category',str],
    'marca'                      :['internal_brand',str],
    'tamano_ml'                  :['internal_ml_per_unit',str],
    'empaque'                    :['internal_package',str],
    'sabor'                      :['internal_flavor',str],
    'unidades_caja'              :['internal_units_per_box',float],
    'relacion'                   :['relation',float],
}

# COMMAND ----------

# MAGIC %md
# MAGIC # Definiciones de nombres y tipos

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

def limpieza_corripio(df_general):
    column_names=df_general.columns.tolist()
    column_names=[x.lower() for x in column_names]

    if ('facturado día físico' in column_names) or ('facturado físico' in column_names):
        index_column=column_names.index('facturado día físico') if 'facturado día físico' in column_names else column_names.index('facturado físico')
        df_general=df_general.iloc[:,index_column:]
        df_general = pd.concat([df_general.columns.to_frame().T, df_general], ignore_index=True)
        df_general.columns = range(len(df_general.columns))

    df_general=resetNameIndex(df_general)
    IY=buscarFila('Facturado Día Físico',df_general,0)
    if IY==-1:
        IY=buscarFila('Facturado Físico',df_general,0)
    if IY==-1:
        df_general.drop([0], axis=1, inplace=True)
        IY=buscarFila('Facturado Día Físico',df_general,1)
    if IY==-1:
        IY=buscarFila('Facturado Físico',df_general,1)

    df_general.iloc[IY,0]='canal'
    df_general.iloc[IY,1]='sku'
    canal=""
    for i in range(IY+1,df_general.shape[0]):
        if pd.isna(df_general.iloc[i,0]):
            df_general.iloc[i,0] = canal
        else:
            canal=df_general.iloc[i,0]
    for i in range(IY+1,df_general.shape[0]):
        if pd.isna(df_general.iloc[i,1]):
            df_general.iloc[i,1] = canal
        else:
            canal=df_general.iloc[i,1]

    if str(df_general.iloc[IY,-1]).strip().lower() == 'total':
        df_tabla=resetNameIndex(df_general.iloc[IY:-2,:-1])
    else:
        df_tabla=resetNameIndex(df_general.iloc[IY:-2,:])
    for i in reversed(range(df_tabla.shape[0])):
        if 'total' in df_tabla.iloc[i,1].strip().lower():
            df_tabla.drop([i], axis=0, inplace=True)

    df_tabla.reset_index(drop=True,inplace=True)
    for i in reversed(range(df_tabla.shape[0])):
        if 'total' in df_tabla.iloc[i,0].strip().lower():
            df_tabla.drop([i], axis=0, inplace=True)

    df_tabla.columns = df_tabla.iloc[0]
    df_tabla.drop([0], axis=0, inplace=True)
    df_tabla.reset_index(inplace=True,drop=True)
    nombres=df_tabla.iloc[:,:2]
    valores=df_tabla.iloc[:,2:]
    columnas=list(df_tabla.iloc[:,2:])

    df_general=convertirATabla(valores,columnas,pd.DataFrame([]),resetNameIndex(nombres))
    df_general.rename(columns={'C0':'desc_canal','C1':'sku','nombre':'fecha'},inplace=True)
    df_general['codigo_sku'] = df_general['sku'].str.split('-').str[0]
    df_general['desc_articulo'] = df_general['sku'].str.split('-').str[1]
    df_general.drop(['sku'], axis=1, inplace=True)
    return df_general

def limpieza_corripio_2(df_general):
    df_general.reset_index(inplace=True)
    df_general.columns = df_general.columns[1:].tolist() + df_general.columns[:1].tolist()
    df_general.drop(columns=["index"],inplace=True)
    df_general.reset_index(drop=True,inplace=True)
    if "sales_date" not in df_general.columns:
        df_general["fecha"]=df_general["Fecha_reporte"]
        df_general["fecha"]=pd.to_datetime(df_general["fecha"], format="%m/%d/%Y", errors='coerce')
        df_general["fecha"]=df_general["fecha"].dt.strftime("%d/%m/%Y")
        df_general["fecha"]=df_general["fecha"].astype(str)
    else:
        df_general.rename(columns={"sales_date":"fecha"},inplace=True)
    return df_general

def limpieza_feduro(df_feduro,filename):
    ###############################################################################
    filename=str(filename).lower()
    filename_t=str(filename.replace(filename.split(' ')[0],'')).strip()
    filename_t=filename_t.replace('.xlsx','')
    meses={'enero':'january','febrero':'february','marzo':'march','abril':'april','mayo':'may','junio':'june','julio':'july','agosto':'august','septiembre':'september','octubre':'october','noviembre':'november','diciembre':'december'}
    for i in meses.keys():
        if i in filename_t:
            filename_t=filename_t.replace(i,meses[i])
    filename_t=datetime.strptime(filename_t,'%d %B %Y').strftime('%Y-%m-%d')
    ###############################################################################
    df_feduro = resetNameIndex(df_feduro)
    YPeriodo, XPeriodo = find_value(df_feduro, 'Periodo')
    periodo = df_feduro.iloc[YPeriodo, XPeriodo+1]
    inicioX, inicioY = find_value(df_feduro, 'Casa Contable')
    ###############################################################################
    tablaNormal=buscarTablaNormal(inicioY,inicioX,df_feduro)
    if ('total' in str(tablaNormal.iloc[-1,0]).lower()):
        tablaNormal=tablaNormal.iloc[:-1,:]
    tablaNormal['Sku Nombre']=tablaNormal['Producto Codigo y Nombre'].str.split('-',expand=True)[2]
    tablaNormal['Sku Nombre']=tablaNormal['Sku Nombre'].str.strip()
    tablaNormal.drop('Producto Codigo y Nombre',axis=1,inplace=True)
    año_venta = periodo.split(' ')[0]
    mes_venta = str(periodo.split(' ')[1]).lower()
    mes_venta = list(map(lambda x: x.lower(), calendar.month_name)).index(mes_venta)
    tablaNormal['Fecha']=pd.to_datetime(f'{año_venta}-{mes_venta}-01')
    tablaNormal['Report Date']=filename_t
    ###############################################################################
    return tablaNormal

def limpieza_kasim(df_kasim,report_date):
    names=['size','flavor','category','sku','sku_description']
    df_kasim.rename(columns=dict(zip(df_kasim.columns[:5], names)), inplace=True)
    df_kasim = df_kasim.iloc[:,:17]
    df_kasim = df_kasim.melt(id_vars=names, var_name = 'sales_date', value_name = 'sales_cases')
    #df_kasim = df_kasim.dropna(subset=["sku"])
    df_kasim['sku_description'] = df_kasim['sku_description'].astype(str)
    # eliminar los sku's que tengan "total" en el nombre evaluándolo en minúscula
    df_kasim = df_kasim[~df_kasim['sku_description'].str.lower().str.contains("total")]
    df_kasim['sales_cases'] = df_kasim['sales_cases'].astype(str)
    df_kasim['sales_cases'] = df_kasim['sales_cases'].str.strip()
    df_kasim = df_kasim[df_kasim.sales_cases != "nan"]
    df_kasim = df_kasim[df_kasim.sales_cases != ""]
    df_kasim['sku'] = df_kasim['sku'].replace('nan', np.nan)
    df_kasim['sku'] = df_kasim['sku'].astype(float)
    df_kasim['sku'] = df_kasim['sku'].astype('Int64')
    df_kasim['report_date'] = report_date
    # Si el sales_date esta en el mismo mes que report_date cambiar el sales_date a report_date
    # Y si el sales_date esta en el mes anterior a report_date, colocar el sales_date al ultimo dia del mes
    df_kasim['sales_date'] = pd.to_datetime(df_kasim['sales_date'],errors='coerce',format='%Y-%m-%d')
    #df_kasim['sales_date'] = df_kasim['sales_date'].dt.date
    df_kasim['report_date'] = pd.to_datetime(df_kasim['report_date'],errors='coerce',format='%Y-%m-%d')
    #df_kasim['report_date'] = df_kasim['report_date'].dt.date
    df_kasim = df_kasim.dropna(subset=["sales_date"])
    # crear columna año y mes
    df_kasim['year_month_sales'] = df_kasim['sales_date'].dt.strftime('%Y%m').astype(int)
    df_kasim['year_month_report'] = df_kasim['report_date'].dt.strftime('%Y%m').astype(int)
    # comparar año y mes
    df_kasim.loc[(df_kasim['year_month_sales'] == df_kasim['year_month_report']), 'sales_date'] = df_kasim['report_date']
    # para el caso de que el sales_date en formato año, mes sea menor al report_date en formato año, mes, colocar el ultimo dia del mes
    df_kasim.loc[(df_kasim['year_month_sales'] < df_kasim['year_month_report']), 'sales_date'] = df_kasim['sales_date'] + pd.offsets.MonthEnd(0)
    # eliminar columnas
    df_kasim.drop(['year_month_sales','year_month_report'], axis=1, inplace=True)
    return df_kasim

def limpieza_iberia(df_iberia):
    # DATE
    SalesDate=df_iberia.columns.tolist()[0]
    SalesDate=SalesDate.split("Days")[1].strip()[:10]
    SalesDate=SalesDate.split("/")[1]+"/"+SalesDate.split("/")[0]+"/"+SalesDate.split("/")[2]
    fileProduct=df_iberia.iloc[4,0].split(":")[2].split("\\")[0]
    salesDate=pd.to_datetime(SalesDate)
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
    dfTerminado['SalesDate']=salesDate
    ################
    dfTerminado['Code']=dfTerminado['Product Description[COProduct]'].str.split(':').str[0]
    dfTerminado['Description']=dfTerminado['Product Description[COProduct]'].str.split(':').str[1]
    dfTerminado['Product Description[COProduct]']=dfTerminado['Product Description[COProduct]'].str.strip()
    dfTerminado['Code']=dfTerminado['Code'].str.strip()
    dfTerminado['Description']=dfTerminado['Description'].str.strip()
    columns=["Company","1 Month Qty Shipped This","SalesDate","1 Month Inv Qty (On Hand) This","Month to Date Inv Qty (On Hand) This","Code","Description"]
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
    dfTerminado['original_company']=dfTerminado['Company']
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
    dfTerminado['Company']=dfTerminado['Company'].replace(np.nan,fileProduct)
    dfTerminado['original_company']=dfTerminado['original_company'].replace(np.nan,fileProduct)
    return dfTerminado

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clase de Limpieza

# COMMAND ----------

class No_CBC:
    def limpieza_personalizada(self,columna,nombre_columna):
        try:
            columna=columna.astype(str).str.strip()
            if nombre_columna=='ml_per_unit':
                columna=columna.astype(str).str.strip()
                columna=columna.replace('ml','',regex=True)
                columna=columna.replace('Ml','',regex=True)
                columna=columna.replace('ML','',regex=True)
                columna=columna.replace('ML','',regex=True)
                columna=columna.replace('LT','',regex=True)
                columna=columna.astype(str).str.strip()
                columna=columna.astype(int)
            if nombre_columna=="client_name":
                columna=columna.str.replace('"','')
            if nombre_columna=="sku_description":
                columna=columna.str.replace('"','')
            if nombre_columna=="sales":
                columna=columna.str.replace(",",".")
            if nombre_columna=="venta_real_d":
                columna=columna.str.replace(",",".")
            if nombre_columna=="venta_neta_d":
                columna=columna.str.replace(",",".")
            if nombre_columna=="descto_prove_u":
                columna=columna.str.replace(",",".")
            if nombre_columna=="descto_prove_p":
                columna=columna.str.replace(",",".")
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
        try:
            try:
                # Se limpian los distribuidores con las funciones especificas para cada uno
                file=dataframeO
                if nombre_fuente=='corripio':
                    try:
                        file=limpieza_corripio(file)
                    except:
                        print("Entrando al except de corripio")
                        file=limpieza_corripio_2(file)
                if nombre_fuente=='kasim':
                    file=limpieza_kasim(file,pathDate)
                if nombre_fuente=='iberia' and 'historico' not in filename:
                    file=limpieza_iberia(file)
                    file=self.agregar_columnas_especifico(file,'distributor','IBERIA')
                    file=self.agregar_columnas_especifico(file,'report_date',pathDate)
                file.columns = file.columns.str.strip()
                if nombre_fuente=='transmundi' and 'historico' not in filename:
                    file.iloc[:,0]=file.iloc[:,0].astype(str)
                    if 'total' in str(file.iloc[-1,0]).strip().lower():
                        file.drop(file.tail(1).index,inplace=True)
                    fecha=filename[29:-5]
                    len_fecha=len(fecha)
                    if len_fecha<9:
                        fecha="31-12-2021"
                    file=self.agregar_columnas_especifico(file,'report_date',fecha)
                    file=self.agregar_columnas_especifico(file,'categoria','NÉCTARES')
                    file=self.agregar_columnas_especifico(file,'distributor','TRANSMUNDI')
                    file=self.agregar_columnas_especifico(file,'company','TRANSMUNDI')
                    file['REFERENCIA'] = file['REFERENCIA'].astype(str)
                    file['REFERENCIA'] = file['REFERENCIA'].str.replace('.0', '')
                if nombre_fuente=='corripio':
                    file=self.agregar_columnas_especifico(file,'Fecha_reporte',pathDate)
                    file=self.agregar_columnas_especifico(file,'distributor','CORRIPIO')
                    file=self.agregar_columnas_especifico(file,'company','CORRIPIO')
                if nombre_fuente=='grupo_merica':
                    if "" in file.columns:
                        file.drop('',axis=1,inplace=True)
                    if "venta_cajas" in file.columns:
                        file.drop('venta_cajas',axis=1,inplace=True)
                    file.reset_index(inplace=True,drop=True)
                    file["fecha_reporte"]=file["fecha_reporte"].astype(str).str.strip()
                    file["fecha_venta"]=file["fecha_venta"].astype(str).str.strip()
                    file["fecha_reporte"]=pd.to_datetime(file["fecha_reporte"],format="%d-%m-%Y")
                    file["fecha_venta"] = pd.to_datetime(file["fecha_venta"], format="%d-%m-%Y")
                    #file["venta_cajas"]=file["venta_cajas"].astype(str).str.strip()
                    file["venta_moneda_local"]=file["venta_moneda_local"].astype(str).str.strip()
                    file["venta_unidades"]=file["venta_unidades"].astype(str).str.strip()
                    #file["venta_cajas"]=file["venta_cajas"].apply(lambda x: float(x.replace(",",".")))
                    file["venta_moneda_local"]=file["venta_moneda_local"].apply(lambda x: float(x.replace(",",".")))
                    file["venta_unidades"]=file["venta_unidades"].apply(lambda x: float(x.replace(",",".")))
                    file["venta_unidades"]=file["venta_unidades"].apply(lambda x: round(x))
                    file["nombre_cliente"]=file["nombre_cliente"].fillna("")
                    file["distribuidor"]='GRUPO MERICA'
                    file=self.agregar_columnas_especifico(file,'company','GRUPO MERICA')
                if nombre_fuente=='kasim':
                    file=self.agregar_columnas_especifico(file,'distributor','Kasim')
                    file=self.agregar_columnas_especifico(file,'company','Kasim')
                    file=self.agregar_columnas_especifico(file,'address_client','USA')
                if nombre_fuente=='volio':
                    file=self.agregar_columnas_especifico(file,'distributor','VOLIO')
                    file=self.agregar_columnas_especifico(file,'company','VOLIO')
                if nombre_fuente=='feduro' and 'historico' not in filename:
                    filename=str(filename).lower().replace('cierre','01')
                    filename=str(filename).lower().replace('setiembre','septiembre')
                    file=limpieza_feduro(file,filename)
                    file=self.agregar_columnas_especifico(file,'distributor','FEDURO')
                    file=self.agregar_columnas_especifico(file,'company','FEDURO')
                if nombre_fuente=='impadoel':
                    #fecha=filename.split('_')[-1].split('.')[0].replace('-','/')
                    #fecha=fecha.replace('impadoel','')
                    file=self.agregar_columnas_especifico(file,'report_date',pathDate)
                    file["sales_date"] = file["DIA"].astype(str) +"/" + file["MES"].astype(str) + "/" + file["ANIO"].astype(str) 
                    file["sales_date"] = pd.to_datetime(file["sales_date"], format="%d/%m/%Y")
                    file=self.agregar_columnas_especifico(file,'distributor','IMPA DOEL')
                    file=self.agregar_columnas_especifico(file,'company','IMPA DOEL')
                if nombre_fuente =='refresco':
                    file=file.dropna(subset=['Billing doc. date'])
                    file=self.agregar_columnas_especifico(file,'company','REFRESCO')
                if nombre_fuente =='islena':
                    file.rename(columns={'Venta Unidades':'Venta Unidad'},inplace=True)
                    if "Descripcion" not in file.columns:
                        file.columns = file.iloc[0]
                        file = file.iloc[1:]
                        file.reset_index(drop=True, inplace=True)
                    file=self.agregar_columnas_especifico(file,'report_date',pathDate)
                    file=self.agregar_columnas_especifico(file,'distributor','ISLEÑA')
                    file=self.agregar_columnas_especifico(file,'company','ISLEÑA')
                    file['Mes']=file['Mes'].str.strip()
                    meses={'enero':'january','febrero':'february','marzo':'march','abril':'april','mayo':'may','junio':'june','julio':'july','agosto':'august','septiembre':'september','octubre':'october','noviembre':'november','diciembre':'december'}
                    for i in meses.keys():
                        file['Mes']=file['Mes'].replace(i,meses[i])
                    file['sales_date'] = pd.to_datetime(file['Año'].astype(str) + file['Mes'], format='%Y%B')
                # Una vez realizada la funcion especifica de cada uno
                # Se renombran las columnas declaradas en el diccionario
                # Tambien se convierten a los tipos de datos
                for j in file.columns.to_list():
                    try:
                        new_name=diccionario_columnas[j][0]
                        file.rename(columns={j:new_name},inplace=True)
                        file[new_name]=self.limpieza_personalizada(file[new_name],new_name)
                        if diccionario_columnas[j][1]=='date':
                            if nombre_fuente=='corripio' and new_name=='sales_date':
                                try:
                                    file[new_name]=pd.to_datetime(file[new_name],format='%d/%m/%Y')
                                except:
                                    file[new_name]=pd.to_datetime(file[new_name])
                            if nombre_fuente=='transmundi' and new_name=='report_date' and 'historico' not in filename:
                                file[new_name]=pd.to_datetime(file[new_name], format='%d-%m-%Y')
                            file[new_name]=pd.to_datetime(file[new_name].astype(str).str[:10], format='%Y-%m-%d', errors='coerce')
                        else:
                            file[new_name]=file[new_name].astype(diccionario_columnas[j][1])
                    except Exception as e:
                        #print(file)
                        print(f"Error en limpieza de columna {j}")
                        print(f"Error {e}")
                # Al terminar de converitr las columnas se pasan a mayusculas las siguientes columnas:
                if 'external_sku_description' in file.columns.to_list():
                    file['external_sku_description']=file['external_sku_description'].str.upper()
                if 'distributor' in file.columns.to_list():
                    file['company']=file['company'].str.upper()
                    file['distributor']=file['distributor'].str.upper()
                # Tambien se aplica un strip a las columnas strings
                for j in file.columns.to_list():
                    if file[j].dtype=='object':
                        file[j]=file[j].str.strip()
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
	inputPath=str_path.replace(file_name,'')
	sourceOrigin=splitInput[2]
	return inputPath,sourceOrigin,file_name

# Función encargada de la limpieza de los archivos
def main(filename,df_entrada,fechaPath=None):
    # obtiene los datos del origen, como la fecha del archivo a travez del path y el nombre del distribuidor
    outputPath,sourceOrigin,file_name=metadata_path(filename)
    # Verificar que el archivo traiga datos sino devuelve None
    try:
        print('Entrada shape: '+ str(df_entrada.shape))
    except:
        return None,pd.DataFrame([]),None

    # Se asigna un diccionario relacionado con el distribuidor de origen, estos diccionarios estan declarados arriba
    flagDiccionary=True
    if sourceOrigin == 'corripio':
        diccionario=diccionario_corripio
    elif sourceOrigin == 'refresco':
        diccionario=diccionario_refresco
    elif sourceOrigin == 'volio':
        diccionario=diccionario_volio
    elif sourceOrigin == 'feduro':
        if 'historico' in file_name:
            diccionario=diccionario_impadoel_historico
        elif 'historico' not in file_name:
            diccionario=diccionario_feduro
    elif sourceOrigin == 'kasim':
        diccionario=diccionario_kasim
    elif sourceOrigin == 'grupo_merica':
        diccionario=diccionario_merica
    elif sourceOrigin == 'iberia':
        if 'historico' in file_name:
            diccionario=diccionario_impadoel_historico
        elif 'historico' not in file_name:
            diccionario=diccionario_iberia
    elif sourceOrigin == 'islena':
        diccionario=diccionario_islena
    elif sourceOrigin == 'impadoel':
        diccionario=diccionario_impadoel
    elif sourceOrigin == 'transmundi':
        if ('historico' in file_name):
            diccionario=diccionario_impadoel_historico
        elif ('historico' not in file_name):
            diccionario=diccionario_transmundi
    elif sourceOrigin == 'diccionario':
        diccionario=diccionario_diccionario

    # Se realiza una limpieza pocamente diferente para el diccionario
    if flagDiccionary:
        limpieza=No_CBC()
        # Llama a la clase de limpieza
        df_nocbc= limpieza.funcion_limpieza(df_entrada,diccionario,sourceOrigin,file_name,fechaPath)
        print('salida shape : '+ str(df_nocbc.shape))
        print('outputPath: '+'zona-procesados/'+ str(filename))
        if 'sales_date' in df_nocbc.columns:
            df_nocbc['year']=df_nocbc['sales_date'].dt.year
            df_nocbc = df_nocbc.applymap(lambda x: x.upper() if type(x) is str else x)
        if ("original_company" not in df_nocbc.columns) and ("company" in df_nocbc.columns):
            df_nocbc["original_company"] = df_nocbc["company"]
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
Dias=2

# COMMAND ----------

# MAGIC %md
# MAGIC ## Distribuidores

# COMMAND ----------

# MAGIC %md
# MAGIC ### Corripio

# COMMAND ----------

lista_xlsx = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.corripio,extension='xlsx')
#lista_csv = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.corripio,extension='csv')
lista_csv=[]
lista=lista_xlsx+lista_csv

for file in lista:
    pathDate=pd.to_datetime(file.replace(settings.corripio,'')[:10])
    print('________   ' + file+ '   ________')
    if "csv" in file:
        lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sep="|",skiprows=1,encoding="latin-1")
    else:
        lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    df_nocbc = main(file,lecture,pathDate)
    if len(df_nocbc) > 0:
        azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Refresco

# COMMAND ----------

lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.refresco,extension='xlsx')
for file in lista:
    print('________   ' + file+ '   ________')
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    df_nocbc = main(file,lecture)
    azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Impadoel

# COMMAND ----------

lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.impadoel,extension='csv')
for file in lista:
    if ('vtaclientevendedorubicacion_diasemanamesanio' in file):
        fechaPath=pd.to_datetime(file.replace(settings.impadoel,'')[:10])
        print('________   ' + file+ '   ________')
        lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,encoding="latin1")
        df_nocbc = main(file,lecture,fechaPath)
        azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transmundi

# COMMAND ----------

lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.transmundi,extension='xlsx')
for file in lista:
    print('________   ' + file+'   ________')
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    df_nocbc = main(file,lecture)
    azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Volio

# COMMAND ----------

lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.volio,extension='xlsx')
for file in lista:
    print('________   ' + file+ '   ________')
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    df_nocbc = main(file,lecture)
    azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Feduro

# COMMAND ----------

lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.feduro,extension='xlsx')
for file in lista:
    if "reporte_de_ventas_feduro_" in file:
        print('________   ' + file+ '   ________')
        lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
        df_nocbc = main(file,lecture)
        azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### kasim

# COMMAND ----------

def incremental_kasim(kasimToDate,newKasim):
    kasimHistorical=kasimToDate.copy()
    if kasimToDate.shape[0]==0:
        return newKasim
    # crear una nueva columna con el mes y el año
    kasimToDate['year_month'] = kasimToDate['sales_date'].dt.strftime('%Y%m')
    kasimToDate['year_month'] = kasimToDate['year_month'].astype(int)
    newKasim['year_month'] = newKasim['sales_date'].dt.strftime('%Y%m')
    newKasim['year_month'] = newKasim['year_month'].astype(int)
    # Agrupar por external_sku,external_sku_description,  year_month y sumar las ventas
    kasimMonth = kasimToDate.groupby(['external_sku','external_sku_description','year_month']).agg({'sales_cases':'sum'}).reset_index()
    kasimMonth.rename(columns={'sales_cases':'sales_cases_month'},inplace=True)
    # hacer join entre el mensual y el nuevo reporte
    newKasim = newKasim.merge(kasimMonth, on=['external_sku','external_sku_description','year_month'], how='left')
    newKasim['sales_cases_month'] = newKasim['sales_cases_month'].fillna(0)
    # restar las ventas del mes a las ventas del dia si las ventas 
    newKasim['sales_cases'] = newKasim['sales_cases'] - newKasim['sales_cases_month']
    newKasim = newKasim[newKasim['sales_cases']!=0]
    newKasim.drop(['sales_cases_month','year_month'],axis=1,inplace=True)
    newKasim = pd.concat([kasimHistorical,newKasim])
    return newKasim

# Calcular los dias de diferencia desde el primer dia del año hasta la fecha actual
firstDay = datetime.now().replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
DiasKasim=((datetime.now()-(firstDay)).days)+5

lista_xlsx = azureConnection.blobs_from(dias=DiasKasim,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.kasim,extension='xlsx')
lista_xlsm = azureConnection.blobs_from(dias=DiasKasim,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.kasim,extension='xlsm')
lista=lista_xlsx+lista_xlsm

kasimToDate=pd.DataFrame([])
for file in lista:
    fechaPath=pd.to_datetime(file.replace(settings.kasim,'')[:10])
    print('________   ' + file+ '   ________')
    print('|->',fechaPath)
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sheet_name=0)
    df_nocbc = main(file,lecture,fechaPath)
    df_nocbc = df_nocbc[df_nocbc['sales_cases']!=0]
    df_kasim = df_nocbc[df_nocbc['sales_cases'].notna()]
    kasimToDate = incremental_kasim(kasimToDate,df_kasim)
    kasimToDate.loc[kasimToDate['external_sku']=='<NA>','external_sku']=""
    print('Agrupacion: '+ str(df_kasim.shape))
    file = file.replace('/kasim/','/kasim/kasim/')
    print(file)
    azureConnection.upload_dataframe(kasimToDate,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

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
    df_nocbc = main(file,lecture,fechaPath)
    allCompanies=pd.concat([allCompanies,df_nocbc],ignore_index=True)
    azureConnection.upload_dataframe(allCompanies,file.replace(file.split('/')[-1],'allCompanies'),settings.PROCESADOS_CONTAINER_NAME)
    fechaA=fechaPath

# COMMAND ----------

# MAGIC %md
# MAGIC ### Isleña

# COMMAND ----------

lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.islena,extension='xlsx')
for file in lista:
    fechaPath=pd.to_datetime(file.replace(settings.islena,'')[:10])
    print('________   ' + file+ '   ________')
    lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    df_nocbc = main(file,lecture,fechaPath)
    df_nocbc['diff'] = (df_nocbc['sales_units']/12 - df_nocbc['sales_cases']).round(0)
    print(df_nocbc[df_nocbc['diff'] != 0])
    azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Grupo Merica

# COMMAND ----------

lista = azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.merica,extension='csv')
for file in lista:
    if "reporte_de_ventas_grupo_merica" in file:
        print('________   ' + file+ '   ________')
        lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sep=";")
        df_nocbc = main(file,lecture)
        azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Historicos

# COMMAND ----------

# MAGIC %md
# MAGIC ### Corripio

# COMMAND ----------

lista = azureConnection.blobs_from(dias=0,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.corripio,extension='xlsx',historical=True)
for file in lista:
    print('________   ' + file+ '   ________')
    #lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    #df_nocbc = main(file,lecture)
    #azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Impadoel

# COMMAND ----------

lista = azureConnection.blobs_from(dias=0,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.impadoel,extension='csv',historical=True)
for file in lista:
    if "vtaclientevendedorubicacion" in file:
        print('________   ' + file+ '   ________')
        #lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,encoding="latin1")
        #df_nocbc = main(file,lecture)
        #azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transmundi

# COMMAND ----------

lista = azureConnection.blobs_from(dias=0,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.transmundi,extension='xlsx',historical=True)
for file in lista:
    if 'historico' in str(lista).lower():
        print('________   ' + file+ '   ________')
        #lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
        #df_nocbc = main(file,lecture)
        #azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Feduro

# COMMAND ----------

lista = azureConnection.blobs_from(dias=0,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.feduro,extension='xlsx',historical=True)
for file in lista:
    print('________   ' + file+ '   ________')
    #lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    #lecture["company"]=lecture["distribuidor"]
    #df_nocbc = main(file,lecture)
    #azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Iberia

# COMMAND ----------

lista = azureConnection.blobs_from(dias=0,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.iberia,extension='xlsx',historical=True)
for file in lista:
    print('________   ' + file+ '   ________')
    #lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
    #lecture["company"]=lecture["distribuidor"]
    #df_nocbc = main(file,lecture)
    #azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Grupo Merica

# COMMAND ----------

## Historico Grupo Merica
# lista = azureConnection.blobs_from(dias=0,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.merica,extension='csv',historical=True)
# for file in lista:
#     print('________   ' + file+ '   ________')
#     lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sep=";")
#     df_nocbc = main(file,lecture)
#     print(df_nocbc)
#     azureConnection.upload_dataframe(df_nocbc,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Diccionarios

# COMMAND ----------

# MAGIC %md
# MAGIC ### Diccionario Sku's

# COMMAND ----------

lista = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.diccionario,extension='xlsx')
file = [x for x in lista if 'diccionario_ventas' in x][0]
print('________   ' + file+ '   ________')
lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
diccionario = main(file,lecture)
diccionario = diccionario.rename(columns={'external_sku':'sku','external_sku_description':'sku_description'})
diccionario['sku'] = diccionario['sku'].str.upper()
diccionario['sku_description'] = diccionario['sku_description'].str.upper()
diccionario['external_distributor'] = diccionario['external_distributor'].str.upper()
for col in diccionario.columns:
    if diccionario[col].dtype == 'object':
        diccionario[col] = diccionario[col].str.strip()
azureConnection.upload_dataframe(diccionario,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Diccionario Clientes

# COMMAND ----------

lista = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.diccionario,extension='xlsx')
file = [x for x in lista if 'diccionario_clientes' in x][0]
print('________   ' + file+ '   ________')
diccionarioCode = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
diccionarioCode = diccionarioCode.rename(columns={'Distributor':'distributor_dict','Company':'company_dict','client_code':'client_code_company'})

diccionarioCode = diccionarioCode.dropna(subset=['client_code_company'])
diccionarioCode['distributor_dict'] = diccionarioCode['distributor_dict'].str.upper()
diccionarioCode['company_dict'] = diccionarioCode['company_dict'].str.upper()
diccionarioCode['client_code_company'] = diccionarioCode['client_code_company'].astype(int)
for col in diccionarioCode.columns:
    if diccionarioCode[col].dtype == 'object':
        diccionarioCode[col] = diccionarioCode[col].str.strip()
print('salida shape : '+ str(diccionarioCode.shape))
print('outputPath: '+'zona-procesados/'+ str(file))
azureConnection.upload_dataframe(diccionarioCode,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Diccionario Canales

# COMMAND ----------

lista = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.diccionario,extension='xlsx')
file = [x for x in lista if 'diccionario_canales' in x][0]
print('________   ' + file+ '   ________')
diccionarioCode = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
diccionarioCode['external_client_code']=diccionarioCode['external_client_code'].astype(str)
diccionarioCode['distributor'] = diccionarioCode['distributor'].str.upper()
diccionarioCode = diccionarioCode.rename(columns={'distributor':'distributor_channel','external_client_code':'external_client_code_channel'})
for col in diccionarioCode.columns:
    if diccionarioCode[col].dtype == 'object':
        diccionarioCode[col] = diccionarioCode[col].str.strip()
diccionarioCode = diccionarioCode.drop_duplicates(subset=['distributor_channel','external_client_code_channel'], keep='first')
print('salida shape : '+ str(diccionarioCode.shape))
print('outputPath: '+'zona-procesados/'+ str(file))
azureConnection.upload_dataframe(diccionarioCode,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Diccionario Regiones

# COMMAND ----------

lista = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.diccionario,extension='xlsx')
file = [x for x in lista if 'diccionario_regiones' in x][0]
print('________   ' + file+ '   ________')
diccionarioCode = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
diccionarioCode['distributor'] = diccionarioCode['distributor'].str.upper()
diccionarioCode = diccionarioCode.rename(columns={'distributor':'distributor_region','area':'area_region','region':'address_client'})
for col in diccionarioCode.columns:
    if diccionarioCode[col].dtype == 'object':
        diccionarioCode[col] = diccionarioCode[col].str.strip()
print('salida shape : '+ str(diccionarioCode.shape))
print('outputPath: '+'zona-procesados/'+ str(file))
azureConnection.upload_dataframe(diccionarioCode,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Diccionario Divisas

# COMMAND ----------

lista = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.diccionario,extension='xlsx')
file = [x for x in lista if 'diccionario_divisas' in x][0]
print('________   ' + file+ '   ________')
diccionarioCode = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
diccionarioCode['distributor'] = diccionarioCode['distributor'].str.upper()
diccionarioCode = diccionarioCode.rename(columns={'distributor':'distributor_currency','moneda':'currency'})
for col in diccionarioCode.columns:
    if diccionarioCode[col].dtype == 'object':
        diccionarioCode[col] = diccionarioCode[col].str.strip()
print('salida shape : '+ str(diccionarioCode.shape))
print('outputPath: '+'zona-procesados/'+ str(file))
azureConnection.upload_dataframe(diccionarioCode,str(file.split('.')[0]).replace(' ',''),settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info(msg='Fin de procesamiento No CBC',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')
