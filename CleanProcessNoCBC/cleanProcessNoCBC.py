# Databricks notebook source
from azure.storage.filedatalake import DataLakeServiceClient
from azure.storage.blob import BlobServiceClient
from datetime import datetime,timedelta
from datetime import time as dtime
import pandas as pd
import numpy as np
import warnings
import logging
import time
import io
import os
# Variables
from generales import AzureConnection
from generales import GlobalLog
import configparser

warnings.simplefilter("ignore")

# COMMAND ----------

# MAGIC %md #Configuraciones

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_NAME            =os.environ.get('DLBELIVDATA_NAME')
    DLBELIVDATA_KEY_CONNECTION  =os.environ.get('DLBELIVDATA_KEY_CONNECTION')
    DLBELIVDATA_CONNECTION      =os.environ.get('DLBELIVDATA_CONNECTION')
    # CONTENEDORES
    STORAGE_CRUDOS_CONTAINER_NAME     =os.environ.get('STORAGE_CRUDOS_CONTAINER_NAME')
    STORAGE_PROCESADOS_CONTAINER_NAME =os.environ.get('STORAGE_PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    # RUTAS DISTRIBUIDORES
    DIRECCION_ALMACENAMIENTO= os.environ.get('DIRECCION_ALMACENAMIENTO')
    diccionario =f"{DIRECCION_ALMACENAMIENTO}/diccionario/"
    transmundi  =f"{DIRECCION_ALMACENAMIENTO}/transmundi/"
    refresco    =f"{DIRECCION_ALMACENAMIENTO}/refresco/"
    impadoel    =f"{DIRECCION_ALMACENAMIENTO}/impadoel/"
    corripio    =f"{DIRECCION_ALMACENAMIENTO}/corripio/"
    volio       =f"{DIRECCION_ALMACENAMIENTO}/volio/"

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='Ventas No CBC')

GLOBALLOG.info(msg='Inicio de procesamiento No CBC',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

# MAGIC %md ## Conexiones

# COMMAND ----------

# MAGIC %md #### Conexión para carga

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_NAME,settings.DLBELIVDATA_KEY_CONNECTION,settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

# MAGIC %md #### Conexión para descarga

# COMMAND ----------

try:
	blob_service_client=BlobServiceClient.from_connection_string(settings.DLBELIVDATA_CONNECTION)
	container_client = blob_service_client.get_container_client(settings.STORAGE_CRUDOS_CONTAINER_NAME)
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

# MAGIC %md # Definiciones de nombres y tipos

# COMMAND ----------

diccionario_refresco={
	'Report Date':['report_date','date'],						# report_date			# Exist
	'Distributor':['distributor',str],							# distributor			# Exist
	# Código cliente											# client_code			# NotExist
	'Customer number':['client_name',str],						# client_name			# Exist
	'Customer number - Location (Key)':['location',str],		# location				# Exist
	'Tier 2':['channel',str],									# channel				# Exist
	'Material - Key':['external_sku',str],						# sku					# Exist
	'Material - Text':['external_sku_description',str],			# sku_description		# Exist
	'PH2 - Category':['category',str],							# category				# Exist
	'PH9 - Brand':['brand',str],								# brand					# Exist
	# Extension de marca										# brand_extension		# NotExist
 	'Material - Unit Volume in ML (Key)':['ml_per_unit',float],	# ml_per_unit			# Exist
	'PH5 - Package Cont.':['package',str],						# package				# Exist
	# Sabor														# flavor				# NotExist
 	'Sales in Units':['sales_units',float],						# sales_units			# Exist
	'Units per case':['units_per_box',float],						# units_per_box			# Exist
	'Sales in Cases':['sales_cases',float],						# sales_cases			# Exist
	'Sales Local Currency':['currency',str],						# sales					# Exist
	'Billing doc. date':['sales_date','date'],					# sales_date			# Exist
	# Dias hábiles												# days_available		# NotExist
	# Dias transcurridos										# days_passed			# NotExist
}

diccionario_transmundi={
	'report_date':['report_date','date'],				# report_date			# New
	'distributor':['distributor',str],					# distributor			# New
	'CODCLIENTE':['client_code',float],					# client_code			# Exist
	'CLIENTE':['client_name',str],						# client_name			# Exist
	'ORIGEN':['location',str],							# location				# Exist
	'TARIFA':['channel',str],							# channel				# Exist
	'REFERENCIA':['external_sku',str],					# sku					# Exist
	'DESCRIPCION':['external_sku_description',str],		# sku_description		# Exist
	'categoria':['category',str],						# category				# New
	'LINEA':['brand',str],								# brand					# Exist
	# Extensión de marca								# brand_extension		# NotExist
	'FAMILIA':['ml_per_unit',str],						# ml_per_unit			# Exist
	# Empaque											# package				# NotExist
	# Sabor												# flavor				# NotExist
	'Sum of UNIDADESTOTAL':['sales_units',float],		# sales_units			# Exist
	# Unidades por caja									# units_per_box			# NotExist
	'Sum of CAJA':['sales_cases',float],				# sales_cases			# Exist
	# Venta en moneda local								# sales					# NotExist
	'FECHAFACTURA':['sales_date','date'],				# sales_date			# Exist
	# dias_habiles										# days_available		# NotExist
	# dias_transcurridos								# days_passed			# NotExist
	'CODVENDEDOR':['vendor_code',float],				# Extra					# Exist
	'VENDEDOR':['vendor_name',str],						# Extra					# Exist
}

diccionario_volio={
	'Fecha_reporte':['report_date','date'],				# report_date		# Exist
	'distributor':['distributor',str],					# distributor		# New
	# Código de cliente									# client_code		# NotExist
	# Nombre de cliente									# client_name		# NotExist
	# Ubicación											# location			# NotExist
	# Canal												# channel			# NotExist
	'codigo_sku':['external_sku',str],					# sku				# Exist
	'Descripción':['external_sku_description',str],		# sku_description	# Exist
	# Categoria											# category			# NotExist
	# Marca 											# brand				# NotExist
	'extensión_de_marca':['extension_marca',str],		# brand_extension	# Exist
	'tamaño (ml)':['ml_per_unit',float],				# ml_per_unit		# Exist
	# Empaque											# package			# NotExist
	# Sabor												# flavor			# NotExist
	'venta (unidades)':['sales_units',int],				# sales_units		# Exist
	# Unidades por caja									# units_per_box		# NotExist
	# Ventas en cajas									# sales_cases		# NotExist
	# Venta en moneda local								# sales				# NotExist
	'fecha_venta':['sales_date','date'],				# sales_date		# Exist
	'Días hábiles':['days_available',int],				# days_available	# Exist
	'Días transcurridos':['days_passed',int],			# days_passed		# Exist
}

diccionario_corripio={
	'report_date':['report_date','date'],				# report_date		# New
	'distributor':['distributor',str],					# distributor		# New
	# Código de cliente									# client_code		# NotExist
	'cliente':['client_name',str],						# client_name		# Exist
	# Ubicación											# location			# NotExist
	'canal':['channel',str],							# channel			# Exist
	# codigo_sku										# sku				# NotExist
	'sku':['external_sku_description',str],				# sku_description	# Exist
	# Categoria											# category			# NotExist
	# Marca 											# brand				# NotExist
	# Extensión de marca								# brand_extension	# NotExist
	# Tamaño (ml)										# ml_per_unit		# NotExist
	# Empaque											# package			# NotExist
	# Sabor												# flavor			# NotExist
	# Venta (unidades)									# sales_units		# NotExist
	# Unidades por caja									# units_per_box		# NotExist
	'valor':['sales_cases',float],						# sales_cases		# Exist
	# Venta en moneda local								# sales				# NotExist
	'fecha':['sales_date','date'],						# sales_date		# Exist
	# Dias hábiles										# days_available	# NotExist
	# Dias transcurridos								# days_passed		# NotExist
}

diccionario_impadoel_historico={
	'fecha_reporte':['report_date','date'],				# report_date		# Exist
	'distribuidor':['distributor',str],					# distributor		# Exist
	'codigo_cliente':['client_code',str],				# client_code		# Exist
	'nombre_cliente':['client_name',str],				# client_name		# Exist
	# Ubicación											# location			# NotExist
	# Canal												# channel			# NotExist
	'codigo_sku':['external_sku',str],					# sku				# Exist
	'descripcion':['external_sku_description',str],		# sku_description	# Exist
	# Categoría											# category			# NotExist
	# Marca 											# brand				# NotExist
	# Extensión de marca								# brand_extension	# NotExist
	# Tamaño (ml)										# ml_per_unit		# NotExist
	# Empaque											# package			# NotExist
	# Sabor												# flavor			# NotExist
	# Venta (unidades)									# sales_units		# NotExist
	# Unidades por caja									# units_per_box		# NotExist
	'venta_cajas':['sales_cases',float],				# sales_cases		# Exist
	'venta_moneda_local':['sales',float],				# sales				# Exist
	'fecha_venta':['sales_date','date'],				# sales_date		# Exist
	# Dias hábiles										# days_available	# NotExist
	# Dias transcurridos								# days_passed		# NotExist
}

diccionario_impadoel={
	'report_date':['report_date','date'],				# report_date		# New
	'distributor':['distributor',str],					# distributor		# New
	'NO. CLIENTE':['client_code',str],					# client_code		# Exist
	'NBR. CLIENTE':['client_name',str],					# client_name		# Exist
	# Ubicación											# location			# NotExist
	# Canal												# channel			# NotExist
	"ARTICULO"	:['external_sku',str],					# sku				# Exist
	'DESCRIPCION':['external_sku_description',str],		# sku_description	# Exist
	# Extensión de marca								# category			# NotExist
	'NBR MARCA':['brand',str],							# brand				# Exist
	# Tamaño (ml)										# brand_extension	# NotExist
	# Empaque											# ml_per_unit		# NotExist
	# Sabor												# package			# NotExist
	# Flavor											# flavor			# NotExist
	'VENTA BRUTA(U)':['sales_units',float],				# sales_units		# Exist
	# Unidades por caja									# units_per_box		# NotExist
	# Sales Cases										# sales_cases		# NotExist
	'VENTA BRUTA($)':['sales',float],					# sales				# Exist
	'sales_date':['sales_date','date'],					# sales_date		# Exist
	# Dias hábiles										# days_available	# NotExist
	# Dias transcurridos								# days_passed		# NotExist
	# Nuevos
	"CIA"				:['cia',str],					# New
	"MARCA"				:['marca',str],					# New
	"VENDEDOR"			:['vendedor',str],				# New
	"NBR. VENDEDOR"		:['nbr_vendedor',str],			# New
	"VENTA NETA(U)"		:['venta_neta_u',str],			# New
	"VENTA NETA($)"		:['venta_neta_d',str],			# New
	"VENTA REAL(U)"		:['venta_real_u',str],			# New
	"VENTA REAL($)"		:['venta_real_d',str],			# New
	"IMPA OFERTA(U)"	:['impa_oferta_u',str],			# New
	"PROVE OFERTA(U)"	:['prove_oferta_u',str],		# New
	"DESCTO PROVE(U)"	:['descto_prove_u',str],		# New
	"DESCTO PROVE(%)"	:['descto_prove_p',str],		# New
    "NOMBRE_CIA"        :["cia_name",str]		        # New
}

diccionario_diccionario={
	"sku"						:["internal_sku",str],
	"codigo_sku_externo"		:["external_sku",str], 
	"distribuidor"				:["external_distributor",str],
	"descripcion_sku_externo"	:["external_sku_description",str],
	"descripcion_sku"			:["internal_sku_description",str],
	"categoria"					:["internal_category",str],
	"marca"						:["internal_brand",str],
	"tamano_ml"					:["internal_ml_per_unit",str],
	"empaque"					:["internal_package",str],
	"sabor"						:["internal_flavor",str],
	"unidades_caja"				:["internal_units_per_box",float],
	"relacion"					:["relation",float]
}

# COMMAND ----------

# MAGIC %md #Funciones

# COMMAND ----------

# MAGIC %md ### Funciones para limpieza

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

# MAGIC %md ### Clase de Limpieza

# COMMAND ----------

class No_CBC:
    def __init__(self):
        print('inicio de Clase No CBC')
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

    def limpieza_corripio(self,df_general):
        column_names=df_general.columns.tolist()
        column_names=[x.lower() for x in column_names]
        if ('facturado día físico' in column_names) or ('facturado físico' in column_names):
            df_general = pd.concat([df_general.columns.to_frame().T, df_general], ignore_index=True)
            df_general.columns = range(len(df_general.columns))

        df_general=resetNameIndex(df_general)
        IY=buscarFila('Facturado Día Físico',df_general,0)
        if IY==-1:
            IY=buscarFila('Facturado Físico',df_general,0)
        if IY==-1:
            IY=buscarFila('Facturado Día Físico',df_general,1)
        if IY==-1:
            IY=buscarFila('Facturado Físico',df_general,1)

        df_general.iloc[IY,0]='canal'
        df_general.iloc[IY,1]='sku'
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
        df_general.rename(columns={'C0':'canal','C1':'sku','nombre':'fecha'},inplace=True)
        return df_general

    def funcion_limpieza(self,dataframeO,diccionario_columnas,nombre_fuente,filename):
        df_general = pd.DataFrame([])
        try:
            try:
                file=dataframeO
                if nombre_fuente=='corripio':
                    file=self.limpieza_corripio(file)
                file.columns = file.columns.str.strip()
                if nombre_fuente=='transmundi' and 'historico' not in filename:
                    file.iloc[:,0]=file.iloc[:,0].astype(str)
                    if 'total' in file.iloc[-1,0].strip().lower():
                        file.drop(file.tail(1).index,inplace=True)
                    fecha=filename[29:-5]
                    len_fecha=len(fecha)
                    if len_fecha<9:
                        fecha="31-12-2021"
                    file=self.agregar_columnas_especifico(file,'report_date',fecha)
                    file=self.agregar_columnas_especifico(file,'categoria','NÉCTARES')
                    file=self.agregar_columnas_especifico(file,'distributor','TRANSMUNDI')
                if nombre_fuente=='corripio':
                    current_date = datetime.now().strftime('%Y%m%d')
                    file=self.agregar_columnas_especifico(file,'report_date',current_date)
                    file=self.agregar_columnas_especifico(file,'distributor','CORRIPIO')
                if nombre_fuente=='volio':
                    file=self.agregar_columnas_especifico(file,'distributor','VOLIO')
                if nombre_fuente=='impadoel' and 'historico' not in filename:
                    fecha=filename.split('_')[-1].split('.')[0].replace('-','/')
                    fecha=fecha.replace('impadoel','')
                    file=self.agregar_columnas_especifico(file,'report_date',fecha)
                    file=self.agregar_columnas_especifico(file,'sales_date',fecha)
                    file=self.agregar_columnas_especifico(file,'distributor','IMPA DOEL')
                if nombre_fuente =='refresco':
                    file=file.dropna(subset=['Billing doc. date'])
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
                            if nombre_fuente=='impadoel' and 'historico' not in filename:
                                file[new_name]=pd.to_datetime(file[new_name], format='%d/%m/%Y')
                            if nombre_fuente=='transmundi' and new_name=='report_date' and 'historico' not in filename:
                                file[new_name]=pd.to_datetime(file[new_name], format='%d-%m-%Y')
                            file[new_name]=pd.to_datetime(file[new_name].astype(str).str[:10], format='%Y-%m-%d', errors='coerce')
                        else:
                            file[new_name]=file[new_name].astype(diccionario_columnas[j][1])
                    except Exception as e:
                        print(file)
                        print(f"Error en limpieza de columna {j}")
                        print(f"Error {e}")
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

# MAGIC %md ### Funciones para automatización

# COMMAND ----------

def metadata_path(str_path):
	splitInput=str_path.split('/')
	file_name=splitInput[-1]
	inputPath=str_path.replace(file_name,'')
	outputPath=inputPath.replace('zona-crudos','')
	sourceOrigin=splitInput[3]
	ftype=str(file_name.split('.')[-1]).lower()
	return inputPath,outputPath,sourceOrigin,file_name,ftype

def fecha_loader(dias):
	days_before = datetime.today() - timedelta(days=dias)
	date_list = [days_before + timedelta(days=x+1) for x in range(0, (datetime.today() - days_before).days)]
	date_str = [x.strftime("%Y/%m/%d/") for x in date_list]
	#date_str.append('historico/')
	return date_str

def main(myblobName):
    inputPath,outputPath,sourceOrigin,file_name,ftype=metadata_path(myblobName)
    print('inputPath:  '+str(inputPath)+str(file_name))
    df_entrada=azureConnection.download_file_to_dataframe(inputPath,file_name,ftype)
    try:
        print('Entrada shape: '+ str(df_entrada.shape))
    except:
        return None,pd.DataFrame([]),None

    flagDiccionary=True
    if sourceOrigin == 'corripio':
        diccionario=diccionario_corripio
    elif sourceOrigin == 'refresco':
        diccionario=diccionario_refresco
    elif sourceOrigin == 'volio':
        diccionario=diccionario_volio
    elif sourceOrigin == 'impadoel':
        if 'historico' in file_name:
            diccionario=diccionario_impadoel_historico
        elif 'historico' not in file_name:
            diccionario=diccionario_impadoel
    elif sourceOrigin == 'transmundi':
        if ('historico' in file_name):
            diccionario=diccionario_impadoel_historico
        elif ('historico' not in file_name):
            diccionario=diccionario_transmundi
    elif sourceOrigin == 'diccionario':
        diccionario=diccionario_diccionario

    if flagDiccionary:
        limpieza=No_CBC()
        df_nocbc= limpieza.funcion_limpieza(df_entrada,diccionario,sourceOrigin,file_name)
        file_name_output=file_name.split('.')[0].replace(' ','_')
        print('salida shape : '+ str(df_nocbc.shape))
        print('outputPath: '+'zona-procesados'+ str(outputPath)+str(file_name_output))
        return file_name_output,df_nocbc,outputPath
    else:
        print("Posiblemente la inserción de una carpeta")

# COMMAND ----------

# MAGIC %md # Lecturas

# COMMAND ----------

# MAGIC %md ## Automatizados

# COMMAND ----------

# Definicion de cuantos dias de lectura se procesaran
Dias=30

# COMMAND ----------

# MAGIC %md ### Corripio

# COMMAND ----------

for i in fecha_loader(Dias):
    url=settings.corripio+str(i)
    source_blob_list = container_client.list_blobs(name_starts_with=url)
    for blob in source_blob_list:
        if "xlsx" in blob.name:
            print('_'*100)
            file_name_output,df_nocbc,outputPath= main(settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name)
            if 'sales_date' in df_nocbc.columns:
                df_nocbc['year']=df_nocbc['sales_date'].dt.year
                df_nocbc = df_nocbc.applymap(lambda x: x.upper() if type(x) is str else x)
                azureConnection.upload_dataframe(file_name_output,df_nocbc,outputPath,settings.STORAGE_PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md ### Refresco

# COMMAND ----------

for i in fecha_loader(Dias):
    url=settings.refresco+str(i)
    source_blob_list = container_client.list_blobs(name_starts_with=url)
    for blob in source_blob_list:
        if "xlsx" in blob.name:
            print('.'*100)
            file_name_output,df_nocbc,outputPath= main(settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name)
            df_nocbc['year']=df_nocbc['sales_date'].dt.year
            df_nocbc = df_nocbc.applymap(lambda x: x.upper() if type(x) is str else x)
            azureConnection.upload_dataframe(file_name_output,df_nocbc,outputPath,settings.STORAGE_PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md ### Impadoel

# COMMAND ----------

for i in fecha_loader(Dias):
    url=settings.impadoel+str(i)
    source_blob_list = container_client.list_blobs(name_starts_with=url)
    for blob in source_blob_list:
        if ('csv' in str(blob.name).lower()):
            if ('VTACLIENTE' in blob.name): #or ('reporte_de_ventas_impadoel' in blob.name):
                file_name_output,df_nocbc,outputPath= main(settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name)
                df_nocbc['year']=df_nocbc['sales_date'].dt.year
                df_nocbc = df_nocbc.applymap(lambda x: x.upper() if type(x) is str else x)
                azureConnection.upload_dataframe(file_name_output,df_nocbc,outputPath,settings.STORAGE_PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md ### Transmundi

# COMMAND ----------

Dias=250
for i in fecha_loader(Dias):
    url=settings.transmundi+str(i)
    source_blob_list = container_client.list_blobs(name_starts_with=url)
    for blob in source_blob_list:
        if "xlsx" in blob.name:
            print('_'*100)
            file_name_output,df_nocbc,outputPath= main(settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name)
            df_nocbc['year']=df_nocbc['sales_date'].dt.year
            df_nocbc = df_nocbc.applymap(lambda x: x.upper() if type(x) is str else x)
            azureConnection.upload_dataframe(file_name_output,df_nocbc,outputPath,settings.STORAGE_PROCESADOS_CONTAINER_NAME)
Dias=30

# COMMAND ----------

# MAGIC %md ### Volio

# COMMAND ----------

for i in fecha_loader(Dias):
    url=settings.volio+str(i)
    source_blob_list = container_client.list_blobs(name_starts_with=url)
    for blob in source_blob_list:
        if "xlsx" in blob.name:
            print('_'*100)
            file_name_output,df_nocbc,outputPath= main(settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name)
            df_nocbc['year']=df_nocbc['sales_date'].dt.year
            df_nocbc = df_nocbc.applymap(lambda x: x.upper() if type(x) is str else x)
            azureConnection.upload_dataframe(file_name_output,df_nocbc,outputPath,settings.STORAGE_PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md ## Historicos

# COMMAND ----------

# MAGIC %md ### Corripio

# COMMAND ----------

source_blob_list = container_client.list_blobs(name_starts_with=settings.corripio+'historico/')
for blob in source_blob_list:
    if "xlsx" in str(blob.name).lower() and 'historico' in str(blob.name).lower():
        blob_name= settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name
        #print('_'*100)
        #file_name_output,df_nocbc,outputPath= main(settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name)
        #df_nocbc['year']=df_nocbc['sales_date'].dt.year
        #df_nocbc = df_nocbc.applymap(lambda x: x.upper() if type(x) is str else x)
        #azureConnection.upload_dataframe(file_name_output,df_nocbc,outputPath,settings.STORAGE_PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md ### Impadoel

# COMMAND ----------

source_blob_list = container_client.list_blobs(name_starts_with=settings.impadoel+'historico/')
for blob in source_blob_list:
    if "xlsx" in str(blob.name).lower() and 'historico' in str(blob.name).lower():
        blob_name= settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name
        #print('_'*100)
        #file_name_output,df_nocbc,outputPath= main(settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name)
        #df_nocbc['year']=df_nocbc['sales_date'].dt.year
        #df_nocbc = df_nocbc.applymap(lambda x: x.upper() if type(x) is str else x)
        #azureConnection.upload_dataframe(file_name_output,df_nocbc,outputPath,settings.STORAGE_PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md ### Transmundi

# COMMAND ----------

source_blob_list = container_client.list_blobs(name_starts_with=settings.transmundi+'historico/')
for blob in source_blob_list:
    if "xlsx" in str(blob.name).lower() and 'historico' in str(blob.name).lower():
        blob_name= settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name
        #print('_'*100)
        #file_name_output,df_nocbc,outputPath= main(settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name)
        #df_nocbc['year']=df_nocbc['sales_date'].dt.year
        #df_nocbc = df_nocbc.applymap(lambda x: x.upper() if type(x) is str else x)
        #azureConnection.upload_dataframe(file_name_output,df_nocbc,outputPath,settings.STORAGE_PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

# MAGIC %md ## Diccionario

# COMMAND ----------

source_blob_list = container_client.list_blobs(name_starts_with=settings.diccionario)
for blob in source_blob_list:
    if "xlsx" in blob.name:
        print('_'*100)
        blob_name= settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name
        file_name_output,df_diccionario,outputPath= main(settings.STORAGE_CRUDOS_CONTAINER_NAME+'/'+blob.name)
        azureConnection.upload_dataframe(file_name_output,df_diccionario,outputPath,settings.STORAGE_PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info(msg='Fin de procesamiento No CBC',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')
