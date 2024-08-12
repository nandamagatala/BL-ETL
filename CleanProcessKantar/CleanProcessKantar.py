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
import time
import io
import os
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
    # CONTENEDORES
    CRUDOS_CONTAINER_NAME     =os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME =os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER=  os.environ.get('LOG_CONTAINER')
    LOG_FILE     =  os.environ.get('LOG_FILE')
    # RUTA CRUDOS
    kantar='kantar/'
    kantar_lista='kantar/lista_eliminar/'

settings = Settings()

GLOBALLOG = GlobalLog(filename="Kantar",
                      fuente='Kantar',
                      dl_connection=settings.DLBELIVDATA_CONNECTION,
                      log_container=settings.LOG_CONTAINER,
                      log_file=settings.LOG_FILE,
                      zona='zona-procesados',
                      origen='zona-crudos')

GLOBALLOG.info('Inicio de procesamiento Kantar', ignore=False)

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
    GLOBALLOG.error(msg=f'Error trying to connect to azure:  ' + str(e),optExcInfo=True)

# COMMAND ----------

# MAGIC %md
# MAGIC # Funciones

# COMMAND ----------

def convertirATabla(df,encabezados,dfTabla):
    dfTerminado = pd.DataFrame()
    for i in range(len(encabezados)):
        dfA = pd.DataFrame([])
        for k in range(dfTabla.shape[1]):
            dfA['C'+str(k)]=dfTabla[k]
        dfA['nombre']=encabezados[i]
        dfA['valor']=df[encabezados[i]]
        dfTerminado = pd.concat([dfTerminado,dfA])
    dfTerminado.reset_index(drop=True,inplace=True)
    return dfTerminado

def resetNameIndex(df):
    dfc=df.copy(deep=True)
    dfc.columns = range(dfc.columns.size)
    dfc.reset_index(drop=True,inplace=True)
    dfc.fillna(pd.NaT,inplace=True)
    return dfc

def nombresDeHojas(path_file):
    tabs = pd.ExcelFile(path_file).sheet_names
    if 'diccionario' in str(tabs[0]).lower():
        indice_diccionario = tabs[0]
        if 'base' in str(tabs[1]).lower():
            indice_base = tabs[1]
            indice_definition=tabs[2]
        else:
            indice_definition=tabs[1]
            indice_base = tabs[2]
    elif ('base' in str(tabs[0]).lower()) or ('nabs' in str(tabs[0]).lower()):
        indice_base = tabs[0]
        if 'diccionario' in str(tabs[1]).lower():
            indice_diccionario = tabs[1]
            indice_definition=tabs[2]
        else:
            indice_diccionario = tabs[2]
            indice_definition=tabs[1]
    elif 'variable' in str(tabs[0]).lower():
        indice_definition=tabs[0]
        if 'diccionario' in str(tabs[1]).lower():
            indice_diccionario = tabs[1]
            indice_base=tabs[2]
        else:
            indice_diccionario = tabs[2]
            indice_base=tabs[1]
    return indice_definition,indice_diccionario,indice_base

def cambiar_nombres_columnas(diccionario_columnas,base):
    flag=True
    if diccionario_columnas.shape[0] != base.shape[1]:
        flag=False
    else:
        arreglo_diccionario_preguntas=diccionario_columnas['question'].to_list()

    if not flag:
        flag2=True
        arreglo_diccionario_preguntas_amplias=diccionario_columnas['broad_question'].to_list()
        arreglo_diccionario_preguntas=diccionario_columnas['question'].to_list()
        columnas=base.columns.to_list()
        columnas=pd.DataFrame(columnas)[0].replace('\.[0-9]+$','',regex=True).to_list()

        for i in range(abs(diccionario_columnas.shape[0] - base.shape[1])):
            for i in range(len(arreglo_diccionario_preguntas)):
                if 'unnamed' in columnas[i]:
                    pass
                elif arreglo_diccionario_preguntas[i]!=columnas[i]:
                    if len(arreglo_diccionario_preguntas) > len(columnas):
                        print('     quitando de diccionario',i)
                        del arreglo_diccionario_preguntas[i]
                        del arreglo_diccionario_preguntas_amplias[i]
                        break
                    else:
                        print('     quitando de columnas')
                        del columnas[i]
                        break
        for i in range(len(arreglo_diccionario_preguntas)):
            if arreglo_diccionario_preguntas[i]!=columnas[i]:
                #print('        ',i,arreglo_diccionario_preguntas_amplias[i],columnas[i])
                flag2=False
        print('   ahora si',flag2)
    return arreglo_diccionario_preguntas

def limpieza_hoja_dictionary(sheet_dictionary):
    sheet_dictionary.columns=sheet_dictionary.columns.str.lower().str.strip()
    if ('variable values' in sheet_dictionary.columns) or ('valores de las variables' in sheet_dictionary.columns):
        sheet_dictionary.rename(columns={'variable values':'tablaInicial','valores de las variables':'tablaInicial'},inplace=True)
    else:
        print('......................................')
        print(sheet_dictionary.columns)
        print('......................................')
    #identificar la columna de la tabla inicial
    nIndex=sheet_dictionary.columns.get_loc("tablaInicial")

    df_dictionary=sheet_dictionary.iloc[1:,nIndex:]
    df_dictionary.columns=['question','answer','broad_answer']
    df_dictionary.dropna(inplace=True)
    df_dictionary['answer'].replace('a','',regex=True,inplace=True)
    df_dictionary['answer'].replace('nn','nan',inplace=True)
    # limpieza de dictionary
    canal='Sin Valor'
    for i in range(0,df_dictionary.shape[0]):
        if df_dictionary.iloc[i,0]=='nan':
            df_dictionary.iloc[i,0] = canal
        else:
            canal=df_dictionary.iloc[i,0]
    df_dictionary['answer']=df_dictionary['answer'].str.lower().str.strip()
    return df_dictionary

def limpiezaNaN(dataFrameC,df_diccionario):
    dataFrameC.loc[(dataFrameC['answer']!='nan')&(dataFrameC['broad_answer']=='nan'),'broad_answer']=dataFrameC.loc[(dataFrameC['answer']!='nan')&(dataFrameC['broad_answer']=='nan'),'answer']
    respuestas_ordenadas=pd.merge(dataFrameC,df_diccionario,on=['question','broad_answer'],how='left')
    # eliminar columna answer_x
    respuestas_ordenadas.drop(columns=['answer_x'],inplace=True)
    # renombrar answer_y a answer
    respuestas_ordenadas.rename(columns={'answer_y':'answer'},inplace=True)
    respuestas_ordenadas.loc[(respuestas_ordenadas['answer'].isna())&(respuestas_ordenadas['question']!='nan')&(respuestas_ordenadas['question'].notna()),'answer']=-2
    respuestas_ordenadas.loc[(respuestas_ordenadas['answer'].isna())&(respuestas_ordenadas['broad_answer']=='sin respuesta'),'answer']=-1
    respuestas_ordenadas.loc[(respuestas_ordenadas['broad_question']=='nan')&(respuestas_ordenadas['question']!='nan'),'broad_question']='broad question not found'
    return respuestas_ordenadas

def testValoresNa(respuestas_ordenadas):
    print('..............................................................')
    df_conNa=respuestas_ordenadas.loc[ (respuestas_ordenadas['question'].isna()) | (respuestas_ordenadas['question']=='nan')|
                                       (respuestas_ordenadas['broad_question'].isna()) | (respuestas_ordenadas['broad_question']=='nan')|
                                       (respuestas_ordenadas['answer'].isna()) | (respuestas_ordenadas['answer']=='nan')|
                                       (respuestas_ordenadas['broad_answer'].isna()) | (respuestas_ordenadas['broad_answer']=='nan'),:]
    df_conNa=df_conNa.loc[df_conNa['question']!='edad',:]
    print('shape de NA', df_conNa.shape)
    salidas_con_errores=respuestas_ordenadas.loc[(respuestas_ordenadas['answer']==-2)&(respuestas_ordenadas['broad_answer']!='sin respuesta'),:]
    print('shape de preguntas que no vienen en el diccionario',salidas_con_errores.shape)
    # revisar si el dataframe de preguntas tiene todos los valores de question son iguales

    # contar files de la columna question
    preguntas=respuestas_ordenadas['question'].value_counts().to_frame().reset_index()
    # ordenar por question
    preguntas=preguntas.sort_values(by=['question'],ascending=False)
    # comparar el primer y el ultimo elemento de la columna question
    if preguntas.iloc[0]['question']==preguntas.iloc[-1]['question']:
        print('todos las preguntas tienen la misma cantidad de respuestas')

def estructurar_dataframes(sheet_base_o,sheet_dictionary,sheet_definition):
    columnas_original=sheet_base_o.columns.to_list()
    columnas_string=[]
    for i in columnas_original:
        if isinstance(i, dtime):
            columnas_string.append(i.strftime('%H:%M:%S'))
        else:
            columnas_string.append(i)
    sheet_base_o.columns=columnas_string

    if 'respondent_serial' in sheet_definition.columns.str.lower():
        sheet_definition=pd.DataFrame(np.vstack([sheet_definition.columns, sheet_definition]))

    sheet_definition.rename(columns={
        0:'question',
        'Name ':'question',
        'Name':'question',
        '}':'question',
        1:'broad_question',
        'Número de serie':'broad_question',
        'Label':'broad_question'},inplace=True)

    sheet_definition['question']=sheet_definition['question'].str.lower().str.strip()
    sheet_definition['broad_question']=sheet_definition['broad_question'].str.lower().str.strip()

    sheet_base_o.columns=sheet_base_o.columns.str.lower()


    arreglo_diccionario_preguntas=cambiar_nombres_columnas(sheet_definition,sheet_base_o)
    sheet_base_o.columns=arreglo_diccionario_preguntas

    sheet_base_o.fillna('sin respuesta',inplace=True)
    sheet_base_o=sheet_base_o.astype(str)
    #sheet_base_o.replace('\.0','',regex=True,inplace=True)

    df_dictionary=limpieza_hoja_dictionary(sheet_dictionary)
    df_dictionary['question']=df_dictionary['question'].str.lower().str.strip()
    df_dictionary['answer']=df_dictionary['answer'].astype(float)
    df_dictionary['answer']=df_dictionary['answer'].astype('Int64')
    df_dictionary['answer']=df_dictionary['answer'].astype(str)
    # remplazar espacios en blanco
    sheet_definition['broad_question'].replace('   :',':',regex=True,inplace=True)
    sheet_definition['broad_question'].replace('  :',':',regex=True,inplace=True)
    sheet_definition['broad_question'].replace(' :',':',regex=True,inplace=True)
    sheet_definition['broad_question'].replace('::',':',regex=True,inplace=True)
    sheet_definition['broad_question'].replace(":  ",": ",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("<b>","",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("</b>","",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("'b","b",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("-p","_p",regex=True,inplace=True)
    sheet_definition['broad_question'].replace('ù','ú',regex=True,inplace=True)
    sheet_definition['broad_question'].replace('±','ñ',regex=True,inplace=True)
    sheet_definition['broad_question'].replace('r\?s',"r’s",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("ß","á",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("¿es usted\?\?","¿es usted?",regex=True,inplace=True)
    sheet_definition['broad_question'].replace(" \?","?",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("gasconoce","gas conoce",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("bebidas energizantesconoce","energizantes conoce",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("y familia","y a mi familia",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("familia:","familia",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("4\(","4 (",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("11\(","11 (",regex=True,inplace=True)
    sheet_definition['broad_question'].replace(":e",": e",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("seleccione 1 respuesta","",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("puede mencionar solo una opción","",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("puede mencionar más de una opción","",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("puede seleccionar más de una opción","",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("p uede seleccionar más de una opción","",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("puede marcar todas las que apliquen","",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("[s,S]hangri[\s-]?[l,L]a","Shangri-La",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("guitig","güitig",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("nature¦sáheart","nature´s heart",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("grapete","grapette",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("7up","7 up",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("belight","be light",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("canadá dry","canada dry",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("caprisun","capri-sun",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("dr pepper","dr. pepper",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("h20","h2o",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("h2oh","h2o",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("libbys","libby's",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("jugos ya","jugo yá",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("Member’s Selection","member's selection",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("members selection", "member's selection",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("nestle","nestlé",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("salva vidas","salvavidas",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("welch´s","welch's",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("quintuples","quintuple",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("quintuple","quintuples",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("familia c3. ¿en qué","familia: c3. ¿en qué",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("para sustento cuando","ara sustento cuando",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("ara sustento cuando","para sustento cuando",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("física / deporte: codes","física / deporte:",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("física / deportes:","física / deporte:",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("sentir orgulloso de","sentir orgullo de",regex=True,inplace=True)
    # remplazar los valores que tengan un "? ." por "?"
    sheet_definition['broad_question']=sheet_definition['broad_question'].str.strip()
    sheet_definition['broad_question'].replace("\?\.","?",regex=True,inplace=True)
    sheet_definition['broad_question'].replace("\? \.","?",regex=True,inplace=True)
    sheet_definition['broad_question']=sheet_definition['broad_question'].str.strip()
    return sheet_base_o,df_dictionary,sheet_definition

# COMMAND ----------

# MAGIC %md
# MAGIC # Función de Limpieza

# COMMAND ----------

def limpieza_olas(sheet_base_o,sheet_dictionary,sheet_definition,path,lista_eliminar):
    sheet_base_o,df_dictionary,sheet_definition=estructurar_dataframes(sheet_base_o,sheet_dictionary,sheet_definition)

    if 'respondent_id' in sheet_base_o.columns:
        weight_column = sheet_base_o.pop('respondent_id')
        sheet_base_o.insert(1, 'respondent_id', weight_column)
    else:
        sheet_base_o.insert(1, 'respondent_id', 'sin respuesta')

    if 'weight' in sheet_base_o.columns:
        weight_column = sheet_base_o.pop('weight')
        sheet_base_o.insert(1, 'weight', weight_column)
    preguntas=list(sheet_base_o.columns)
    sheet_base=resetNameIndex(sheet_base_o)
    sheet_base=convertirATabla(sheet_base.iloc[:,3:],list(sheet_base.iloc[:,3:]),sheet_base.iloc[:,:3])
    # si las filas son diferentes a "sin respuesta" convertir a float
    ###########################################################################################################################################
    sheet_base['nombre']=sheet_base['nombre'].apply(lambda t: preguntas[t])
    sheet_base.rename(columns={'C0':'respondentId','C1':'weight','C2':'respondentCode','nombre':'question','valor':'answer'},inplace=True)

    # remplazar con expresiones regulares cualquier numero con decimal a numero entero
    sheet_base['answer'].replace('\.0','',regex=True,inplace=True)

    base_and_definition=sheet_base.merge(sheet_definition, left_on='question', right_on='question',how='left')
    base_dictionary= pd.merge(base_and_definition,df_dictionary,on=['question','answer'],how='left')
    base_dictionary=base_dictionary.astype(str)
    # Limpieza de valores NaN
    respuestas_ordenadas=limpiezaNaN(base_dictionary,df_dictionary)
    # comprobar de valores NaN
    #testValoresNa(respuestas_ordenadas)
    ###########################################################################################################################################
    # extract country name and ola number
    filename=path.split('/')[-1].replace('_',' ').replace(' ','').lower().replace('nabs','  ')[2:]
    ola='ola'+filename.replace('.xlsx','').split('ola')[-1] #[-4:]
    pais=filename.replace('base','').replace(ola,'').replace('.xlsx','')
    if pais in paises:
        respuestas_ordenadas['country']=pais
        respuestas_ordenadas['ola_name']=ola
    respuestas_ordenadas['respondentId']=respuestas_ordenadas['respondentId'].astype(int)
    respuestas_ordenadas['weight']=respuestas_ordenadas['weight'].astype(float)
    respuestas_ordenadas['answer']=respuestas_ordenadas['answer'].astype(float)
    respuestas_ordenadas['answer']=respuestas_ordenadas['answer'].astype(int)
    respuestas_ordenadas['broad_answer']=respuestas_ordenadas['broad_answer'].str.strip()

    for i in df_lista["lista_eliminar"]:
        print("|"+i+"|")
        respuestas_ordenadas=respuestas_ordenadas.loc[respuestas_ordenadas['broad_answer']!=i,:]
    print(respuestas_ordenadas.loc[(respuestas_ordenadas['question']=='p6_brand13_slice'),:].head(60))
    return respuestas_ordenadas

# COMMAND ----------

paises=['argentina','ecuador','elsalvador','guatemala','repúblicadominicana','usa','eua']

# COMMAND ----------

def metadata_path(str_path):
	splitInput=str_path.split('/')
	file_name=splitInput[-1]
	inputPath=str_path.replace(file_name,'')
	outputPath=inputPath.replace('zona-crudos','')
	sourceOrigin=splitInput[-2]
	ftype=str(file_name.split('.')[-1]).lower()
	if 'historico' not in str_path:
		fecha=inputPath.replace('kantar/','').replace(sourceOrigin+'/','')[:-1]
	else:
		fecha='2022/01/01'
	return inputPath,outputPath,sourceOrigin,file_name,ftype,fecha

# COMMAND ----------

# MAGIC %md
# MAGIC # Lectura

# COMMAND ----------

# MAGIC %md
# MAGIC ### Lectura de lista de elementos que se van a eliminar

# COMMAND ----------

lista = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.kantar_lista,extension='xlsx')
file = [x for x in lista if 'lista_eliminar.xlsx' in x][0]
print('________   ' + file+ '   ________')
df_lista = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file,sheet_name="Base_Diccionario_Significado")
df_lista = df_lista.rename(columns={"Texto a eliminar":"lista_eliminar"})

# COMMAND ----------

# MAGIC %md
# MAGIC ### Función de limpieza

# COMMAND ----------

Dias = 8
lista= azureConnection.blobs_from(dias=Dias,container=settings.CRUDOS_CONTAINER_NAME,basePath=settings.kantar,extension='xlsx',historical=False)

# COMMAND ----------

for file in lista:
    print('___________   ' + file+'    ___________')
    inputPath,outputPath,sourceOrigin,file_name,ftype,fecha=metadata_path(file)
    sheet_definition,sheet_dictionary,sheet_base_o=azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)

    df_ola=limpieza_olas(sheet_base_o,sheet_dictionary,sheet_definition,file,df_lista)
    # Si la columna Pais es EUA o USA, cambiar a Estados Unidos
    df_ola['country']=df_ola['country'].apply(lambda t: 'Argentina' if t in ['argentina'] else t)
    df_ola['country']=df_ola['country'].apply(lambda t: 'Estados Unidos' if t in ['eua','usa'] else t)
    df_ola['country']=df_ola['country'].apply(lambda t: 'Ecuador' if t in ['ecuador'] else t)
    df_ola['country']=df_ola['country'].apply(lambda t: 'El Salvador' if t in ['elsalvador'] else t)
    df_ola['country']=df_ola['country'].apply(lambda t: 'Guatemala' if t in ['guatemala'] else t)
    df_ola['country']=df_ola['country'].apply(lambda t: 'República Dominicana' if t in ['repúblicadominicana'] else t)
    # Crear columna base basada en el case:
    df_ola['base']=df_ola['country'].apply(lambda t: '1. Base Ecuador' if t in ['Ecuador'] else t)
    df_ola['base']=df_ola['base'].apply(lambda t: '2. Base Guatemala' if t in ['Guatemala'] else t)
    df_ola['base']=df_ola['base'].apply(lambda t: '3. Base El Salvador' if t in ['El Salvador'] else t)
    df_ola['base']=df_ola['base'].apply(lambda t: '4. Base EUA' if t in ['Estados Unidos'] else t)
    df_ola['base']=df_ola['base'].apply(lambda t: '5. Base Argentina' if t in ['Argentina'] else t)
    df_ola['base']=df_ola['base'].apply(lambda t: '6. Base RD' if t in ['República Dominicana'] else t)
    # Crear columna ID_Respuesta como en Kpi Tracker
    df_ola['id_answer']=df_ola['respondentId'].astype(str)+'_'+df_ola['ola_name'].str.title().str.strip()+'_'+df_ola['base'].str.strip()
    # Crear columna report_date
    df_ola['report_date']=np.nan
    df_ola.loc[df_ola['ola_name']=='ola1','report_date']='2021/03/01'
    df_ola.loc[df_ola['ola_name']=='ola2','report_date']='2021/05/01'
    df_ola.loc[df_ola['ola_name']=='ola3','report_date']='2021/06/01'
    df_ola.loc[df_ola['ola_name']=='ola4','report_date']='2021/07/01'
    df_ola.loc[df_ola['ola_name']=='ola5','report_date']='2021/08/01'
    df_ola.loc[df_ola['ola_name']=='ola6','report_date']='2021/09/01'
    df_ola.loc[df_ola['ola_name']=='ola7','report_date']='2021/10/01'
    df_ola.loc[df_ola['ola_name']=='ola8','report_date']='2021/11/01'
    df_ola.loc[df_ola['ola_name']=='ola9','report_date']='2021/12/01'
    df_ola.loc[df_ola['ola_name']=='ola10','report_date']='2022/06/01'
    df_ola.loc[df_ola['ola_name']=='ola11','report_date']='2022/07/01'
    df_ola.loc[df_ola['ola_name']=='ola12','report_date']='2022/10/01'
    df_ola.loc[df_ola['ola_name']=='ola13','report_date']='2023/05/05'
    df_ola.loc[df_ola['ola_name']=='ola14','report_date']='2023/09/01'
    # NaN values assign Fecha
    df_ola['report_date']=df_ola['report_date'].fillna(fecha)
    df_ola['report_date']=pd.to_datetime(df_ola['report_date'], format='%Y/%m/%d')
    df_ola['year']=df_ola['report_date'].dt.year
    df_ola['month']=df_ola['report_date'].dt.month
    azureConnection.upload_dataframe(file_name.replace('.'+ftype,''),df_ola,outputPath,settings.PROCESADOS_CONTAINER_NAME)

# COMMAND ----------

GLOBALLOG.info('Fin de procesamiento Kantar', ignore=False)
