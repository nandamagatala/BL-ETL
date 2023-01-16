# Databricks notebook source
from azure.storage.filedatalake import DataLakeServiceClient
from azure.storage.blob import BlobServiceClient
from datetime import datetime
import pandas as pd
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
pd.set_option("display.max_columns", None)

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

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='R&D')

GLOBALLOG.info(msg='Inicio de procesamiento para R&D',ignore=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_NAME,settings.DLBELIVDATA_KEY_CONNECTION,settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

try:
    print(settings.DLBELIVDATA_CONNECTION)
    blob_service_client=BlobServiceClient.from_connection_string(settings.DLBELIVDATA_CONNECTION)
    container_client = blob_service_client.get_container_client(settings.STORAGE_CRUDOS_CONTAINER_NAME)
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

def asignacion(n,df_t,esquema):
	if esquema == 'bpm':
		if n==1:
			global field
			field =df_t.copy(deep=False)
		elif n==2:
			global file_type
			file_type=df_t.copy(deep=False)
		elif n==3:
			global process
			process=df_t.copy(deep=False)
		elif n==4:
			global section
			section=df_t.copy(deep=False)
	if esquema == 'common':
		if n==1:
			global business
			business=df_t.copy(deep=False)
		elif n==2:
			global company
			company=df_t.copy(deep=False)
		elif n==3:
			global country
			country=df_t.copy(deep=False)
		elif n==4:
			global functionality
			functionality=df_t.copy(deep=False)
		elif n==5:
			global language
			language=df_t.copy(deep=False)
		elif n==6:
			global measure
			measure=df_t.copy(deep=False)
		elif n==7:
			global status
			status=df_t.copy(deep=False)
		elif n==8:
			global supplier
			supplier=df_t.copy(deep=False)
		elif n==9:
			global supplier_country
			supplier_country=df_t.copy(deep=False)
		elif n==10:
			global user
			user=df_t.copy(deep=False)
	if esquema == 'market':
		if n==1:
			global brand
			brand=df_t.copy(deep=False)
		elif n==2:
			global cap
			cap=df_t.copy(deep=False)
		elif n==3:
			global health
			health=df_t.copy(deep=False)
		elif n==4:
			global presentation
			presentation=df_t.copy(deep=False)
		elif n==5:
			global presentation_spec
			presentation_spec=df_t.copy(deep=False)
		elif n==6:
			global prod_market
			prod_market=df_t.copy(deep=False)
		elif n==7:
			global prod_market_file
			prod_market_file=df_t.copy(deep=False)
		elif n==8:
			global prod_production
			prod_production=df_t.copy(deep=False)
		elif n==9:
			global product
			product=df_t.copy(deep=False)
	if esquema == 'ryd':
		if n == 1:
			global composition
			composition=df_t.copy(deep=False)
		elif n == 2:
			global formula
			formula=df_t.copy(deep=False)
		elif n == 3:
			global formula_control
			formula_control=df_t.copy(deep=False)
		elif n == 4:
			global formula_detail
			formula_detail=df_t.copy(deep=False)
		elif n == 5:
			global formula_section
			formula_section=df_t.copy(deep=False)
		elif n == 6:
			global ingredient
			ingredient=df_t.copy(deep=False)
		elif n == 7:
			global ingredient_document
			ingredient_document=df_t.copy(deep=False)
		elif n == 8:
			global prod_cert
			prod_cert=df_t.copy(deep=False)
		elif n == 9:
			global regulation
			regulation=df_t.copy(deep=False)
		elif n == 10:
			global regulation_detail
			regulation_detail=df_t.copy(deep=False)
		elif n == 11:
			global strategy
			strategy=df_t.copy(deep=False)

# COMMAND ----------

def lectura_archivos(tipo,zona_exploracion,path_exploracion,asignacion_esquema):
    source_blob_list = container_client.list_blobs(name_starts_with=path_exploracion)
    cont=0
    for blob in source_blob_list:
        if str(tipo) in str(blob.name):
            path=zona_exploracion+'/'+blob.name
            filename=blob.name.split("/")[-1]
            path=path.replace(filename,"")
            df_s=azureConnection.download_file_to_dataframe(path,filename,tipo='parquet')
            cont=cont+1
            asignacion(cont,df_s,asignacion_esquema)
            GLOBALLOG.info(msg=f"-> archivo leído: {path+str(filename)}",
                           ignore=True,
                           zonaDestino=settings.STORAGE_PROCESADOS_CONTAINER_NAME,
                           origen=settings.STORAGE_CRUDOS_CONTAINER_NAME)


# COMMAND ----------


###########################################################################
############				FASE DE LECTURA						###########
##########################################################################

#------------------------------------------------------------
#					|	ESQUEMA BPM	|						#
#------------------------------------------------------------
tipo='parquet'
zona_exploracion=settings.STORAGE_CRUDOS_CONTAINER_NAME
path_exploracion='ryd/tech/bpm/'
asignacion_esquema='bpm'
lectura_archivos(tipo,zona_exploracion,path_exploracion,asignacion_esquema)


#------------------------------------------------------------
#					|	ESQUEMA COMMON	|					#
#------------------------------------------------------------

tipo='parquet'
zona_exploracion=settings.STORAGE_CRUDOS_CONTAINER_NAME
path_exploracion='ryd/tech/common/'
asignacion_esquema='common'
lectura_archivos(tipo,zona_exploracion,path_exploracion,asignacion_esquema)

#------------------------------------------------------------
#					|	ESQUEMA MARKET	|					#
#------------------------------------------------------------

tipo='parquet'
zona_exploracion=settings.STORAGE_CRUDOS_CONTAINER_NAME
path_exploracion='ryd/tech/market/'
asignacion_esquema='market'
lectura_archivos(tipo,zona_exploracion,path_exploracion,asignacion_esquema)

#------------------------------------------------------------
#					|	ESQUEMA RYD	|						#
#------------------------------------------------------------

tipo='parquet'
zona_exploracion=settings.STORAGE_CRUDOS_CONTAINER_NAME
path_exploracion='ryd/tech/ryd/'
asignacion_esquema='ryd'
lectura_archivos(tipo,zona_exploracion,path_exploracion,asignacion_esquema)


###########################################################################
############				FASE DE PROCESAMIENTO				###########
###########################################################################

GLOBALLOG.info(msg=f"Procesamiento de archivos:",ignore=True,zonaDestino=settings.STORAGE_PROCESADOS_CONTAINER_NAME,origen=settings.STORAGE_CRUDOS_CONTAINER_NAME)
zona_procesados=settings.STORAGE_PROCESADOS_CONTAINER_NAME

#------------------------------------------------------------
#					|	ESQUEMA BPM	|						#
#------------------------------------------------------------
#					---------------------
#					|	TABLAS ÚTILES	|
#					---------------------
#	-> TABLA:	section
tabla='section'
#		-> FASE:	procesamiento
try:
    section.rename(columns={'name':'section_name','status_id':'section_status_id','status_name':'section_status_name'},inplace=True)
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/bpm/section/'
        azureConnection.upload_dataframe(tabla+'.parquet',section,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        print("error",e)
        #GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    print("error",e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)

#					-------------------------
#					|	TABLAS NO ÚTILES	|
#					-------------------------
#	-> TABLA:	field
#	-> TABLA:	file_type
#	-> TABLA:	process

#------------------------------------------------------------
#					|	ESQUEMA COMMON	|					#
#------------------------------------------------------------
#					---------------------
#					|	TABLAS ÚTILES	|
#					---------------------
#	-> TABLA:	business
tabla='business'
#		-> FASE:	procesamiento
try:
    business.rename(columns={'code':'bussines_code','name':'bussines_name','status_id':'bussines_status_id','status_name':'bussines_status_name'},inplace=True)
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/common/business/'
        print('|'*50)
        print(tabla)
        print(output_path)
        print('|'*50)
        azureConnection.upload_dataframe(tabla+'.parquet',business,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        print("error",e)
        #GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    print("error",e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)

#	-> TABLA:	supplier
tabla='supplier'
#		-> FASE:	procesamiento
try:
    supplier_p=supplier[['supplier_id','code','name','supplier_classification_id','supplier_classification_name','url','status_id','status_name']]
    supplier_p.rename(columns={'code':'supplier_code','name':'supplier_name','url':'supplier_url','status_id':'supplier_status_id','status_name':'supplier_status_name'},inplace=True)
    supplier_country=supplier_country[['supplier_id','country_id','country_name']]
    supplier_country_p=pd.merge(supplier_country,supplier_p,how='left',left_on='supplier_id',right_on='supplier_id')
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/common/supplier/'
        azureConnection.upload_dataframe(tabla+'.parquet',supplier_country_p,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        print("error",e)
        #GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    print("error",e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)

#	-> TABLA:	measure
tabla='measure'
#		-> FASE:	procesamiento
try:
    measure.rename(columns={'code':'measure_code','name':'measure_name'},inplace=True)
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/common/measure/'
        azureConnection.upload_dataframe(tabla+'.parquet',measure,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        print("error",e)
        #GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    print("error",e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)

#					-------------------------
#					|	TABLAS NO ÚTILES	|
#					-------------------------
#	-> TABLA:	country
#	-> TABLA:	company
#	-> TABLA:	functionality
#	-> TABLA:	language
#	-> TABLA:	status
#	-> TABLA:	supplier
#	-> TABLA:	user


#------------------------------------------------------------
#					|	ESQUEMA MARKET	|					#
#------------------------------------------------------------
#					---------------------
#					|	TABLAS ÚTILES	|
#					---------------------
#	-> TABLA:	brand
#		-> FASE:	procesamiento
tabla='brand'
try:
    brand.rename(columns={'code':'brand_code','name':'brand_name','status_id':'brand_status_id','status_name':'brand_status_name'},inplace=True)
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/market/brand/'
        azureConnection.upload_dataframe(tabla+'.parquet',brand,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)

#	-> TABLA:	health
tabla='health'
#		-> FASE:	procesamiento
try:
    formula_health=formula[['prod_formula_id','code','prod_formula_model_id','prod_formula_model_name','product_id','status_id','status_name']]
    formula_health.rename(columns={'prod_formula_id':'formula_id','code':'formula_code','prod_formula_model_id':'formula_model_id','prod_formula_model_name':'formula_model_name','status_id':'formula_status_id','status_name':'formula_status_name'},inplace=True)
    health.rename(columns={'prod_health_register_id':'health_register_id','code':'health_code','date_start':'health_date_start','date_end':'health_date_end','status_id':'health_status_id','status_name':'health_status_name','country_id':'health_country_id','country_name':'health_country_name'},inplace=True)
    health_formula=pd.merge(health,formula_health,how='left',left_on='product_id',right_on='product_id')
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/market/health/'
        azureConnection.upload_dataframe(tabla+'.parquet',health_formula,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)
#	-> TABLA:	presentation
tabla='presentation'
#		-> FASE:	procesamiento
try:
    presentation.rename(columns={	'prod_presentation_id':'presentation_id',
                                    'sku':'presentation_sku',
                                    'bar_code':'presentation_bar_code',
                                    'name':'presentation_name',
                                    'comment':'presentation_comment',
                                    'status_id':'presentation_status_id',
                                    'status_name':'presentation_status_name'
                                },inplace=True)
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/market/presentation/'
        azureConnection.upload_dataframe(tabla+'.parquet',presentation,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)
#	-> TABLA:	presentation_spec
tabla='presentation_spec'
#		-> FASE:	procesamiento
try:
    presentation_spec.rename(columns={	'prod_presentation_id':'presentation_id',
                                        'prod_presentation_name':'presentation_name',
                                        'description':'spec_description',
                                        'value':'spec_value',
                                        'value':'spec_value',
                                        'status_id':'spec_status_id',
                                        'status_name':'spec_status_name',
                                    },inplace=True)
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/market/presentation_spec/'
        azureConnection.upload_dataframe(tabla+'.parquet',presentation_spec,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)
#	-> TABLA:	production
tabla='production'
#		-> FASE:	procesamiento
try:
    prod_production.rename(columns={'country_id':'country_production_id','country_name':'country_production_name','supplier_id':'production_plant_id','supplier_name':'production_plant_name','prod_presentation_id':'presentation_id','prod_presentation_name':'presentation_name','status_id':'production_status_id','status_name':'production_status_name'},inplace=True)
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/market/production/'
        azureConnection.upload_dataframe(tabla+'.parquet',prod_production,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)
#	-> TABLA:	product
tabla='product'
#		-> FASE:	procesamiento
try:
    product.rename(columns={'name':'product_name','status_id':'product_status_id','status_name':'product_status_name'},inplace=True)
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/market/product/'
        azureConnection.upload_dataframe(tabla+'.parquet',product,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)
#					-------------------------
#					|	TABLAS NO ÚTILES	|
#					-------------------------
#	-> TABLA:	cap
#	-> TABLA:	prod_market -> se movió a consolidada de distribución
#	-> TABLA:	prod_market_file

#------------------------------------------------------------
#					|	ESQUEMA RYD	|						#
#------------------------------------------------------------
#					---------------------
#					|	TABLAS ÚTILES	|
#					---------------------
#	-> TABLA:	composition_detail -> basada en composition and regulation
tabla='composition_detail'
#		-> FASE:	procesamiento
try:
    composition.rename(columns={'prod_composition_detail_id': 'composition_detail_id',
                                    'prod_composition_id': 'composition_id',
                                    'prod_composition_name': 'composition_name',
                                    'prod_composition_density': 'composition_density',
                                    'prod_formula_id': 'formula_id',
                                    'prod_formula_code': 'formula_code',
                                    'aggregation_order': 'composition_aggregation_order',
                                    'weight_measure_id':'composition_weight_measure_id',
                                    'weight_measure_name':'composition_weight_measure_name',
                                    'weight_measure_type':'composition_weight_measure_type',
                                    'weight_measure_value':'composition_weight_measure_value',
                                    'volume_measure_id':'composition_volume_measure_id',
                                    'volume_measure_name':'composition_volume_measure_name',
                                    'volume_measure_type':'composition_volume_measure_type',
                                    'volume_measure_value':'composition_volume_measure_value',
                                    'volume_measure_value':'composition_volume_measure_value',
                                    'percentage_in_formula':'composition_percentage_in_formula',
                                    'use_in_100_ml':'composition_use_in_100_ml',
                                    'ppm':'composition_ppm',
                                    'acidity':'composition_acidity',
                                    'sugar_solids_content':'composition_sugar_solids_content',
                                    'cost':'composition_cost',
                                    'cost_per_liter':'composition_cost_per_liter',
                                    'ins':'composition_ins',
                                    'line_input':'composition_line_input',
                                    'status_id':'composition_status_id',
                                    'status_name':'composition_status_name'
                                },inplace=True)
    regulation_detail.rename(columns={'country_id':'regulation_country_id',
                                        'country_name':'regulation_country_name',
                                        'min':'regulation_min',
                                        'max':'regulation_max',
                                        'measure_id':'regulation_measure_id',
                                        'measure_name':'regulation_measure_name',
                                        'measure_type_id':'regulation_measure_type_id',
                                        'measure_type_name':'regulation_measure_type_name',
                                        'type_regulation_id':'regulation_type_id',
                                        'type_regulation_name':'regulation_type_name',
                                        'status_id':'regulation_status_id',
                                        'status_name':'regulation_status_name'
                                    },inplace=True)
    regulation_composition=regulation_detail[['regulation_detail_id','regulation_id','regulation_name','regulation_type_id','regulation_type_name',
                                                'regulation_country_id',
                                                'regulation_country_name',
                                                'regulation_measure_id',
                                                'regulation_measure_name',
                                                'regulation_measure_type_id',
                                                'regulation_measure_type_name',
                                                'regulation_min','regulation_max','product_category_id','product_category_name']]
    composition_detail=pd.merge(composition,regulation_composition,how='left',left_on='regulation_detail_id',right_on='regulation_detail_id')
    composition_detail=composition_detail[['composition_detail_id',
                                            'composition_id',
                                            'composition_name',
                                            'composition_density',
                                            'ingredient_id',
                                            'ingredient_code',
                                            'ingredient_name',
                                            'composition_aggregation_order',
                                            'composition_ppm',
                                            'composition_percentage_in_formula',
                                            'composition_use_in_100_ml',
                                            'composition_acidity',
                                            'composition_sugar_solids_content',
                                            'composition_cost',
                                            'composition_ins',
                                            'composition_cost_per_liter',
                                            'composition_line_input',
                                            'composition_weight_measure_id',
                                            'composition_weight_measure_name',
                                            'composition_weight_measure_type',
                                            'composition_weight_measure_value',
                                            'composition_volume_measure_id',
                                            'composition_volume_measure_name',
                                            'composition_volume_measure_type',
                                            'composition_volume_measure_value',
                                            'composition_status_id',
                                            'composition_status_name',
                                            'regulation_detail_id',
                                            'regulation_id',
                                            'regulation_name',
                                            'regulation_type_id',
                                            'regulation_type_name',
                                            'regulation_country_id',
                                            'regulation_country_name',
                                            'regulation_min',
                                            'regulation_max',
                                            'regulation_measure_id',
                                            'regulation_measure_name',
                                            'regulation_measure_type_id',
                                            'regulation_measure_type_name',
                                            'technological_function_id',
                                            'technological_function_name',
                                            'formula_id',
                                            'formula_code',
                                            'product_category_id',
                                            'product_category_name',
                                        ]]
    #		-> FASE:	carga
    try:
        output_path='/ryd/tech/ryd/composition_detail/'
        azureConnection.upload_dataframe(tabla+'.parquet',composition_detail,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        print("error",tabla,e)
        #GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)
#	-> TABLA:	formula
tabla='formula'
#		-> FASE:	procesamiento
try:
    formula.rename(columns={'prod_formula_id':				'formula_id',
                            'code':							'formula_code',
                            'prod_formula_model_id':		'formula_model_id',
                            'prod_formula_model_name':		'formula_model_name',
                            'prod_process_type_id':			'formula_process_type_id',
                            'prod_process_type_name':		'formula_process_type_name',
                            'prod_formula_previous_id':		'formula_previous_id',
                            'prod_formula_previous_code':	'formula_previous_code',
                            'version':						'formula_version',
                            'dilution':						'formula_dilution',
                            'category':						'formula_category',
                            'spicy':						'formula_spicy',
                            'water_treatment':				'formula_water_treatment',
                            'sanitizing_category':			'formula_sanitizing_category',
                            'max_sanitation_frenquency':	'formula_max_sanitation_frenquency',
                            'inactivity_time':				'formula_inactivity_time',
                            'agitation':					'formula_agitation',
                            'instructions':					'formula_instructions',
                            'due_date':						'formula_due_date',
                            'status_id':					'formula_status_id',
                            'status_name':					'formula_status_name'
                        },inplace=True)
    product_formula=product[['product_id','brand_id','brand_name','flavor_id','flavor_name','product_category_id','product_category_code','product_category_name']]
    formula_product=pd.merge(formula,product_formula,how='left',left_on='product_id',right_on='product_id')
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/ryd/formula/'
        azureConnection.upload_dataframe(tabla+'.parquet',formula_product,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        print("error",tabla,e)
        #GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)
#	-> TABLA:	formula_control
tabla='formula_control'
#		-> FASE:	procesamiento
try:
    formula_control.rename(columns={'prod_formula_control_id':'formula_control_id','prod_formula_id':'formula_id','prod_formula_code':'formula_code'},inplace=True)
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/ryd/formula_control/'
        azureConnection.upload_dataframe(tabla+'.parquet',formula_control,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        print("error",tabla,e)
        #GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)
#	-> TABLA:	formula_process
tabla='formula_process'
#		-> FASE:	procesamiento
try:
    section_parent=section[['section_id','process_id','process_name','parent_process_id','parent_process_name']]
    section_parent.rename(columns={'process_id':'section_process_id','process_name':'section_process_name','parent_id':'section_parent_id','parent_process_id':'section_parent_process_id','parent_process_name':'section_parent_process_name'},inplace=True)
    formula_detail_section=pd.merge(formula_detail,section_parent,how='left',left_on='section_id',right_on='section_id')
    formula_detail_section.rename(columns={'prod_formula_detail_id':'formula_detail_id',
                                            'prod_formula_id':'formula_id',
                                            'prod_formula_code':'formula_code',
                                            'min_value':'formula_detail_min_value',
                                            'target_value':'formula_detail_target_value',
                                            'max_value':'formula_detail_max_value',
                                            'status_id':'formula_detail_status_id',
                                            'status_name':'formula_detail_status_name',
                                            },inplace=True)
    formula_detail_section=formula_detail_section[['formula_detail_id',
                                                    'formula_id',
                                                    'formula_code',
                                                    'field_id',
                                                    'field_name',
                                                    'section_id',
                                                    'section_name',
                                                    'section_process_id',
                                                    'section_process_name',
                                                    'section_parent_process_id',
                                                    'section_parent_process_name',
                                                    'formula_detail_min_value',
                                                    'formula_detail_target_value',
                                                    'formula_detail_max_value',
                                                    'formula_detail_status_id',
                                                    'formula_detail_status_name'
                                                ]]
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/ryd/formula_process/'
        azureConnection.upload_dataframe(tabla+'.parquet',formula_detail_section,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        print("error",tabla,e)
        #GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)
#	-> TABLA:	ingredient
tabla='ingredient'
#		-> FASE:	procesamiento
try:
    ingredient.rename(columns={'code':'ingredient_code','name':'ingredient_name','description':'ingredient_description','status_id':'ingredient_status_id','status_name':'ingredient_status_name'},inplace=True)
    sup=supplier[['supplier_id','country_id','country_name']]
    sup.rename(columns={'country_id':'supplier_country_id','country_name':'supplier_country_name'},inplace=True)
    ingredient_supplier=pd.merge(ingredient,sup,how='left',left_on='supplier_id',right_on='supplier_id')
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/ryd/ingredient/'
        azureConnection.upload_dataframe(tabla+'.parquet',ingredient_supplier,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        print("error",tabla,e)
        #GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)
#	-> TABLA:	regulation_detail
tabla='regulation_detail'
try:
#		-> FASE:	carga
    output_path='/ryd/tech/ryd/regulation_detail/'
    azureConnection.upload_dataframe(tabla+'.parquet',regulation_detail,output_path,zona_procesados)
    GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)
#	-> TABLA:	prod_distribution
tabla='prod_distribution'
#		-> FASE:	procesamiento
try:
    prod_production_m=prod_production[['prod_production_id','country_production_id','country_production_name','production_plant_id','production_plant_name']]
    prod_production_m.rename(columns={'country_production_id':'production_country_id','country_production_name':'production_country_name'},inplace=True)
    prod_market.rename(columns={	'country_id':'distribution_country_id',
                                    'country_name':'distribution_country_name',
                                    'country_distribution_id':'prod_distribution_id',
                                    'import_code':'distribution_import_code',
                                    'regulatory_requirement':'distribution_regulatory_requirement',
                                    'prod_presentation_id':'presentation_id',
                                    'prod_presentation_name':'presentation_name',
                                    'status_id':'distribution_status_id',
                                    'status_name':'distribution_status_name'
                                },inplace=True)
    prod_distribution=prod_market.merge(prod_production_m,how='left',left_on='prod_production_id',right_on='prod_production_id')
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/ryd/prod_distribution/'
        azureConnection.upload_dataframe(tabla+'.parquet',prod_distribution,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        print("error",tabla,e)
        #GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)
#					-------------------------
#					|	TABLAS NO ÚTILES	|
#					-------------------------
#	-> TABLA:	composition -> composition_detail unida con regulation_detail
#	-> TABLA:	formula_detail  & formula section -> Se unieron para formula_process
#	-> TABLA:	ingredient_document
#	-> TABLA:	regulation
#	-> TABLA:	strategy

#------------------------------------------------------------
#				|	TABLAS CONSOLIDADAS	|					#
#------------------------------------------------------------
#	-> TABLA:	presentation_distribution (presentation and distribution)
tabla='presentation_distribution'
#		-> FASE:	procesamiento
try:
    prod_distribution_p=prod_distribution[[ 'presentation_id',
                                            'distribution_country_id',
                                            'distribution_country_name',
                                            'distribution_import_code',
                                            'distribution_regulatory_requirement',
                                            'distributors_data',
                                            'production_country_id',
                                            'production_country_name',
                                            'production_plant_id',
                                            'production_plant_name']]
    presentation_distribution=pd.merge(prod_distribution_p,presentation,how='left',left_on='presentation_id',right_on='presentation_id')
    presentation_distribution=presentation_distribution[['presentation_id',
                                                            'distribution_country_id',
                                                            'distribution_country_name',
                                                            'distribution_import_code',
                                                            'distribution_regulatory_requirement',
                                                            'distributors_data',
                                                            'production_country_id',
                                                            'production_country_name',
                                                            'production_plant_id',
                                                            'production_plant_name',
                                                            'presentation_sku',
                                                            'presentation_bar_code',
                                                            'presentation_name',
                                                            'presentation_type_id',
                                                            'presentation_type_name',
                                                            'presentation_comment',
                                                            'package_id',
                                                            'package_name',
                                                            'package_type_id',
                                                            'package_type_name',
                                                            'package_supplier_id',
                                                            'package_supplier_name',
                                                            'formula_id',
                                                            'formula_code',
                                                            'product_id',
                                                            'product_name',
                                                            'presentation_status_id',
                                                            'presentation_status_name'
                                                        ]]
#		-> FASE:	carga
    try:
        output_path='/ryd/tech/ryd/presentation_distribution/'
        azureConnection.upload_dataframe(tabla+'.parquet',presentation_distribution,output_path,zona_procesados)
        GLOBALLOG.info(msg='-> carga de archivo procesado a:  ' + zona_procesados+ str(output_path)+str(tabla)+'.parquet',ignore=True,zonaDestino=settings.STORAGE_CRUDOS_CONTAINER_NAME,origen='MySQL')
    except Exception as e:
        print("error",tabla,e)
        #GLOBALLOG.error(msg=f'Error trying upload: ' + str(tabla),optExcInfo=True)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)

# COMMAND ----------

#connection_process_url = f"abfss://{settings.STORAGE_PROCESADOS_CONTAINER_NAME}@{settings.STORAGE_DLBELIVDATA_NAME}.dfs.core.windows.net/ryd/tech/"
#connection_results_url = f"abfss://{settings.STORAGE_RESULTADOS_CONTAINER_NAME}@{settings.STORAGE_DLBELIVDATA_NAME}.dfs.core.windows.net/ryd/tech/"
#for i in MAPEO_LECTURA:
#    file_location=connection_process_url + i[0]
#    print(file_location)
#    df = spark.read.format('parquet').option("inferSchema","false").load(file_location)
    #df.show()
    #.option("replaceWhere", "start_date >= '2017-01-01' AND end_date <= '2017-01-31'") \
#    df.write.format("delta").mode("append").save(connection_results_url+i[1]+'/')
