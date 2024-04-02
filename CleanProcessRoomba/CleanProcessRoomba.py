# Databricks notebook source
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pandas
# MAGIC %pip install xlrd

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuraciones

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
# Variables
from generales import AzureConnection
from generales import GlobalLog
warnings.simplefilter("ignore")

# COMMAND ----------

class Settings():
    # STORAGE CLOUD
    DLBELIVDATA_CONNECTION    = os.environ.get('DLBELIVDATA_CONNECTION')
    # CONTAINER
    CRUDOS_CONTAINER_NAME     = os.environ.get('CRUDOS_CONTAINER_NAME')
    PROCESADOS_CONTAINER_NAME = os.environ.get('PROCESADOS_CONTAINER_NAME')
    # LOG
    LOG_CONTAINER = os.environ.get('LOG_CONTAINER')
    LOG_FILE      = os.environ.get('LOG_FILE')

settings = Settings()
actual_date=datetime.today().strftime('%Y/%m/%d').replace('/0','/')

GLOBALLOG=GlobalLog(STORAGE_DLBELIVDATA_CONNECTION=settings.DLBELIVDATA_CONNECTION,
                    LOG_CONTAINER=settings.LOG_CONTAINER,
                    LOG_FILE=settings.LOG_FILE,
                    actual_date=actual_date,
                    fuente='Roomba')

GLOBALLOG.info(msg='Inicio de procesamiento para Roomba',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

try:
    azureConnection=AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to connect to azure: " + str(e),optExcInfo=True,zonaDestino='zona-procesados',origen='zona-crudos')

# COMMAND ----------

# MAGIC %md
# MAGIC ## Definiciones

# COMMAND ----------

def asignacion(df_t,table_name):
	if "field" == table_name:
		global field
		field=df_t.copy(deep=False)
	if "file_type" == table_name:
		global file_type
		file_type=df_t.copy(deep=False)
	if "process" == table_name:
		global process
		process=df_t.copy(deep=False)
	if "section" == table_name:
		global section
		section=df_t.copy(deep=False)
	if "business" == table_name:
		global business
		business=df_t.copy(deep=False)
	if "company" == table_name:
		global company
		company=df_t.copy(deep=False)
	if "country" == table_name:
		global country
		country=df_t.copy(deep=False)
	if "functionality" == table_name:
		global functionality
		functionality=df_t.copy(deep=False)
	if "language" == table_name:
		global language
		language=df_t.copy(deep=False)
	if "measure" == table_name:
		global measure
		measure=df_t.copy(deep=False)
	if "status" == table_name:
		global status
		status=df_t.copy(deep=False)
	if "supplier" == table_name:
		global supplier
		supplier=df_t.copy(deep=False)
	if "supplier_country" == table_name:
		global supplier_country
		supplier_country=df_t.copy(deep=False)
	if "user" == table_name:
		global user
		user=df_t.copy(deep=False)
	if "brand" == table_name:
		global brand
		brand=df_t.copy(deep=False)
	if "cap" == table_name:
		global cap
		cap=df_t.copy(deep=False)
	if "health" == table_name:
		global health
		health=df_t.copy(deep=False)
	if "presentation" == table_name:
		global presentation
		presentation=df_t.copy(deep=False)
	if "presentation_spec" == table_name:
		global presentation_spec
		presentation_spec=df_t.copy(deep=False)
	if "prod_market" == table_name:
		global prod_market
		prod_market=df_t.copy(deep=False)
	if "prod_market_file" == table_name:
		global prod_market_file
		prod_market_file=df_t.copy(deep=False)
	if "prod_production" == table_name:
		global prod_production
		prod_production=df_t.copy(deep=False)
	if "product" == table_name:
		global product
		product=df_t.copy(deep=False)
	if "composition" == table_name:
		global composition
		composition=df_t.copy(deep=False)
	if "formula" == table_name:
		global formula
		formula=df_t.copy(deep=False)
	if "formula_control" == table_name:
		global formula_control
		formula_control=df_t.copy(deep=False)
	if "formula_detail" == table_name:
		global formula_detail
		formula_detail=df_t.copy(deep=False)
	if "formula_section" == table_name:
		global formula_section
		formula_section=df_t.copy(deep=False)
	if "ingredient" == table_name:
		global ingredient
		ingredient=df_t.copy(deep=False)
	if "ingredient_document" == table_name:
		global ingredient_document
		ingredient_document=df_t.copy(deep=False)
	if "prod_cert" == table_name:
		global prod_cert
		prod_cert=df_t.copy(deep=False)
	if "regulation" == table_name:
		global regulation
		regulation=df_t.copy(deep=False)
	if "regulation_detail" == table_name:
		global regulation_detail
		regulation_detail=df_t.copy(deep=False)
	if "strategy" == table_name:
		global strategy
		strategy=df_t.copy(deep=False)

# COMMAND ----------

def lectura_archivos(tipo,zona_exploracion,path_exploracion):
    lista = azureConnection.blobs_from(dias=-1,container=settings.CRUDOS_CONTAINER_NAME,basePath=path_exploracion,extension=tipo)
    for file in lista:
        lecture = azureConnection.download_file_to_dataframe(container=settings.CRUDOS_CONTAINER_NAME,path=file)
        filename=file.split("/")[-1]
        asignacion(lecture,filename.replace(".parquet",""))
zona_procesados=settings.PROCESADOS_CONTAINER_NAME

# COMMAND ----------

##########################################################################
############				FASE DE LECTURA						##########
##########################################################################

tipo='parquet'
zona_exploracion=settings.CRUDOS_CONTAINER_NAME
#------------------------------------------------------------
#					|	ESQUEMA BPM	|						#
#------------------------------------------------------------
path_exploracion='ryd/tech/bpm/'
lectura_archivos(tipo,zona_exploracion,path_exploracion)

#------------------------------------------------------------
#					|	ESQUEMA COMMON	|					#
#------------------------------------------------------------

path_exploracion='ryd/tech/common/'
lectura_archivos(tipo,zona_exploracion,path_exploracion)

#------------------------------------------------------------
#					|	ESQUEMA MARKET	|					#
#------------------------------------------------------------

path_exploracion='ryd/tech/market/'
lectura_archivos(tipo,zona_exploracion,path_exploracion)

#------------------------------------------------------------
#					|	ESQUEMA RYD	|						#
#------------------------------------------------------------

path_exploracion='ryd/tech/ryd/'
lectura_archivos(tipo,zona_exploracion,path_exploracion)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Esquemas

# COMMAND ----------

# MAGIC %md
# MAGIC ### BPM

# COMMAND ----------


#------------------------------------------------------------
#					|	ESQUEMA BPM	|						#
#------------------------------------------------------------
#					---------------------
#					|	TABLAS ÚTILES	|
#					---------------------
#	-> TABLA:	section
tabla='section'
output_path='/ryd/tech/bpm/section/'
try:
    if section.empty:
        section=pd.DataFrame(columns=["section_id","section_name","process_id","process_name","parent_process_id","parent_process_name","section_status_id","section_status_name"])
    else:
        # ['section_id', 'name', 'process_id', 'process_name', 'parent_process_id','parent_process_name', 'status_id', 'status_name']
        section.rename(columns={'name':'section_name','status_id':'section_status_id','status_name':'section_status_name'},inplace=True)
    azureConnection.upload_dataframe(section,output_path+tabla,zona_procesados)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)

#					-------------------------
#					|	TABLAS NO ÚTILES	|
#					-------------------------
#	-> TABLA:	field
#	-> TABLA:	file_type
#	-> TABLA:	process

# COMMAND ----------

#------------------------------------------------------------
#					|	ESQUEMA COMMON	|					#
#------------------------------------------------------------
#					---------------------
#					|	TABLAS ÚTILES	|
#					---------------------
#	-> TABLA:	business
tabla='business'
output_path='/ryd/tech/common/business/'
try:
    if business.empty:
        business=pd.DataFrame(columns=['business_unit_id', 'bussines_code', 'bussines_name', 'company_id', 'company_name', 'bussines_status_id', 'bussines_status_name'])
    else:
        # ['business_unit_id', 'code', 'name', 'company_id', 'company_name','status_id', 'status_name']
        business.rename(columns={'code':'bussines_code','name':'bussines_name','status_id':'bussines_status_id','status_name':'bussines_status_name'},inplace=True)
    azureConnection.upload_dataframe(business,output_path+tabla,zona_procesados)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	supplier
tabla='supplier'
output_path='/ryd/tech/common/supplier/'
try:
    if supplier.empty:
        supplier=pd.DataFrame(columns=['supplier_id', 'supplier_code', 'supplier_name', 'supplier_classification_id', 'supplier_classification_name', 'supplier_url', 'supplier_status_id', 'supplier_status_name','country_id','country_name'])
    else:
        # ['supplier_id', 'code', 'name', 'supplier_classification_id','supplier_classification_name', 'country_id', 'country_name', 'url','status_id', 'status_name']
        # Ordenar columnas
        supplier=supplier[['supplier_id','code','name','supplier_classification_id','supplier_classification_name','url','status_id','status_name','country_id','country_name']]
        supplier.rename(columns={'code':'supplier_code','name':'supplier_name','url':'supplier_url','status_id':'supplier_status_id','status_name':'supplier_status_name'},inplace=True)
    azureConnection.upload_dataframe(supplier,output_path+tabla,zona_procesados)
except Exception as e:
    print("error",e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	supplier_country
tabla='supplier_country'
output_path='/ryd/tech/common/supplier_country/'
try:
    if supplier_country.empty:
        supplier_country=pd.DataFrame(columns=['supplier_id','supplier_name','country_id','country_name'])
    else:
        supplier_country=supplier_country[['supplier_id','supplier_name','country_id','country_name']]
    azureConnection.upload_dataframe(supplier_country,output_path+tabla,zona_procesados)
except Exception as e:
    print("error",e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


tabla='measure'
output_path='/ryd/tech/common/measure/'
try:
    if measure.empty:
        measure=pd.DataFrame(columns=['measure_id', 'measure_code', 'measure_name', 'measure_type_id','measure_type_name'])
    else:
        # ['measure_id', 'code', 'name', 'measure_type_id', 'measure_type_name']
        measure.rename(columns={'code':'measure_code','name':'measure_name'},inplace=True)
    azureConnection.upload_dataframe(measure,output_path+tabla,zona_procesados)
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

# COMMAND ----------

# MAGIC %md
# MAGIC ### Market

# COMMAND ----------

#------------------------------------------------------------
#					|	ESQUEMA MARKET	|					#
#------------------------------------------------------------
#					---------------------
#					|	TABLAS ÚTILES	|
#					---------------------
#	-> TABLA:	brand
tabla='brand'
output_path='/ryd/tech/market/brand/'
try:
    if brand.empty:
        brand=pd.DataFrame(columns=['brand_id', 'brand_code', 'brand_name', 'business_unit_id', 'bussines_unit_name', 'parent_brand_id', 'parent_brand_name', 'brand_status_id', 'brand_status_name'])
    else:
        # ['brand_id', 'code', 'name', 'business_unit_id', 'bussines_unit_name', 'parent_brand_id', 'parent_brand_name', 'status_id', 'status_name']
        brand.rename(columns={'code':'brand_code','name':'brand_name','status_id':'brand_status_id','status_name':'brand_status_name'},inplace=True)
    azureConnection.upload_dataframe(brand,output_path+tabla,zona_procesados)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	health
tabla='health'
output_path='/ryd/tech/market/health/'
try:
    if health.empty:
        health=pd.DataFrame(columns=['health_register_id', 'health_code', 'product_id', 'product_name', 'health_country_id', 'health_country_name', 'health_date_start', 'health_date_end', 'health_status_id', 'health_status_name', 'formula_id', 'formula_code', 'formula_model_id', 'formula_model_name', 'formula_status_id', 'formula_status_name'])
    else:
        # ['prod_health_register_id', 'code', 'product_id', 'product_name', 'country_id', 'country_name', 'date_start', 'date_end', 'status_id', 'status_name', 'formula_id', 'formula_code', 'formula_model_id', 'formula_model_name', 'formula_status_id', 'formula_status_name']
        health.rename(columns={'prod_health_register_id':'health_register_id','code':'health_code','date_start':'health_date_start','date_end':'health_date_end','status_id':'health_status_id','status_name':'health_status_name','country_id':'health_country_id','country_name':'health_country_name'},inplace=True)
    azureConnection.upload_dataframe(health,output_path+tabla,zona_procesados)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	presentation
tabla='presentation'
output_path='/ryd/tech/market/presentation/'
try:
    if presentation.empty:
        presentation=pd.DataFrame(columns=['presentation_id', 'presentation_sku', 'presentation_bar_code', 'presentation_name', 'product_id', 'product_name', 'package_id', 'package_name', 'package_type_id', 'package_type_name', 'presentation_type_id', 'presentation_type_name', 'package_supplier_id', 'package_supplier_name', 'presentation_comment', 'formula_id', 'formula_code', 'presentation_status_id', 'presentation_status_name'])
    else:
        # ['prod_presentation_id', 'sku', 'bar_code', 'name', 'product_id', 'product_name', 'package_id', 'package_name', 'package_type_id', 'package_type_name', 'presentation_type_id', 'presentation_type_name', 'package_supplier_id', 'package_supplier_name', 'comment', 'formula_id', 'formula_code', 'status_id', 'status_name']
        presentation.rename(columns={'prod_presentation_id':'presentation_id',
                                    'sku':'presentation_sku',
                                    'bar_code':'presentation_bar_code',
                                    'name':'presentation_name',
                                    'comment':'presentation_comment',
                                    'status_id':'presentation_status_id',
                                    'status_name':'presentation_status_name'},
                            inplace=True)
    azureConnection.upload_dataframe(presentation,output_path+tabla,zona_procesados)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	presentation_spec
tabla='presentation_spec'
output_path='/ryd/tech/market/presentation_spec/'
try:
    if presentation_spec.empty:
        presentation_spec=pd.DataFrame(columns=['presentation_id', 'presentation_name', 'field_id', 'field_name','spec_value', 'spec_description', 'spec_status_id', 'spec_status_name'])
    else:
        # ['prod_presentation_id', 'prod_presentation_name', 'field_id', 'field_name', 'value', 'description', 'status_id', 'status_name']
        presentation_spec.rename(columns={	'prod_presentation_id':'presentation_id',
                                            'prod_presentation_name':'presentation_name',
                                            'description':'spec_description',
                                            'value':'spec_value',
                                            'status_id':'spec_status_id',
                                            'status_name':'spec_status_name'},
                                 inplace=True)
    azureConnection.upload_dataframe(presentation_spec,output_path+tabla,zona_procesados)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	production
tabla='production'
output_path='/ryd/tech/market/production/'
try:
    if prod_production.empty:
        prod_production=pd.DataFrame(columns=['prod_production_id', 'presentation_id', 'presentation_name', 'country_production_id', 'country_production_name', 'production_plant_id', 'production_plant_name', 'production_status_id', 'production_status_name'])
    else:
        # ['prod_production_id', 'prod_presentation_id', 'prod_presentation_name', 'country_id', 'country_name', 'supplier_id', 'supplier_name', 'status_id', 'status_name']
        prod_production.rename(columns={'country_id':'country_production_id','country_name':'country_production_name','supplier_id':'production_plant_id','supplier_name':'production_plant_name','prod_presentation_id':'presentation_id','prod_presentation_name':'presentation_name','status_id':'production_status_id','status_name':'production_status_name'},inplace=True)
    azureConnection.upload_dataframe(prod_production,output_path+tabla,zona_procesados)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	product
tabla='product'
output_path='/ryd/tech/market/product/'
try:
    if product.empty:
        product=pd.DataFrame(columns=['product_id', 'product_name', 'brand_id', 'brand_name', 'product_category_id', 'product_category_code', 'product_category_name', 'flavor_id', 'flavor_name', 'product_status_id', 'product_status_name'])
    else:
        #['product_id', 'name', 'brand_id', 'brand_name', 'product_category_id', 'product_category_code', 'product_category_name', 'flavor_id', 'flavor_name', 'status_id', 'status_name']
        product.rename(columns={'name':'product_name','status_id':'product_status_id','status_name':'product_status_name'},inplace=True)
    azureConnection.upload_dataframe(product,output_path+tabla,zona_procesados)
except Exception as e:
    GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)
#					-------------------------
#					|	TABLAS NO ÚTILES	|
#					-------------------------
#	-> TABLA:	cap
#	-> TABLA:	prod_market -> se movió a consolidada de distribución
#	-> TABLA:	prod_market_file


# COMMAND ----------

# MAGIC %md
# MAGIC ### RYD

# COMMAND ----------

#------------------------------------------------------------
#					|	ESQUEMA RYD	|						#
#------------------------------------------------------------
#					---------------------
#					|	TABLAS ÚTILES	|
#					---------------------
#	-> TABLA:	regulation_detail
tabla='regulation_detail'
output_path='/ryd/tech/ryd/regulation_detail/'
try:
    if regulation_detail.empty:
        regulation_detail=pd.DataFrame(columns=['regulation_detail_id',
                                                'regulation_id',
                                                'regulation_name',
                                                'regulation_type_id',
                                                'regulation_type_name',
                                                'technological_function_id',
                                                'technological_function_name',
                                                'ingredient_id',
                                                'ingredient_name',
                                                'regulation_country_id',
                                                'regulation_country_name',
                                                'product_category_id',
                                                'product_category_name',
                                                'regulation_min',
                                                'regulation_max',
                                                'regulation_measure_id',
                                                'regulation_measure_name',
                                                'regulation_measure_type_id',
                                                'regulation_measure_type_name',
                                                'regulation_status_id',
                                                'regulation_status_name'])
    else:
        # ['regulation_detail_id', 'regulation_id', 'regulation_name', 'type_regulation_id', 'type_regulation_name', 'technological_function_id', 'technological_function_name', 'ingredient_id', 'ingredient_name', 'country_id', 'country_name', 'product_category_id', 'product_category_name', 'min', 'max', 'measure_id', 'measure_name', 'measure_type_id', 'measure_type_name', 'status_id', 'status_name']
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
    azureConnection.upload_dataframe(regulation_detail,output_path+tabla,zona_procesados)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	composition_detail -> basada en composition and regulation
tabla='composition_detail'
output_path='/ryd/tech/ryd/composition_detail/'
try:
    if composition.empty:
        composition_detail=pd.DataFrame(columns=['composition_detail_id', 'composition_id', 'composition_name', 'composition_density', 'formula_id', 'formula_code', 'ingredient_id', 'ingredient_code', 'ingredient_name', 'technological_function_id', 'technological_function_name', 'regulation_detail_id', 'composition_aggregation_order', 'composition_weight_measure_id', 'composition_weight_measure_name', 'composition_weight_measure_type', 'composition_weight_measure_value', 'composition_volume_measure_id', 'composition_volume_measure_name', 'composition_volume_measure_type', 'composition_volume_measure_value', 'composition_percentage_in_formula', 'composition_use_in_100_ml', 'composition_ppm', 'composition_acidity', 'composition_sugar_solids_content', 'composition_cost', 'composition_cost_per_liter', 'composition_ins', 'composition_line_input', 'composition_status_id', 'composition_status_name','regulation_detail_id','regulation_id','regulation_name','regulation_type_id','regulation_type_name','regulation_country_id','regulation_country_name','product_category_id','product_category_name','regulation_min','regulation_max','regulation_measure_id','regulation_measure_name','regulation_measure_type_id','regulation_measure_type_name','regulation_status_id','regulation_status_name'])
    else:
        # ['prod_composition_detail_id', 'prod_composition_id', 'prod_composition_name', 'prod_composition_density', 'prod_formula_id', 'prod_formula_code', 'ingredient_id', 'ingredient_code', 'ingredient_name', 'technological_function_id', 'technological_function_name', 'regulation_detail_id', 'aggregation_order', 'weight_measure_id', 'weight_measure_name', 'weight_measure_type', 'weight_measure_value', 'volume_measure_id', 'volume_measure_name', 'volume_measure_type', 'volume_measure_value', 'percentage_in_formula', 'use_in_100_ml', 'ppm', 'acidity', 'sugar_solids_content', 'cost', 'cost_per_liter', 'ins', 'line_input', 'status_id', 'status_name']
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
        # JOIN WITH REGULATION_DETAIL
        regulation_detail_composition=regulation_detail[['regulation_detail_id','regulation_id','regulation_name','regulation_type_id','regulation_type_name','regulation_country_id','regulation_country_name','product_category_id','product_category_name','regulation_min','regulation_max','regulation_measure_id','regulation_measure_name','regulation_measure_type_id','regulation_measure_type_name']]
        composition_detail=pd.merge(composition,regulation_detail_composition,how='left',left_on='regulation_detail_id',right_on='regulation_detail_id')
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
                                               'product_category_name']]
    azureConnection.upload_dataframe(composition_detail,output_path+tabla,zona_procesados)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	formula
tabla='formula'
output_path='/ryd/tech/ryd/formula/'
try:
    if formula.empty:
        formula_product=pd.DataFrame(columns=['formula_id', 'formula_code', 'product_id', 'product_name', 'formula_model_id', 'formula_model_name', 'formula_process_type_id', 'formula_process_type_name', 'formula_previous_id', 'formula_previous_code', 'formula_version', 'formula_dilution', 'formula_category', 'formula_spicy', 'formula_water_treatment', 'formula_sanitizing_category', 'formula_max_sanitation_frenquency', 'formula_inactivity_time', 'formula_agitation', 'formula_instructions', 'formula_due_date', 'formula_status_id', 'formula_status_name', 'product_id', 'brand_id', 'brand_name', 'flavor_id', 'flavor_name', 'product_category_id', 'product_category_code', 'product_category_name'])
    else:
        # ['prod_formula_id', 'code', 'product_id', 'product_name', 'prod_formula_model_id', 'prod_formula_model_name', 'prod_process_type_id', 'prod_process_type_name', 'prod_formula_previous_id', 'prod_formula_previous_code', 'version', 'dilution', 'category', 'spicy', 'water_treatment', 'sanitizing_category', 'max_sanitation_frenquency', 'inactivity_time', 'agitation', 'instructions', 'due_date', 'status_id', 'status_name']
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
    azureConnection.upload_dataframe(formula_product,output_path+tabla,zona_procesados)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	formula_control
tabla='formula_control'
output_path='/ryd/tech/ryd/formula_control/'
try:
    if formula_control.empty:
        formula_control=pd.DataFrame(columns=['formula_control_id','formula_id','formula_code','formula_control_description','formula_control_version','formula_control_recorded_at','formula_control_recorded_user_id','formula_control_recorded_user_name'])
    else:
        formula_control.rename(columns={'prod_formula_control_id':'formula_control_id',
                                        'prod_formula_id':'formula_id',
                                        'prod_formula_code':'formula_code',
                                        'description':'formula_control_description',
                                        'version':'formula_control_version',
                                        'recorded_at':'formula_control_recorded_at',
                                        'recorded_user_id':'formula_control_recorded_user_id',
                                        'recorded_user_name':'formula_control_recorded_user_name',
                                        
                                        },inplace=True)
    azureConnection.upload_dataframe(formula_control,output_path+tabla,zona_procesados)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	formula_process
tabla='formula_process'
output_path='/ryd/tech/ryd/formula_process/'
try:
    if formula_detail.empty:
        formula_detail_section=pd.DataFrame(columns=['formula_detail_id', 'formula_id', 'formula_code', 'field_id', 'field_name', 'section_id', 'section_name', 'section_process_id', 'section_process_name', 'section_parent_process_id', 'section_parent_process_name', 'formula_detail_min_value', 'formula_detail_target_value', 'formula_detail_max_value', 'formula_detail_status_id', 'formula_detail_status_name'])
    else:
        # ['prod_formula_detail_id', 'prod_formula_id', 'prod_formula_code', 'section_id', 'section_name', 'field_id', 'field_name', 'min_value', 'target_value', 'max_value', 'status_id', 'status_name']
        formula_detail.rename(columns={'prod_formula_detail_id':'formula_detail_id',
                                       'prod_formula_id':'formula_id',
                                       'prod_formula_code':'formula_code',
                                       'min_value':'formula_detail_min_value',
                                       'target_value':'formula_detail_target_value',
                                       'max_value':'formula_detail_max_value',
                                       'status_id':'formula_detail_status_id',
                                       'status_name':'formula_detail_status_name'},
                              inplace=True)
        section_parent=section[['section_id','process_id','process_name','parent_process_id','parent_process_name']]
        section_parent.rename(columns={'process_id':'section_process_id','process_name':'section_process_name','parent_process_id':'section_parent_process_id','parent_process_name':'section_parent_process_name'},inplace=True)
        formula_detail_section=pd.merge(formula_detail,section_parent,how='left',left_on='section_id',right_on='section_id')
    azureConnection.upload_dataframe(formula_detail_section,output_path+tabla,zona_procesados)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	ingredient
tabla='ingredient'
output_path='/ryd/tech/ryd/ingredient/'
try:
    if ingredient.empty:
        ingredient_supplier=pd.DataFrame(columns=['ingredient_id', 'ingredient_code', 'ingredient_name', 'ingredient_description', 'ingredient_status_id', 'ingredient_status_name', 'supplier_id', 'supplier_name', 'supplier_country_id', 'supplier_country_name'])
    else:
        # ['ingredient_id', 'code', 'name', 'description', 'status_id', 'status_name', 'supplier_id', 'supplier_name']
        ingredient.rename(columns={'code':'ingredient_code','name':'ingredient_name','description':'ingredient_description','status_id':'ingredient_status_id','status_name':'ingredient_status_name'},inplace=True)
        supplier_c=supplier[['supplier_id','country_id','country_name']]
        supplier_c.rename(columns={'country_id':'supplier_country_id','country_name':'supplier_country_name'},inplace=True)
        ingredient_supplier=pd.merge(ingredient,supplier_c,how='left',left_on='supplier_id',right_on='supplier_id')
    azureConnection.upload_dataframe(ingredient_supplier,output_path+tabla,zona_procesados)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	prod_market
tabla='prod_market'
output_path='/ryd/tech/ryd/prod_market/'
try:
    if prod_market.empty:
        prod_market=pd.DataFrame(columns=['prod_market_id','prod_production_id','prod_production_code','prod_production_name','prod_production_status_id','prod_production_status_name','country_distribution_id','country_distribution_name','distribution_plant_id','distribution_plant_name','distribution_country_id','distribution_country_name','distribution_import_code','distribution_regulatory_requirement','presentation_id','presentation_name','distribution_status_id','distribution_status_name'])
    else:
        prod_market.rename(columns={'country_id':'distribution_country_id',
                                    'country_name':'distribution_country_name',
                                    'country_distribution_id':'prod_distribution_id',
                                    'import_code':'distribution_import_code',
                                    'regulatory_requirement':'distribution_regulatory_requirement',
                                    'prod_presentation_id':'presentation_id',
                                    'prod_presentation_name':'presentation_name',
                                    'status_id':'distribution_status_id',
                                    'status_name':'distribution_status_name'
                                   },inplace=True)
    #azureConnection.upload_dataframe(prod_market,output_path+tabla,zona_procesados)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)


#	-> TABLA:	prod_distribution
tabla='distribution'
output_path='/ryd/tech/ryd/prod_distribution/'
try:
    if prod_production.empty:
        prod_distribution=pd.DataFrame(columns=['prod_market_id', 'prod_production_id', 'presentation_id', 'presentation_name', 'distribution_country_id', 'distribution_country_name', 'distribution_import_code', 'distributors_data', 'distribution_regulatory_requirement', 'distribution_status_id', 'distribution_status_name', 'production_country_id', 'production_country_name', 'production_plant_id', 'production_plant_name'])
    else:
        # ['prod_production_id', 'prod_presentation_id', 'prod_presentation_name', 'country_id', 'country_name', 'supplier_id', 'supplier_name', 'status_id', 'status_name']
        prod_production_m=prod_production[['prod_production_id','country_production_id','country_production_name','production_plant_id','production_plant_name']]
        prod_production_m.rename(columns={'country_production_id':'production_country_id','country_production_name':'production_country_name'},inplace=True)
        prod_distribution=prod_market.merge(prod_production_m,how='left',left_on='prod_production_id',right_on='prod_production_id')
    azureConnection.upload_dataframe(prod_distribution,output_path+tabla,zona_procesados)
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

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas Consolidadas

# COMMAND ----------

#------------------------------------------------------------
#				|	TABLAS CONSOLIDADAS	|					#
#------------------------------------------------------------
#	-> TABLA:	presentation_distribution (presentation and distribution)

tabla='presentation_market'
output_path='/ryd/tech/ryd/presentation_distribution/'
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
    azureConnection.upload_dataframe(presentation_distribution,output_path+tabla,zona_procesados)
except Exception as e:
    print("error",tabla,e)
    #GLOBALLOG.error(msg=f'Error trying process: ' + str(tabla),optExcInfo=True)

# COMMAND ----------

GLOBALLOG.info(msg='Fin de procesamiento para R&D',ignore=False,zonaDestino='zona-procesados',origen='zona-crudos')
