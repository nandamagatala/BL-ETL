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
    # ENVIRONMENT
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"
    # STORAGE CLOUD
    DLBELIVDATA_CONNECTION    = dbutils.secrets.get(scope=env_mode, key="DLBELIVDATA-CONNECTION")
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
    azureConnection = AzureConnection(settings.DLBELIVDATA_CONNECTION)
    azureConnection.connect()
except Exception as e:
    GLOBALLOG.error(
        msg=f"Error trying to connect to azure: {e}",
        optExcInfo=True,
        zonaDestino="zona-procesados",
        origen="zona-crudos",
    )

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


# -----------------------------------------------------------
#					|	 ESQUEMA BPM	 |					#
# -----------------------------------------------------------
#					---------------------
#					|	TABLAS ÚTILES	|
#					---------------------

#	-> TABLA: section

# Tabla y path de la misma
tabla = "section"
output_path = "/ryd/tech/bpm/section/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (section.empty):

        # Dataframe de la tabla
        section = pd.DataFrame(
            columns=[
                "section_id",
                "section_name",
                "section_name_en",
                "process_id",
                "process_name",
                "process_name_en",
                "parent_process_id",
                "parent_process_name",
                "parent_process_name_en",
                "section_status_id",
                "section_status_name",
                "section_status_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas
        section.rename(
            columns={
                "name": "section_name",
                "name_en": "section_name_en",
                "status_id": "section_status_id",
                'status_name': 'section_status_name',
                "status_name_en": "section_status_name_en",
            },
            inplace=True,
        )

    # Eliminación de cualquier valor nulo en string
    section = section.replace("nan", None)
    section = section.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(section, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)


#					-------------------------
#					|	TABLAS NO ÚTILES	|
#					-------------------------
#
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

# Tabla: /ryd/tech/common/business/business

# Tabla y path de la misma
tabla = "business"
output_path = "/ryd/tech/common/business/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (business.empty):

        # Dataframe de la tabla
        business = pd.DataFrame(
            columns=[
                "business_unit_id",
                "bussines_code",
                "bussines_name",
                "company_id",
                "company_name",
                "bussines_status_id",
                "bussines_status_name",
                "business_status_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas
        business.rename(
            columns={
                "code": "bussines_code",
                "name": "bussines_name",
                "status_id": "bussines_status_id",
                "status_name": "bussines_status_name",
                "status_name_en": "business_status_name_en",
            },
            inplace=True,
        )

    # Eliminación de cualquier valor nulo en string
    business = business.replace("nan", None)
    business = business.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(business, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/common/supplier/supplier

# Tabla y path de la misma
tabla = "supplier"
output_path = "/ryd/tech/common/supplier/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (supplier.empty):

        # Dataframe de la tabla
        supplier = pd.DataFrame(
            columns=[
                "supplier_id",
                "supplier_code",
                "supplier_name",
                "supplier_classification_id",
                "supplier_classification_name",
                "supplier_classification_name_en",
                "supplier_url",
                "supplier_status_id",
                "supplier_status_name",
                "supplier_status_name_en",
                "country_id",
                "country_name",
                "country_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Obtención y ordenamiento de las columnas
        supplier = supplier[[
            "supplier_id",
            "code",
            "name",
            "supplier_classification_id",
            "supplier_classification_name",
            "supplier_classification_name_en",
            "url",
            "status_id",
            "status_name",
            "status_name_en",
            "country_id",
            "country_name",
            "country_name_en",
        ]]

        # Renombrado de las columnas
        supplier.rename(
            columns={
                "code": "supplier_code",
                "name": "supplier_name",
                "url": "supplier_url",
                "status_id": "supplier_status_id",
                "status_name": "supplier_status_name",
                "status_name_en": "supplier_status_name_en",
            },
            inplace=True,
        )

    # Eliminación de cualquier valor nulo en string
    supplier = supplier.replace("nan", None)
    supplier = supplier.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(supplier, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    print("error", e)
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/common/supplier_country/supplier_country

# Tabla y path de la misma
tabla = "supplier_country"
output_path = "/ryd/tech/common/supplier_country/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (supplier_country.empty):

        # Dataframe de la tabla
        supplier_country = pd.DataFrame(
            columns=[
                "supplier_id",
                "supplier_name",
                "country_id",
                "country_name",
                "country_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Selección de las columnas del dataframe
        supplier_country = supplier_country[[
            "supplier_id",
            "supplier_name",
            "country_id",
            "country_name",
            "country_name_en",
        ]]

    # Eliminación de cualquier valor nulo en string
    supplier_country = supplier_country.replace("nan", None)
    supplier_country = supplier_country.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(supplier_country, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    print("error", e)
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)

# Tabla: /ryd/tech/common/measure/measure

# Tabla y path de la misma
tabla = "measure"
output_path = "/ryd/tech/common/measure/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (measure.empty):

        # Dataframe de la tabla
        measure = pd.DataFrame(
            columns=[
                "measure_id",
                "measure_code",
                "measure_name",
                "measure_name_en",
                "measure_type_id",
                "measure_type_name",
                "measure_type_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas
        measure.rename(
            columns={
                "code": "measure_code",
                "name": "measure_name",
                "name_en": "measure_name_en",
            },
            inplace=True,
        )

    # Eliminación de cualquier valor nulo en string
    measure = measure.replace("nan", None)
    measure = measure.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(measure, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    print("error", e)
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)


#					-------------------------
#					|	TABLAS NO ÚTILES	|
#					-------------------------
#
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

# Tabla: /ryd/tech/market/brand/brand

# Tabla y path de la misma
tabla = "brand"
output_path = "/ryd/tech/market/brand/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (brand.empty):

        # Dataframe de la tabla
        brand = pd.DataFrame(
            columns=[
                "brand_id",
                "brand_code",
                "brand_name",
                "business_unit_id",
                "bussines_unit_name",
                "parent_brand_id",
                "parent_brand_name",
                "brand_status_id",
                "brand_status_name",
                "brand_status_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas
        brand.rename(
            columns={
                "code": "brand_code",
                "name": "brand_name",
                "status_id": "brand_status_id",
                "status_name": "brand_status_name",
                "status_name_en": "brand_status_name_en",
            },
            inplace=True,
        )

    # Eliminación de cualquier valor nulo en string
    brand = brand.replace("nan", None)
    brand = brand.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(brand, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/market/health/health

# Tabla y path de la misma
tabla = "health"
output_path = "/ryd/tech/market/health/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (health.empty):

        # Dataframe de la tabla
        health = pd.DataFrame(
            columns=[
                "health_register_id",
                "health_code",
                "product_id",
                "product_name",
                "product_name_en",
                "health_country_id",
                "health_country_name",
                "health_country_name_en",
                "health_date_start",
                "health_date_end",
                "health_status_id",
                "health_status_name",
                "health_status_name_en",
                "formula_id",
                "formula_code",
                "formula_model_id",
                "formula_model_name",
                "formula_model_name_en",
                "formula_status_id",
                "formula_status_name",
                "formula_status_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas
        health.rename(
            columns={
                "prod_health_register_id": "health_register_id",
                "code": "health_code",
                "date_start": "health_date_start",
                "date_end": "health_date_end",
                "status_id": "health_status_id",
                "status_name": "health_status_name",
                "status_name_en": "health_status_name_en",
                "country_id": "health_country_id",
                "country_name": "health_country_name",
                "country_name_en": "health_country_name_en",
            },
            inplace=True,
        )

    # Eliminación de cualquier valor nulo en string
    health = health.replace("nan", None)
    health = health.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(health, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/market/presentation/presentation

# Tabla y path de la misma
tabla = "presentation"
output_path = "/ryd/tech/market/presentation/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (presentation.empty):

        # Dataframe de la tabla
        presentation = pd.DataFrame(
            columns=[
                "presentation_id",
                "presentation_sku",
                "presentation_bar_code",
                "presentation_name",
                "presentation_name_en",
                "product_id",
                "product_name",
                "product_name_en",
                "package_id",
                "package_name",
                "package_name_en",
                "package_type_id",
                "package_type_name",
                "package_type_name_en",
                "presentation_type_id",
                "presentation_type_name",
                "presentation_type_name_en",
                "package_supplier_id",
                "package_supplier_name",
                "presentation_comment",
                "presentation_comment_en",
                "formula_id",
                "formula_code",
                "presentation_status_id",
                "presentation_status_name",
                "presentation_status_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas
        presentation.rename(
            columns={
                "prod_presentation_id": "presentation_id",
                "sku": "presentation_sku",
                "bar_code": "presentation_bar_code",
                "name": "presentation_name",
                "name_en": "presentation_name_en",
                "comment": "presentation_comment",
                "comment_en": "presentation_comment_en",
                "status_id": "presentation_status_id",
                "status_name": "presentation_status_name",
                "status_name_en": "presentation_status_name_en",
            },
            inplace=True,
        )

    # Eliminación de cualquier valor nulo en string
    presentation = presentation.replace("nan", None)
    presentation = presentation.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(presentation, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/market/presentation_spec/presentation_spec

# Tabla y path de la misma
tabla = "presentation_spec"
output_path = "/ryd/tech/market/presentation_spec/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (presentation_spec.empty):

        # Dataframe de la tabla
        presentation_spec = pd.DataFrame(
            columns=[
                "presentation_id",
                "presentation_name",
                "presentation_name_en",
                "field_id",
                "field_name",
                "field_name_en",
                "spec_value",
                "spec_value_en"
                "spec_description",
                "spec_status_id",
                "spec_status_name",
                "spec_status_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas
        presentation_spec.rename(
            columns={
                "prod_presentation_id": "presentation_id",
                "prod_presentation_name": "presentation_name",
                "prod_presentation_name_en": "presentation_name_en",
                "description": "spec_description",
                "value": "spec_value",
                "value_en": "spec_value_en",
                "status_id": "spec_status_id",
                "status_name": "spec_status_name",
                "status_name_en": "spec_status_name_en",
            },
            inplace=True,
        )

    # Eliminación de cualquier valor nulo en string
    presentation_spec = presentation_spec.replace("nan", None)
    presentation_spec = presentation_spec.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(presentation_spec, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/market/production/production

# Tabla y path de la misma
tabla = "production"
output_path = "/ryd/tech/market/production/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (prod_production.empty):

        # Dataframe de la tabla
        prod_production = pd.DataFrame(
            columns=[
                "prod_production_id",
                "presentation_id",
                "presentation_name",
                "presentation_name_en",
                "country_production_id",
                "country_production_name",
                "country_production_name_en",
                "production_plant_id",
                "production_plant_name",
                "production_status_id",
                "production_status_name",
                "production_status_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas
        prod_production.rename(
            columns={
                "country_id": "country_production_id",
                "country_name": "country_production_name",
                "country_name_en": "country_production_name_en",
                "supplier_id": "production_plant_id",
                "supplier_name": "production_plant_name",
                "prod_presentation_id": "presentation_id",
                "prod_presentation_name": "presentation_name",
                "prod_presentation_name_en": "presentation_name_en",
                "status_id": "production_status_id",
                "status_name": "production_status_name",
                "status_name_en": "production_status_name_en",
            },
            inplace=True,
        )

    # Eliminación de cualquier valor nulo en string
    prod_production = prod_production.replace("nan", None)
    prod_production = prod_production.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(prod_production, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/market/product/product

# Tabla y path de la misma
tabla = "product"
output_path = "/ryd/tech/market/product/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (product.empty):

        # Dataframe de la tabla
        product = pd.DataFrame(
            columns=[
                "product_id",
                "product_name",
                "product_name_en",
                "brand_id",
                "brand_name",
                "product_category_id",
                "product_category_code",
                "product_category_name",
                "product_category_name_en",
                "flavor_id",
                "flavor_name",
                "flavor_name_en",
                "product_status_id",
                "product_status_name",
                "product_status_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas
        product.rename(
            columns={
                "name": "product_name",
                "name_en": "product_name_en",
                "status_id": "product_status_id",
                "status_name": "product_status_name",
                "status_name_en": "product_status_name_en",
            },
            inplace=True,
        )

    # Eliminación de cualquier valor nulo en string
    product = product.replace("nan", None)
    product = product.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(product, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    GLOBALLOG.error(msg=f"Error trying process: {tabla}", optExcInfo=True)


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

# Tabla: /ryd/tech/ryd/regulation_detail/regulation_detail

# Tabla y path de la misma
tabla = "regulation_detail"
output_path = "/ryd/tech/ryd/regulation_detail/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (regulation_detail.empty):

        # Dataframe de la tabla
        regulation_detail = pd.DataFrame(
            columns=[
                "regulation_detail_id",
                "regulation_id",
                "regulation_name",
                "regulation_name_en",
                "regulation_type_id",
                "regulation_type_name",
                "regulation_type_name_en",
                "technological_function_id",
                "technological_function_name",
                "technological_function_name_en",
                "ingredient_id",
                "ingredient_name",
                "ingredient_name_en",
                "regulation_country_id",
                "regulation_country_name",
                "regulation_country_name_en",
                "product_category_id",
                "product_category_name",
                "product_category_name_en",
                "regulation_min",
                "regulation_max",
                "regulation_measure_id",
                "regulation_measure_name",
                "regulation_measure_name_en",
                "regulation_measure_type_id",
                "regulation_measure_type_name",
                "regulation_measure_type_name_en",
                "regulation_status_id",
                "regulation_status_name",
                "regulation_status_name_en",
            ]
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas
        regulation_detail.rename(
            columns={
                "country_id": "regulation_country_id",
                "country_name": "regulation_country_name",
                "country_name_en": "regulation_country_name_en",
                "min": "regulation_min",
                "max": "regulation_max",
                "measure_id": "regulation_measure_id",
                "measure_name": "regulation_measure_name",
                "measure_name_en": "regulation_measure_name_en",
                "measure_type_id": "regulation_measure_type_id",
                "measure_type_name": "regulation_measure_type_name",
                "measure_type_name_en": "regulation_measure_type_name_en",
                "type_regulation_id": "regulation_type_id",
                "type_regulation_name": "regulation_type_name",
                "type_regulation_name_en": "regulation_type_name_en",
                "status_id": "regulation_status_id",
                "status_name": "regulation_status_name",
                "status_name_en": "regulation_status_name_en",
            },
            inplace=True,
        )

    # Eliminación de cualquier valor nulo en string
    regulation_detail = regulation_detail.replace("nan", None)
    regulation_detail = regulation_detail.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(regulation_detail, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    print("error", e)
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/ryd/composition_detail/composition_detail

# Tabla y path de la misma
tabla = "composition_detail"
output_path = "/ryd/tech/ryd/composition_detail/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (composition.empty):

        # Dataframe de la tabla
        composition_detail = pd.DataFrame(
            columns=[
                "composition_detail_id",
                "composition_id",
                "composition_name",
                "composition_name_en",
                "composition_density",
                "formula_id",
                "formula_code",
                "ingredient_id",
                "ingredient_code",
                "ingredient_name",
                "ingredient_name_en",
                "technological_function_id",
                "technological_function_name",
                "technological_function_name_en",
                "composition_aggregation_order",
                "composition_weight_measure_id",
                "composition_weight_measure_name",
                "composition_weight_measure_name_en",
                "composition_weight_measure_type",
                "composition_weight_measure_type_en",
                "composition_weight_measure_value",
                "composition_volume_measure_id",
                "composition_volume_measure_name",
                "composition_volume_measure_name_en",
                "composition_volume_measure_type",
                "composition_volume_measure_type_en",
                "composition_volume_measure_value",
                "composition_percentage_in_formula",
                "composition_use_in_100_ml",
                "composition_ppm",
                "composition_acidity",
                "composition_sugar_solids_content",
                "composition_cost",
                "composition_cost_per_liter",
                "composition_ins",
                "composition_line_input",
                "composition_status_id",
                "composition_status_name",
                "composition_status_name_en",
                "regulation_detail_id",
                "regulation_id",
                "regulation_name",
                "regulation_name_en",
                "regulation_type_id",
                "regulation_type_name",
                "regulation_type_name_en",
                "regulation_country_id",
                "regulation_country_name",
                "regulation_country_name_en",
                "product_category_id",
                "product_category_name",
                "product_category_name_en",
                "regulation_min",
                "regulation_max",
                "regulation_measure_id",
                "regulation_measure_name",
                "regulation_measure_name_en",
                "regulation_measure_type_id",
                "regulation_measure_type_name",
                "regulation_measure_type_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas de composition para hacer un merge
        composition.rename(
            columns={
                "prod_composition_detail_id": "composition_detail_id",
                "prod_composition_id": "composition_id",
                "prod_composition_name": "composition_name",
                "prod_composition_name_en": "composition_name_en",
                "prod_composition_density": "composition_density",
                "prod_formula_id": "formula_id",
                "prod_formula_code": "formula_code",
                "aggregation_order": "composition_aggregation_order",
                "weight_measure_id": "composition_weight_measure_id",
                "weight_measure_name": "composition_weight_measure_name",
                "weight_measure_name_en": "composition_weight_measure_name_en",
                "weight_measure_type": "composition_weight_measure_type",
                "weight_measure_type_en": "composition_weight_measure_type_en",
                "weight_measure_value": "composition_weight_measure_value",
                "volume_measure_id": "composition_volume_measure_id",
                "volume_measure_name": "composition_volume_measure_name",
                "volume_measure_name_en": "composition_volume_measure_name_en",
                "volume_measure_type": "composition_volume_measure_type",
                "volume_measure_type_en": "composition_volume_measure_type_en",
                "volume_measure_value": "composition_volume_measure_value",
                "percentage_in_formula": "composition_percentage_in_formula",
                "use_in_100_ml": "composition_use_in_100_ml",
                "ppm": "composition_ppm",
                "acidity": "composition_acidity",
                "sugar_solids_content": "composition_sugar_solids_content",
                "cost": "composition_cost",
                "cost_per_liter": "composition_cost_per_liter",
                "ins": "composition_ins",
                "line_input": "composition_line_input",
                "status_id": "composition_status_id",
                "status_name": "composition_status_name",
                "status_name_en": "composition_status_name_en",
            },
            inplace=True,
        )

        # Columnas de regulation_detail a mergear
        regulation_detail_composition = regulation_detail[[
            "regulation_detail_id",
            "regulation_id",
            "regulation_name",
            "regulation_name_en",
            "regulation_type_id",
            "regulation_type_name",
            "regulation_type_name_en",
            "regulation_country_id",
            "regulation_country_name",
            "regulation_country_name_en",
            "product_category_id",
            "product_category_name",
            "product_category_name_en",
            "regulation_min",
            "regulation_max",
            "regulation_measure_id",
            "regulation_measure_name",
            "regulation_measure_name_en",
            "regulation_measure_type_id",
            "regulation_measure_type_name",
            "regulation_measure_type_name_en",
        ]]

        # Merge de composition y regulation_detail
        composition_detail = pd.merge(
            composition,
            regulation_detail_composition,
            how="left",
            left_on="regulation_detail_id",
            right_on="regulation_detail_id",
        )

        # Columnas a conservar del merge
        composition_detail = composition_detail[[
            "composition_detail_id",
            "composition_id",
            "composition_name",
            "composition_name_en",
            "composition_density",
            "formula_id",
            "formula_code",
            "ingredient_id",
            "ingredient_code",
            "ingredient_name",
            "ingredient_name_en",
            "technological_function_id",
            "technological_function_name",
            "technological_function_name_en",
            "composition_aggregation_order",
            "composition_weight_measure_id",
            "composition_weight_measure_name",
            "composition_weight_measure_name_en",
            "composition_weight_measure_type",
            "composition_weight_measure_type_en",
            "composition_weight_measure_value",
            "composition_volume_measure_id",
            "composition_volume_measure_name",
            "composition_volume_measure_name_en",
            "composition_volume_measure_type",
            "composition_volume_measure_type_en",
            "composition_volume_measure_value",
            "composition_percentage_in_formula",
            "composition_use_in_100_ml",
            "composition_ppm",
            "composition_acidity",
            "composition_sugar_solids_content",
            "composition_cost",
            "composition_cost_per_liter",
            "composition_ins",
            "composition_line_input",
            "composition_status_id",
            "composition_status_name",
            "composition_status_name_en",
            "regulation_detail_id",
            "regulation_id",
            "regulation_name",
            "regulation_name_en",
            "regulation_type_id",
            "regulation_type_name",
            "regulation_type_name_en",
            "regulation_country_id",
            "regulation_country_name",
            "regulation_country_name_en",
            "product_category_id",
            "product_category_name",
            "product_category_name_en",
            "regulation_min",
            "regulation_max",
            "regulation_measure_id",
            "regulation_measure_name",
            "regulation_measure_name_en",
            "regulation_measure_type_id",
            "regulation_measure_type_name",
            "regulation_measure_type_name_en",
        ]]

    # Eliminación de cualquier valor nulo en string
    composition_detail = composition_detail.replace("nan", None)
    composition_detail = composition_detail.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(composition_detail, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    print("error", e)
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/ryd/formula/formula

# Tabla y path de la misma
tabla = "formula"
output_path = "/ryd/tech/ryd/formula/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (formula.empty):

        # Dataframe de la tabla
        formula_product = pd.DataFrame(
            columns=[
                "formula_id",
                "formula_code",
                "product_name",
                "product_name_en",
                "formula_model_id",
                "formula_model_name",
                "formula_model_name_en",
                "formula_process_type_id",
                "formula_process_type_name",
                "formula_process_type_name_en",
                "formula_previous_id",
                "formula_previous_code",
                "formula_version",
                "formula_dilution",
                "formula_category",
                "formula_spicy",
                "formula_water_treatment",
                "formula_water_treatment_en",
                "formula_sanitizing_category",
                "formula_sanitizing_category_en",
                "formula_max_sanitation_frenquency",
                "formula_max_sanitation_frenquency_en",
                "formula_inactivity_time",
                "formula_inactivity_time_en",
                "formula_agitation",
                "formula_agitation_en",
                "formula_instructions",
                "formula_instructions_en",
                "formula_due_date",
                "formula_status_id",
                "formula_status_name",
                "formula_status_name_en",
                "product_id",
                "brand_id",
                "brand_name",
                "flavor_id",
                "flavor_name",
                "product_category_id",
                "product_category_code",
                "product_category_name",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas de formula
        formula.rename(
            columns={
                "prod_formula_id": "formula_id",
                "code": "formula_code",
                "prod_formula_model_id": "formula_model_id",
                "prod_formula_model_name": "formula_model_name",
                "prod_formula_model_name_en": "formula_model_name_en",
                "prod_process_type_id": "formula_process_type_id",
                "prod_process_type_name": "formula_process_type_name",
                "prod_process_type_name_en": "formula_process_type_name_en",
                "prod_formula_previous_id": "formula_previous_id",
                "prod_formula_previous_code": "formula_previous_code",
                "version": "formula_version",
                "dilution": "formula_dilution",
                "category": "formula_category",
                "spicy": "formula_spicy",
                "water_treatment": "formula_water_treatment",
                "water_treatment_en": "formula_water_treatment_en",
                "sanitizing_category": "formula_sanitizing_category",
                "sanitizing_category_en": "formula_sanitizing_category_en",
                "max_sanitation_frenquency": "formula_max_sanitation_frenquency",
                "max_sanitation_frenquency_en": "formula_max_sanitation_frenquency_en",
                "inactivity_time": "formula_inactivity_time",
                "inactivity_time_en": "formula_inactivity_time_en",
                "agitation": "formula_agitation",
                "agitation_en": "formula_agitation_en",
                "instructions": "formula_instructions",
                "instructions_en": "formula_instructions_en",
                "due_date": "formula_due_date",
                "status_id": "formula_status_id",
                "status_name": "formula_status_name",
                "status_name_en": "formula_status_name_en",
            },
            inplace=True,
        )

        # Columnas de product a mergear en el dataframe
        product_formula = product[[
            "product_id",
            "brand_id",
            "brand_name",
            "flavor_id",
            "flavor_name",
            "flavor_name_en",
            "product_category_id",
            "product_category_code",
            "product_category_name",
            "product_category_name_en",
        ]]

        # Merge de los dataframes para obtener la tabla product_formula
        formula_product = pd.merge(
            formula,
            product_formula,
            how="left",
            left_on="product_id",
            right_on="product_id",
        )

    # Eliminación de cualquier valor nulo en string
    formula_product = formula_product.replace("nan", None)
    formula_product = formula_product.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(formula_product, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    print("error", e)
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/ryd/formula_control/formula_control

# Tabla y path de la misma
tabla = "formula_control"
output_path = "/ryd/tech/ryd/formula_control/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (formula_control.empty):

        # Dataframe de la tabla
        formula_control = pd.DataFrame(
            columns=[
                "formula_control_id",
                "formula_id",
                "formula_code",
                "formula_control_description",
                "formula_control_description_en",
                "formula_control_version",
                "formula_control_recorded_at",
                "formula_control_recorded_user_id",
                "formula_control_recorded_user_name",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas
        formula_control.rename(
            columns={
                "prod_formula_control_id": "formula_control_id",
                "prod_formula_id": "formula_id",
                "prod_formula_code": "formula_code",
                "description": "formula_control_description",
                "description_en": "formula_control_description_en",
                "version": "formula_control_version",
                "recorded_at": "formula_control_recorded_at",
                "recorded_user_id": "formula_control_recorded_user_id",
                "recorded_user_name": "formula_control_recorded_user_name",
            },
            inplace=True,
        )

    # Eliminación de cualquier valor nulo en string
    formula_control = formula_control.replace("nan", None)
    formula_control = formula_control.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(formula_control, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    print("error", e)
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/ryd/formula_process/formula_process

# Tabla y path de la misma
tabla = "formula_process"
output_path = "/ryd/tech/ryd/formula_process/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (formula_detail.empty):

        # Dataframe de la tabla
        formula_detail_section = pd.DataFrame(
            columns=[
                "formula_detail_id",
                "formula_id",
                "formula_code",
                "field_id",
                "field_name",
                "field_name_en",
                "section_id",
                "section_name",
                "section_name_en",
                "section_process_id",
                "section_process_name",
                "section_process_name_en",
                "section_parent_process_id",
                "section_parent_process_name",
                "section_parent_process_name_en",
                "formula_detail_min_value",
                "formula_detail_min_value_en",
                "formula_detail_target_value",
                "formula_detail_target_value_en"
                "formula_detail_max_value",
                "formula_detail_max_value_en",
                "formula_detail_status_id",
                "formula_detail_status_name",
                "formula_detail_status_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas de formula_detail
        formula_detail.rename(
            columns={
                "prod_formula_detail_id": "formula_detail_id",
                "prod_formula_id": "formula_id",
                "prod_formula_code": "formula_code",
                "min_value": "formula_detail_min_value",
                "min_value_en": "formula_detail_min_value_en",
                "target_value": "formula_detail_target_value",
                "target_value_en": "formula_detail_target_value_en",
                "max_value": "formula_detail_max_value",
                "max_value_en": "formula_detail_max_value_en",
                "status_id": "formula_detail_status_id",
                "status_name": "formula_detail_status_name",
                "status_name_en": "formula_detail_status_name_en",
            },
            inplace=True,
        )

        # Columnas de section a mergear en el dataframe
        section_parent = section[[
            "section_id",
            "process_id",
            "process_name",
            "process_name_en",
            "parent_process_id",
            "parent_process_name",
            "parent_process_name_en",
        ]]

        # Renombrado de las columnas de section
        section_parent.rename(
            columns={
                "process_id": "section_process_id",
                "process_name": "section_process_name",
                "process_name_en": "section_process_name_en",
                "parent_process_id": "section_parent_process_id",
                "parent_process_name": "section_parent_process_name",
                "parent_process_name_en": "section_parent_process_name_en",
            },
            inplace=True,
        )

        # Merge de los dataframes para obtener la tabla formula_detail_section
        formula_detail_section = pd.merge(
            formula_detail,
            section_parent,
            how="left",
            left_on="section_id",
            right_on="section_id",
        )

    # Eliminación de cualquier valor nulo en string
    formula_detail_section = formula_detail_section.replace("nan", None)
    formula_detail_section = formula_detail_section.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(formula_detail_section, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    print("error", e)
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/ryd/ingredient/ingredient

# Tabla y path de la misma
tabla = "ingredient"
output_path = "/ryd/tech/ryd/ingredient/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (ingredient.empty):

        # Dataframe de la tabla
        ingredient_supplier = pd.DataFrame(
            columns=[
                "ingredient_id",
                "ingredient_code",
                "ingredient_name",
                "ingredient_name_en",
                "ingredient_description",
                "ingredient_status_id",
                "ingredient_status_name",
                "ingredient_status_name_en",
                "supplier_id",
                "supplier_name",
                "supplier_name_en",
                "supplier_country_id",
                "supplier_country_name",
                "supplier_country_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas de ingredient
        ingredient.rename(
            columns={
                "code": "ingredient_code",
                "name": "ingredient_name",
                "name_en": "ingredient_name_en",
                "description": "ingredient_description",
                "status_id": "ingredient_status_id",
                "status_name": "ingredient_status_name",
                "status_name_en": "ingredient_status_name_en",
            },
            inplace=True,
        )

        # Columnas de supplier necesarias para mergear
        supplier_c = supplier[[
            "supplier_id",
            "country_id",
            "country_name",
            "country_name_en",
        ]]

        # Renombrado de las columnas de supplier_c
        supplier_c.rename(
            columns={
                "country_id": "supplier_country_id",
                "country_name": "supplier_country_name",
                "country_name_en": "supplier_country_name_en",
            },
            inplace=True,
        )

        # Merge de ingredient y supplier para obtener ingredient_supplier
        ingredient_supplier = pd.merge(
            ingredient,
            supplier_c,
            how="left",
            left_on="supplier_id",
            right_on="supplier_id",
        )

    # Eliminación de cualquier valor nulo en string
    ingredient_supplier = ingredient_supplier.replace("nan", None)
    ingredient_supplier = ingredient_supplier.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(ingredient_supplier, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    print("error", e)
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/ryd/prod_market/prod_market

# Tabla y path de la misma
tabla = "prod_market"
output_path = "/ryd/tech/ryd/prod_market/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (prod_market.empty):

        # Dataframe de la tabla
        prod_market = pd.DataFrame(
            columns=[
                "prod_market_id",
                "prod_production_id",
                "prod_production_code",
                "prod_production_name",
                "prod_production_name_en",
                "prod_production_status_id",
                "prod_production_status_name",
                "prod_production_status_name_en",
                "country_distribution_id",
                "country_distribution_name",
                "country_distribution_name_en",
                "distribution_plant_id",
                "distribution_plant_name",
                "distribution_country_name_en",
                "distribution_country_id",
                "distribution_country_name",
                "distribution_country_name_en",
                "distribution_import_code",
                "distribution_regulatory_requirement",
                "presentation_id",
                "presentation_name",
                "presentation_name_en",
                "distribution_status_id",
                "distribution_status_name",
                "distribution_status_name_en",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Renombrado de las columnas
        prod_market.rename(
            columns={
                "country_id": "distribution_country_id",
                "country_name": "distribution_country_name",
                "country_name_en": "distribution_country_name_en",
                "country_distribution_id": "prod_distribution_id",
                "import_code": "distribution_import_code",
                "regulatory_requirement": "distribution_regulatory_requirement",
                "prod_presentation_id": "presentation_id",
                "prod_presentation_name": "presentation_name",
                "prod_presentation_name_en": "presentation_name_en",
                "status_id": "distribution_status_id",
                "status_name": "distribution_status_name",
                "status_name_en": "distribution_status_name_en",
            },
            inplace=True,
        )

    # Eliminación de cualquier valor nulo en string
    prod_market = prod_market.replace("nan", None)
    prod_market = prod_market.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(prod_market, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    print("error", e)
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)


# Tabla: /ryd/tech/ryd/prod_distribution/distribution

# Tabla y path de la misma
tabla = "distribution"
output_path = "/ryd/tech/ryd/prod_distribution/"

# Código para subir la tabla
try:

    # Verificación de que el dataframe esté vacío
    if (prod_production.empty):

        # Dataframe de la tabla
        prod_distribution = pd.DataFrame(
            columns=[
                "prod_market_id",
                "prod_production_id",
                "presentation_id",
                "presentation_name",
                "presentation_name_en",
                "distribution_country_id",
                "distribution_country_name",
                "distribution_country_name_en",
                "distribution_import_code",
                "distributors_data",
                "distribution_regulatory_requirement",
                "distribution_status_id",
                "distribution_status_name",
                "distribution_status_name_en",
                "production_country_id",
                "production_country_name",
                "production_country_name_en",
                "production_plant_id",
                "production_plant_name",
            ],
        )

    # Caso en el que el dataframe no esté vacío
    else:

        # Columnas de prod_production necesarias para el merge
        prod_production_m = prod_production[[
            "prod_production_id",
            "country_production_id",
            "country_production_name",
            "country_production_name_en",
            "production_plant_id",
            "production_plant_name",
        ]]

        # Renombrado de las columnas para hacer el merge
        prod_production_m.rename(
            columns={
                "country_production_id": "production_country_id",
                "country_production_name": "production_country_name",
                "country_production_name_en": "production_country_name_en",
            },
            inplace=True,
        )

        # Merge de los dataframes prod_market y prod_production para obtener prod_distribution
        prod_distribution = prod_market.merge(
            prod_production_m,
            how="left",
            left_on="prod_production_id",
            right_on="prod_production_id",
        )

    # Eliminación de cualquier valor nulo en string
    prod_distribution = prod_distribution.replace("nan", None)
    prod_distribution = prod_distribution.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(prod_distribution, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    print("error", e)
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)


#					-------------------------
#					|	TABLAS NO ÚTILES	|
#					-------------------------
#
#	-> TABLA:	composition -> composition_detail unida con regulation_detail
#	-> TABLA:	formula_detail & formula section -> Se unieron para formula_process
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
#
#	-> TABLA:	presentation_distribution (presentation and distribution)

tabla = "presentation_market"
output_path = "/ryd/tech/ryd/presentation_distribution/"

# Código para subir la tabla
try:

    # Columnas de prod_distribution necesarias
    prod_distribution_p = prod_distribution[[
        "presentation_id",
        "distribution_country_id",
        "distribution_country_name",
        "distribution_country_name_en",
        "distribution_import_code",
        "distribution_regulatory_requirement",
        "distributors_data",
        "production_country_id",
        "production_country_name",
        "production_country_name_en",
        "production_plant_id",
        "production_plant_name",
    ]]

    # Merge de las tablas presentation y prod_distribution_p
    presentation_distribution = pd.merge(
        prod_distribution_p,
        presentation,
        how="left",
        left_on="presentation_id",
        right_on="presentation_id",
    )

    # Tabla presentation_distribution
    presentation_distribution = presentation_distribution[[
        "presentation_id",
        "distribution_country_id",
        "distribution_country_name",
        "distribution_country_name_en",
        "distribution_import_code",
        "distribution_regulatory_requirement",
        "distributors_data",
        "production_country_id",
        "production_country_name",
        "production_country_name_en",
        "production_plant_id",
        "production_plant_name",
        "presentation_sku",
        "presentation_bar_code",
        "presentation_name",
        "presentation_name_en",
        "presentation_type_id",
        "presentation_type_name",
        "presentation_type_name_en",
        "presentation_comment",
        "package_id",
        "package_name",
        "package_name_en",
        "package_type_id",
        "package_type_name",
        "package_type_name_en",
        "package_supplier_id",
        "package_supplier_name",
        "formula_id",
        "formula_code",
        "product_id",
        "product_name",
        "product_name_en",
        "presentation_status_id",
        "presentation_status_name",
        "presentation_status_name_en",
    ]]

    # Eliminación de cualquier valor nulo en string
    presentation_distribution = presentation_distribution.replace("nan", None)
    presentation_distribution = presentation_distribution.replace("None", None)

    # Subida del dataframe en formato parquet
    azureConnection.upload_dataframe(presentation_distribution, output_path + tabla, zona_procesados)

# Manejo de errores en la subida de la tabla
except Exception as e:
    print("error", e)
    GLOBALLOG.error(msg=f"Error trying to process: {tabla}", optExcInfo=True)

# COMMAND ----------

GLOBALLOG.info(
    msg="Fin de procesamiento para R&D",
    ignore=False,
    zonaDestino="zona-procesados",
    origen="zona-crudos",
)
