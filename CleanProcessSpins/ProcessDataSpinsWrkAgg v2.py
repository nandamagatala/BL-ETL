# Databricks notebook source
# Modo de ambiente de ejecución del flujo
ENV_MODE = dbutils.widgets.get("ENV_MODE")

# COMMAND ----------

# Credenciales para instalar Library Tools
token = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-TOKEN")
repo = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-REPO")
branch = dbutils.secrets.get(scope=ENV_MODE, key="LIBRARY-TOOLS-BRANCH")

# COMMAND ----------

# Instalación de librerías necesarias para la ejecución del flujo
%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install azure-storage-file-datalake
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

# Proceso para importar librerías de Python
import os
import sys
from datetime import datetime
from typing import Dict, Any, Optional

# COMMAND ----------

# Proceso para importar funciones de Spark
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit, year, to_date, when, max
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, DateType, LongType

# COMMAND ----------

# Proceso para importar librerías de Azure
from azure.storage.blob import BlobServiceClient

# COMMAND ----------

# Proceso para importar librerías personales
from librarytools import GlobalLog
from clean_process import CleanProcess

# COMMAND ----------

new_column_names = [
    'level_3',
    'geography_level',
    'geography',
    'time_frame',
    'latest_week',
    'reporting_level',
    'department',
    'category',
    'subcategory',
    'brand',
    'upc',
    'product_description',
    'pack_count',
    'company',
    'positioning_group',
    'brand_position',
    'unit_of_measure',
    'product_type',
    'size',
    'form',
    'functional_ingredient',
    'health_focus',
    'labeled_organic',
    'labeled_gluten_free',
    'flavor',
    'storage',
    'packaging',
    'dollars',
    'yago_dollars',
    'pp_dollars',
    'units',
    'yago_units',
    'pp_units',
    'eq_units',
    'yago_eq_units',
    'pp_eq_units',
    'pct_acv_avg',
    'yago_pct_acv_avg',
    'pp_pct_acv_avg',
    'pct_acv_max',
    'yago_pct_acv_max',
    'pp_pct_acv_max',
    'tdp',
    'yago_tdp',
    'pp_tdp',
    'average_items_carried',
    'yago_average_items_carried',
    'pp_average_items_carried',
    'weeks_selling',
    'yago_weeks_selling',
    'pp_weeks_selling',
    'weighted_weeks',
    'yago_weighted_weeks',
    'pp_weighted_weeks',
    'first_week_sold',
    'dollars_promo_any',
    'yago_dollars_promo_any',
    'pp_dollars_promo_any',
    'dollars_promo_no',
    'yago_dollars_promo_no',
    'pp_dollars_promo_no',
    'units_promo_any',
    'yago_units_promo_any',
    'pp_units_promo_any',
    'units_promo_no',
    'yago_units_promo_no',
    'pp_units_promo_no',
    'pct_acv_promo_any',
    'yago_pct_acv_promo_any',
    'pp_pct_acv_promo_any',
    'pct_acv_promo_no',
    'yago_pct_acv_promo_no',
    'pp_pct_acv_promo_no',
    'pct_acv_max_promo_any',
    'yago_pct_acv_max_promo_any',
    'pp_pct_acv_max_promo_any',
    'pct_acv_max_promo_no',
    'yago_pct_acv_max_promo_no',
    'pp_pct_acv_max_promo_no',
    'tdp_promo_any',
    'yago_tdp_promo_any',
    'pp_tdp_promo_any',
    'weighted_weeks_promo_any',
    'yago_weighted_weeks_promo_any',
    'pp_weighted_weeks_promo_any',
    'weighted_weeks_promo_no',
    'yago_weighted_weeks_promo_no',
    'pp_weighted_weeks_promo_no',
    'dollars_base',
    'yago_dollars_base',
    'pp_dollars_base',
    'units_base',
    'yago_units_base',
    'pp_units_base',
    'dollars_incremental',
    'yago_dollars_incremental',
    'pp_dollars_incremental',
    'units_incremental',
    'yago_units_incremental',
    'pp_units_incremental',
    'number_of_stores',
    'yago_number_of_stores',
    'pp_number_of_stores',
    'number_of_stores_selling',
    'yago_number_of_stores_selling',
    'pp_number_of_stores_selling',
    'average_weekly_dollars_per_store_selling',
    'yago_average_weekly_dollars_per_store_selling',
    'pp_average_weekly_dollars_per_store_selling',
    'average_weekly_units_per_store_selling',
    'yago_average_weekly_units_per_store_selling',
    'pp_average_weekly_units_per_store_selling',
    'dollars_disp_only',
    'yago_dollars_disp_only',
    'pp_dollars_disp_only',
    'dollars_feat_only',
    'yago_dollars_feat_only',
    'pp_dollars_feat_only',
    'dollars_feat_disp',
    'yago_dollars_feat_disp',
    'pp_dollars_feat_disp',
    'dollars_tpr_only',
    'yago_dollars_tpr_only',
    'pp_dollars_tpr_only',
    'units_disp_only',
    'yago_units_disp_only',
    'pp_units_disp_only',
    'units_feat_only',
    'yago_units_feat_only',
    'pp_units_feat_only',
    'units_feat_disp',
    'yago_units_feat_disp',
    'pp_units_feat_disp',
    'units_tpr_only',
    'yago_units_tpr_only',
    'pp_units_tpr_only',
    'pct_acv_disp_only',
    'yago_pct_acv_disp_only',
    'pp_pct_acv_disp_only',
    'pct_acv_feat_only',
    'yago_pct_acv_feat_only',
    'pp_pct_acv_feat_only',
    'pct_acv_feat_disp',
    'yago_pct_acv_feat_disp',
    'pp_pct_acv_feat_disp',
    'pct_acv_tpr_only',
    'yago_pct_acv_tpr_only',
    'pp_pct_acv_tpr_only',
    'pct_acv_max_disp_any',
    'yago_pct_acv_max_disp_any',
    'pp_pct_acv_max_disp_any',
    'pct_acv_max_feat_any',
    'yago_pct_acv_max_feat_any',
    'pp_pct_acv_max_feat_any',
    'pct_acv_max_disp_only',
    'yago_pct_acv_max_disp_only',
    'pp_pct_acv_max_disp_only',
    'pct_acv_max_feat_only',
    'yago_pct_acv_max_feat_only',
    'pp_pct_acv_max_feat_only',
    'pct_acv_max_feat_disp',
    'yago_pct_acv_max_feat_disp',
    'pp_pct_acv_max_feat_disp',
    'pct_acv_max_tpr_only',
    'yago_pct_acv_max_tpr_only',
    'pp_pct_acv_max_tpr_only',
    'tdp_disp_only',
    'yago_tdp_disp_only',
    'pp_tdp_disp_only',
    'tdp_feat_disp',
    'yago_tdp_feat_disp',
    'pp_tdp_feat_disp',
    'tdp_feat_only',
    'yago_tdp_feat_only',
    'pp_tdp_feat_only',
    'tdp_tpr_only',
    'yago_tdp_tpr_only',
    'pp_tdp_tpr_only',
    'weighted_weeks_disp_only',
    'yago_weighted_weeks_disp_only',
    'pp_weighted_weeks_disp_only',
    'weighted_weeks_feat_disp',
    'yago_weighted_weeks_feat_disp',
    'pp_weighted_weeks_feat_disp',
    'weighted_weeks_feat_only',
    'yago_weighted_weeks_feat_only',
    'pp_weighted_weeks_feat_only',
    'weighted_weeks_tpr_only',
    'yago_weighted_weeks_tpr_only',
    'pp_weighted_weeks_tpr_only',
    'dollars_base_promo_any',
    'yago_dollars_base_promo_any',
    'pp_dollars_base_promo_any',
    'units_base_promo_any',
    'yago_units_base_promo_any',
    'pp_units_base_promo_any',
    'dollars_base_disp_only',
    'yago_dollars_base_disp_only',
    'pp_dollars_base_disp_only',
    'dollars_base_feat_only',
    'yago_dollars_base_feat_only',
    'pp_dollars_base_feat_only',
    'dollars_base_feat_disp',
    'yago_dollars_base_feat_disp',
    'pp_dollars_base_feat_disp',
    'dollars_base_tpr_only',
    'yago_dollars_base_tpr_only',
    'pp_dollars_base_tpr_only',
    'units_base_disp_only',
    'yago_units_base_disp_only',
    'pp_units_base_disp_only',
    'units_base_feat_only',
    'yago_units_base_feat_only',
    'pp_units_base_feat_only',
    'units_base_feat_disp',
    'yago_units_base_feat_disp',
    'pp_units_base_feat_disp',
    'units_base_tpr_only',
    'yago_units_base_tpr_only',
    'pp_units_base_tpr_only',
    'dollars_incremental_disp_only',
    'yago_dollars_incremental_disp_only',
    'pp_dollars_incremental_disp_only',
    'dollars_incremental_feat_only',
    'yago_dollars_incremental_feat_only',
    'pp_dollars_incremental_feat_only',
    'dollars_incremental_feat_and_disp',
    'yago_dollars_incremental_feat_and_disp',
    'pp_dollars_incremental_feat_and_disp',
    'dollars_incremental_tpr_only',
    'yago_dollars_incremental_tpr_only',
    'pp_dollars_incremental_tpr_only',
    'units_incremental_disp_only',
    'yago_units_incremental_disp_only',
    'pp_units_incremental_disp_only',
    'units_incremental_feat_only',
    'yago_units_incremental_feat_only',
    'pp_units_incremental_feat_only',
    'units_incremental_feat_and_disp',
    'yago_units_incremental_feat_and_disp',
    'pp_units_incremental_feat_and_disp',
    'units_incremental_tpr_only',
    'yago_units_incremental_tpr_only',
    'pp_units_incremental_tpr_only',
    'household',
    'yago_household',
    'pp_household',
    'population',
    'yago_population',
    'pp_population'
]

# COMMAND ----------

schema = StructType([
    StructField('Channel/Outlet', StringType(), True),
    StructField('Geography Level', StringType(), True),
    StructField('Geography', StringType(), True),
    StructField('Time Period', StringType(), True),
    StructField('Time Period End Date', DateType(), True),
    StructField('Product Universe', StringType(), True),
    StructField('Product Level', StringType(), True),
    StructField('Department', StringType(), True),
    StructField('Category', StringType(), True),
    StructField('Subcategory', StringType(), True),
    StructField('Brand', StringType(), True),
    StructField('UPC', StringType(), True),
    StructField('Description', StringType(), True),
    StructField('PACK COUNT', IntegerType(), True),
    StructField('COMPANY', StringType(), True),
    StructField('POSITIONING GROUP', StringType(), True),
    StructField('BRAND POSITION', StringType(), True),
    StructField('UNIT OF MEASURE', StringType(), True),
    StructField('PRODUCT TYPE', StringType(), True),
    StructField('SIZE', FloatType(), True),
    StructField('FORM', StringType(), True),
    StructField('FUNCTIONAL INGREDIENT', StringType(), True),
    StructField('HEALTH FOCUS', StringType(), True),
    StructField('LABELED ORGANIC', StringType(), True),
    StructField('LABELED GLUTEN FREE', StringType(), True),
    StructField('FLAVOR', StringType(), True),
    StructField('STORAGE', StringType(), True),
    StructField('PACKAGING TYPE - PRIMARY', StringType(), True),
    StructField('Dollars', FloatType(), True),
    StructField('Dollars, Yago', FloatType(), True),
    StructField('Dollars, PP', FloatType(), True),
    StructField('Units', FloatType(), True),
    StructField('Units, Yago', FloatType(), True),
    StructField('Units, PP', FloatType(), True),
    StructField('EQ Units', FloatType(), True),
    StructField('EQ Units, Yago', FloatType(), True),
    StructField('EQ Units, PP', FloatType(), True),
    StructField('Avg % ACV', FloatType(), True),
    StructField('Avg % ACV, Yago', FloatType(), True),
    StructField('Avg % ACV, PP', FloatType(), True),
    StructField('Max % ACV', FloatType(), True),
    StructField('Max % ACV, Yago', FloatType(), True),
    StructField('Max % ACV, PP', FloatType(), True),
    StructField('TDP', FloatType(), True),
    StructField('TDP, Yago', FloatType(), True),
    StructField('TDP, PP', FloatType(), True),
    StructField('Average Items Selling', FloatType(), True),
    StructField('Average Items Selling, Yago', FloatType(), True),
    StructField('Average Items Selling, PP', FloatType(), True),
    StructField('Number of Weeks Selling', FloatType(), True),
    StructField('Number of Weeks Selling, Yago', FloatType(), True),
    StructField('Number of Weeks Selling, PP', FloatType(), True),
    StructField('Weight Weeks', FloatType(), True),
    StructField('Weight Weeks, Yago', FloatType(), True),
    StructField('Weight Weeks, PP', FloatType(), True),
    StructField('First Week Selling', DateType(), True),
    StructField('Dollars, Promo', FloatType(), True),
    StructField('Dollars, Promo, Yago', FloatType(), True),
    StructField('Dollars, Promo, PP', FloatType(), True),
    StructField('Dollars, Non-Promo', FloatType(), True),
    StructField('Dollars, Non-Promo, Yago', FloatType(), True),
    StructField('Dollars, Non-Promo, PP', FloatType(), True),
    StructField('Units, Promo', FloatType(), True),
    StructField('Units, Promo, Yago', FloatType(), True),
    StructField('Units, Promo, PP', FloatType(), True),
    StructField('Units, Non-Promo', FloatType(), True),
    StructField('Units, Non-Promo, Yago', FloatType(), True),
    StructField('Units, Non-Promo, PP', FloatType(), True),
    StructField('Avg % ACV, Any Promo', FloatType(), True),
    StructField('Avg % ACV, Any Promo, Yago', FloatType(), True),
    StructField('Avg % ACV, Any Promo, PP', FloatType(), True),
    StructField('Avg % ACV, Non-Promo', FloatType(), True),
    StructField('Avg % ACV, Non-Promo, Yago', FloatType(), True),
    StructField('Avg % ACV, Non-Promo, PP', FloatType(), True),
    StructField('Max % ACV, Any Promo', FloatType(), True),
    StructField('Max % ACV, Any Promo, Yago', FloatType(), True),
    StructField('Max % ACV, Any Promo, PP', FloatType(), True),
    StructField('Max % ACV, Non-Promo', FloatType(), True),
    StructField('Max % ACV, Non-Promo, Yago', FloatType(), True),
    StructField('Max % ACV, Non-Promo, PP', FloatType(), True),
    StructField('TDP, Any Promo', FloatType(), True),
    StructField('TDP, Any Promo, Yago', FloatType(), True),
    StructField('TDP, Any Promo, PP', FloatType(), True),
    StructField('Weight Weeks, Any Promo', FloatType(), True),
    StructField('Weight Weeks, Any Promo, Yago', FloatType(), True),
    StructField('Weight Weeks, Any Promo, PP', FloatType(), True),
    StructField('Weight Weeks, Non-Promo', FloatType(), True),
    StructField('Weight Weeks, Non-Promo, Yago', FloatType(), True),
    StructField('Weight Weeks, Non-Promo, PP', FloatType(), True),
    StructField('Base Dollars', FloatType(), True),
    StructField('Base Dollars, Yago', FloatType(), True),
    StructField('Base Dollars, PP', FloatType(), True),
    StructField('Base Units', FloatType(), True),
    StructField('Base Units, Yago', FloatType(), True),
    StructField('Base Units, PP', FloatType(), True),
    StructField('Incr Dollars', FloatType(), True),
    StructField('Incr Dollars, Yago', FloatType(), True),
    StructField('Incr Dollars, PP', FloatType(), True),
    StructField('Incr Units', FloatType(), True),
    StructField('Incr Units, Yago', FloatType(), True),
    StructField('Incr Units, PP', FloatType(), True),
    StructField('# of Stores', FloatType(), True),
    StructField('# of Stores, Yago', FloatType(), True),
    StructField('# of Stores, PP', FloatType(), True),
    StructField('# of Stores Selling', FloatType(), True),
    StructField('# of Stores Selling, Yago', FloatType(), True),
    StructField('# of Stores Selling, PP', FloatType(), True),
    StructField('Average Weekly Dollars per Store Selling', FloatType(), True),
    StructField('Average Weekly Dollars per Store Selling, Yago', FloatType(), True),
    StructField('Average Weekly Dollars per Store Selling, PP', FloatType(), True),
    StructField('Average Weekly Units per Store Selling', FloatType(), True),
    StructField('Average Weekly Units per Store Selling, Yago', FloatType(), True),
    StructField('Average Weekly Units per Store Selling, PP', FloatType(), True),
    StructField('Dollars, Display Only', FloatType(), True),
    StructField('Dollars, Display Only, Yago', FloatType(), True),
    StructField('Dollars, Display Only, PP', FloatType(), True),
    StructField('Dollars, Feature Only', FloatType(), True),
    StructField('Dollars, Feature Only, Yago', FloatType(), True),
    StructField('Dollars, Feature Only, PP', FloatType(), True),
    StructField('Dollars, Feature & Display', FloatType(), True),
    StructField('Dollars, Feature & Display, Yago', FloatType(), True),
    StructField('Dollars, Feature & Display, PP', FloatType(), True),
    StructField('Dollars, TPR', FloatType(), True),
    StructField('Dollars, TPR, Yago', FloatType(), True),
    StructField('Dollars, TPR, PP', FloatType(), True),
    StructField('Units, Display Only', FloatType(), True),
    StructField('Units, Display Only, Yago', FloatType(), True),
    StructField('Units, Display Only, PP', FloatType(), True),
    StructField('Units, Feature Only', FloatType(), True),
    StructField('Units, Feature Only, Yago', FloatType(), True),
    StructField('Units, Feature Only, PP', FloatType(), True),
    StructField('Units, Feature & Display', FloatType(), True),
    StructField('Units, Feature & Display, Yago', FloatType(), True),
    StructField('Units, Feature & Display, PP', FloatType(), True),
    StructField('Units, TPR', FloatType(), True),
    StructField('Units, TPR, Yago', FloatType(), True),
    StructField('Units, TPR, PP', FloatType(), True),
    StructField('Avg % ACV, Display Only', FloatType(), True),
    StructField('Avg % ACV, Display Only, Yago', FloatType(), True),
    StructField('Avg % ACV, Display Only, PP', FloatType(), True),
    StructField('Avg % ACV, Feature Only', FloatType(), True),
    StructField('Avg % ACV, Feature Only, Yago', FloatType(), True),
    StructField('Avg % ACV, Feature Only, PP', FloatType(), True),
    StructField('Avg % ACV, Feature & Display', FloatType(), True),
    StructField('Avg % ACV, Feature & Display, Yago', FloatType(), True),
    StructField('Avg % ACV, Feature & Display, PP', FloatType(), True),
    StructField('Avg % ACV, TPR', FloatType(), True),
    StructField('Avg % ACV, TPR, Yago', FloatType(), True),
    StructField('Avg % ACV, TPR, PP', FloatType(), True),
    StructField('Max % ACV, Any Display', FloatType(), True),
    StructField('Max % ACV, Any Display, Yago', FloatType(), True),
    StructField('Max % ACV, Any Display, PP', FloatType(), True),
    StructField('Max % ACV, Any Feature', FloatType(), True),
    StructField('Max % ACV, Any Feature, Yago', FloatType(), True),
    StructField('Max % ACV, Any Feature, PP', FloatType(), True),
    StructField('Max % ACV, Display Only', FloatType(), True),
    StructField('Max % ACV, Display Only, Yago', FloatType(), True),
    StructField('Max % ACV, Display Only, PP', FloatType(), True),
    StructField('Max % ACV, Feature Only', FloatType(), True),
    StructField('Max % ACV, Feature Only, Yago', FloatType(), True),
    StructField('Max % ACV, Feature Only, PP', FloatType(), True),
    StructField('Max % ACV, Feature & Display', FloatType(), True),
    StructField('Max % ACV, Feature & Display, Yago', FloatType(), True),
    StructField('Max % ACV, Feature & Display, PP', FloatType(), True),
    StructField('Max % ACV, TPR', FloatType(), True),
    StructField('Max % ACV, TPR, Yago', FloatType(), True),
    StructField('Max % ACV, TPR, PP', FloatType(), True),
    StructField('TDP, Display Only', FloatType(), True),
    StructField('TDP, Display Only, Yago', FloatType(), True),
    StructField('TDP, Display Only, PP', FloatType(), True),
    StructField('TDP, Feature & Display', FloatType(), True),
    StructField('TDP, Feature & Display, Yago', FloatType(), True),
    StructField('TDP, Feature & Display, PP', FloatType(), True),
    StructField('TDP, Feature Only', FloatType(), True),
    StructField('TDP, Feature Only, Yago', FloatType(), True),
    StructField('TDP, Feature Only, PP', FloatType(), True),
    StructField('TDP, TPR', FloatType(), True),
    StructField('TDP, TPR, Yago', FloatType(), True),
    StructField('TDP, TPR, PP', FloatType(), True),
    StructField('Weight Weeks, Display Only', FloatType(), True),
    StructField('Weight Weeks, Display Only, Yago', FloatType(), True),
    StructField('Weight Weeks, Display Only, PP', FloatType(), True),
    StructField('Weight Weeks, Feature & Display', FloatType(), True),
    StructField('Weight Weeks, Feature & Display, Yago', FloatType(), True),
    StructField('Weight Weeks, Feature & Display, PP', FloatType(), True),
    StructField('Weight Weeks, Feature Only', FloatType(), True),
    StructField('Weight Weeks, Feature Only, Yago', FloatType(), True),
    StructField('Weight Weeks, Feature Only, PP', FloatType(), True),
    StructField('Weight Weeks, TPR', FloatType(), True),
    StructField('Weight Weeks, TPR, Yago', FloatType(), True),
    StructField('Weight Weeks, TPR, PP', FloatType(), True),
    StructField('Base Dollars, Promo', FloatType(), True),
    StructField('Base Dollars, Promo, Yago', FloatType(), True),
    StructField('Base Dollars, Promo, PP', FloatType(), True),
    StructField('Base Units, Promo', FloatType(), True),
    StructField('Base Units, Promo, Yago', FloatType(), True),
    StructField('Base Units, Promo, PP', FloatType(), True),
    StructField('Base Dollars, Display Only', FloatType(), True),
    StructField('Base Dollars, Display Only, Yago', FloatType(), True),
    StructField('Base Dollars, Display Only, PP', FloatType(), True),
    StructField('Base Dollars, Feature Only', FloatType(), True),
    StructField('Base Dollars, Feature Only, Yago', FloatType(), True),
    StructField('Base Dollars, Feature Only, PP', FloatType(), True),
    StructField('Base Dollars, Feature & Display', FloatType(), True),
    StructField('Base Dollars, Feature & Display, Yago', FloatType(), True),
    StructField('Base Dollars, Feature & Display, PP', FloatType(), True),
    StructField('Base Dollars, TPR', FloatType(), True),
    StructField('Base Dollars, TPR, Yago', FloatType(), True),
    StructField('Base Dollars, TPR, PP', FloatType(), True),
    StructField('Base Units, Display Only', FloatType(), True),
    StructField('Base Units, Display Only, Yago', FloatType(), True),
    StructField('Base Units, Display Only, PP', FloatType(), True),
    StructField('Base Units, Feature Only', FloatType(), True),
    StructField('Base Units, Feature Only, Yago', FloatType(), True),
    StructField('Base Units, Feature Only, PP', FloatType(), True),
    StructField('Base Units, Feature & Display', FloatType(), True),
    StructField('Base Units, Feature & Display, Yago', FloatType(), True),
    StructField('Base Units, Feature & Display, PP', FloatType(), True),
    StructField('Base Units, TPR', FloatType(), True),
    StructField('Base Units, TPR, Yago', FloatType(), True),
    StructField('Base Units, TPR, PP', FloatType(), True),
    StructField('Incr Dollars, Display Only', FloatType(), True),
    StructField('Incr Dollars, Display Only, Yago', FloatType(), True),
    StructField('Incr Dollars, Display Only, PP', FloatType(), True),
    StructField('Incr Dollars, Feature Only', FloatType(), True),
    StructField('Incr Dollars, Feature Only, Yago', FloatType(), True),
    StructField('Incr Dollars, Feature Only, PP', FloatType(), True),
    StructField('Incr Dollars, Feature & Display', FloatType(), True),
    StructField('Incr Dollars, Feature & Display, Yago', FloatType(), True),
    StructField('Incr Dollars, Feature & Display, PP', FloatType(), True),
    StructField('Incr Dollars, TPR', FloatType(), True),
    StructField('Incr Dollars, TPR, Yago', FloatType(), True),
    StructField('Incr Dollars, TPR, PP', FloatType(), True),
    StructField('Incr Units, Display Only', FloatType(), True),
    StructField('Incr Units, Display Only, Yago', FloatType(), True),
    StructField('Incr Units, Display Only, PP', FloatType(), True),
    StructField('Incr Units, Feature Only', FloatType(), True),
    StructField('Incr Units, Feature Only, Yago', FloatType(), True),
    StructField('Incr Units, Feature Only, PP', FloatType(), True),
    StructField('Incr Units, Feature & Display', FloatType(), True),
    StructField('Incr Units, Feature & Display, Yago', FloatType(), True),
    StructField('Incr Units, Feature & Display, PP', FloatType(), True),
    StructField('Incr Units, TPR', FloatType(), True),
    StructField('Incr Units, TPR, Yago', FloatType(), True),
    StructField('Incr Units, TPR, PP', FloatType(), True),
    StructField('Household', FloatType(), True),
    StructField('Household, Yago', FloatType(), True),
    StructField('Household, PP', FloatType(), True),
    StructField('Population', FloatType(), True),
    StructField('Population, Yago', FloatType(), True),
    StructField('Population, PP', FloatType(), True)
])

# COMMAND ----------

# Path a utilizar para la extracción de zona de crudos
path = os.environ.get("BLOB_BASE_SPINS_WRK_AGG")
path = "spins/SPINS_WRK_AGG/"

# COMMAND ----------

# Variables de entorno necesarias para la limpieza de archivos
dl_connection = dbutils.secrets.get(scope=ENV_MODE, key="DLBELIVDATA-CONNECTION")
in_container = os.environ.get("CRUDOS_CONTAINER_NAME")
out_container = os.environ.get("PROCESADOS_CONTAINER_NAME")
log_container = os.environ.get("LOG_CONTAINER")
log_file = os.environ.get("LOG_FILE")

# COMMAND ----------

# Fecha de hoy en formato de string
actual_date = datetime.today().strftime("%Y/%m/%d")

# COMMAND ----------

# Instancia de GlobalLog para escribir logs de la ejecución del flujo
log = GlobalLog(None, "Spins Wrk Agg", dl_connection, log_container, log_file, out_container, in_container)

# COMMAND ----------

# Instancia de CleanProcess para utilizar las funciones de limpieza necesarias
clean_process = CleanProcess(dl_connection, in_container, out_container, actual_date, log)

# COMMAND ----------

# Log del Inicio de Procesamiento Spins Wrk Agg
log.info("Inicio de Procesamiento Spins Wrk Agg", ignore=False)

# COMMAND ----------

# Configuración de Spark para realizar el proceso
clean_process.configureSpark(spark)

# COMMAND ----------

# Extracción de nuevos archivos de Spins
df = clean_process.extractFiles(
    path,
    "csv",
    spark,
    schema,
    {
        "header": True,
        "dateFormat": "M/d/y",
    }
)

# COMMAND ----------

# Verificación de la existencia de datos nuevos
if (df):

    # Se eliminan las columnas "Product Universe"
    df = df.drop("Product Universe")

    # Se cambian los nombres de todas las columnas
    df = clean_process.dfChangeColumnNames(df, new_column_names)

    # Se agregan las columnas calculadas (data_source, product_universe)
    df = df.select(
        lit("SPINS").alias("data_source"),
        when(df.positioning_group == "NATURAL POSITIONING GROUP", "NPI")
        .when(df.positioning_group == "SPECIALTY & WELLNESS POSITIONING GROUP", "HWI")
        .otherwise("TPL").alias("product_universe"),
        *[c for c in df.columns]
    )

    # Agregación de la columna latest_week
    df = clean_process.dfAddRequiredColumns(df, "latest_week")

    # Lectura de la última fecha almacenada por Spins
    with open("last-date.txt", "r") as file:
        last_date = str(file.read())

    # Datos y columnas para un dataframe temporal para obtener la última fecha registrada
    data = [(last_date,)]
    columns = ["date_string"]

    # Dataframe temporal para obtener la última fecha registrada
    temp_df = spark.createDataFrame(data, columns)
    temp_df = temp_df.withColumn("date", to_date(temp_df["date_string"], "yyyy-MM-dd"))

    # Data recolectada del dataframe temporal
    collected_data = temp_df.collect()

    # Accede al valor de la columna 'date' en la primera fila
    last_date = collected_data[0]["date"]

    # Fecha máxima obtenida del dataframe
    max_period_ending = df.agg(max("latest_week").alias("max_period_ending")).collect()[0]["max_period_ending"]

    # Si se encuentran fechas nuevas
    if (max_period_ending >= last_date):

        # Escritura de la nueva fecha registrada
        with open("last-date.txt", "w") as file:
            file.write(str(max_period_ending))

        # Almacenamiento del nuevo archivo
        clean_process.saveFile(df, path)
        print("Se guarda un nuevo dataset con fecha", max_period_ending)

    # Caso en el que no se encuentren registros nuevos
    else:
        print("No se encontraron registros nuevos")

# Caso en el que no hayan archivos nuevos
else:
    msg = f"No hay ningún archivo en {in_container} para guardar en {out_container}"
    print(msg)
    log.info(msg, ignore=False)

# COMMAND ----------

# Log del Fin de Procesamiento Spins Wrk Agg
log.info("Fin de Procesamiento Spins Wrk Agg", ignore=False)
