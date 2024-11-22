# Databricks notebook source
token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install pandas
%pip install azure-storage-blob
%pip install openpyxl
%pip install pyarrow
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

# COMMAND ----------

import pandas as pd
import io
import os
import re
import sys
import time
import logging
import fsspec

from librarytools import GlobalLog
from datetime import date, datetime
from azure.storage.blob import BlobClient, BlobServiceClient,ContainerClient
from pyspark.sql.functions import col, regexp_replace, lit, to_date
from pyspark.sql.types import LongType

# COMMAND ----------

client_columns = ['KUNNR', 'LAND1', 'NAME1', 'NAME2', 'ORT01', 'PSTLZ', 'REGIO', 'SORTL', 'STRAS', 'TELF1', 'TELFX', 'XCPDK', 'ADRNR', 'MCOD1', 'MCOD2', 'MCOD3', 'ANRED', 'AUFSD', 'BAHNE', 'BAHNS', 'BBBNR', 'BBSNR', 'BEGRU', 'BRSCH', 'BUBKZ', 'DATLT', 'ERDAT', 'ERNAM', 'EXABL', 'FAKSD', 'FISKN', 'KNAZK', 'KNRZA', 'KONZS', 'KTOKD', 'KUKLA', 'LIFNR', 'LIFSD', 'LOCCO', 'LOEVM', 'NAME3', 'NAME4', 'NIELS', 'ORT02', 'PFACH', 'PSTL2', 'COUNC', 'CITYC', 'RPMKR', 'SPERR', 'SPRAS', 'STCD1', 'STCD2', 'STKZA', 'STKZU', 'TELBX', 'TELF2', 'TELTX', 'TELX1', 'LZONE', 'XZEMP', 'VBUND', 'STCEG', 'DEAR1', 'DEAR2', 'DEAR3', 'DEAR4', 'DEAR5', 'GFORM', 'BRAN1', 'BRAN2', 'BRAN3', 'BRAN4', 'BRAN5', 'EKONT', 'UMSAT', 'UMJAH', 'UWAER', 'JMZAH', 'JMJAH', 'KATR1', 'KATR2', 'KATR3', 'KATR4', 'KATR5', 'KATR6', 'KATR7', 'KATR8', 'KATR9', 'KATR10', 'STKZN', 'UMSA1', 'TXJCD', 'PERIV', 'ABRVW', 'INSPBYDEBI', 'INSPATDEBI', 'KTOCD', 'PFORT', 'WERKS', 'DTAMS', 'DTAWS', 'DUEFL', 'HZUOR', 'SPERZ', 'ETIKG', 'CIVVE', 'MILVE', 'KDKG1', 'KDKG2', 'KDKG3', 'KDKG4', 'KDKG5', 'XKNZA', 'FITYP', 'STCDT', 'STCD3', 'STCD4', 'XICMS', 'XXIPI', 'XSUBT', 'CFOPC', 'TXLW1', 'TXLW2', 'CCC01', 'CCC02', 'CCC03', 'CCC04', 'CASSD', 'KNURL', 'DEAR6']

kna1_columns = ['MANDT','KUNNR','STCD5', 'J_1KFREPRE', 'J_1KFTBUS', 'J_1KFTIND', 'CONFS', 'UPDAT', 'UPTIM', 'NODEL', 'CVP_XBLCK', 'SUFRAMA', 'RG', 'EXP', 'UF', 'RGDATE', 'RIC', 'RNE', 'RNEDATE', 'CNAE', 'LEGALNAT', 'CRTN', 'ICMSTAXPAY', 'INDTYP', 'TDT', 'COMSIZE', 'DECREGPC', '/VSO/R_PALHGT', '/VSO/R_PAL_UL', '/VSO/R_PK_MAT', '/VSO/R_MATPAL', '/VSO/R_I_NO_LYR', '/VSO/R_ONE_MAT', '/VSO/R_ONE_SORT', '/VSO/R_ULD_SIDE', '/VSO/R_LOAD_PREF', '/VSO/R_DPOINT', 'ALC', 'PMT_OFFICE', 'FEE_SCHEDULE', 'DUNS', 'DUNS4', 'PSOFG', 'PSOIS', 'PSON1', 'PSON2', 'PSON3', 'PSOVN', 'PSOTL', 'PSOHS', 'PSOST', 'PSOO1', 'PSOO2', 'PSOO3', 'PSOO4', 'PSOO5', 'CALIMENTOS', 'TMBEBIDAS', 'TMALIMENTOS', 'TMOTROS', 'PEQUIP']

# COMMAND ----------

new_columns =[
    ["MANDT","mandante"],
    ["KUNNR","client_code"],
    ["LAND1","country_key"],
    ["NAME1","client_name_1"],
    ["NAME2","client_name_2"],
    ["ORT01","population"],
    ["PSTLZ","postal_code"],
    ["REGIO","region"],
    ["SORTL","classification_field"],
    ["STRAS","street_and_number"],
    ["TELF1","first_phone_number"],
    ["TELFX","fax_number"],
    ["XCPDK","pro_diverse_account_cpd"],
    ["ADRNR","address"],
    ["MCOD1","search_criteria_to_use_matchcode_1"],
    ["MCOD2","search_criteria_to_use_matchcode_2"],
    ["MCOD3","search_criteria_to_use_matchcode_3"],
    ["ANRED","treatment"],
    ["AUFSD","central_order_blocking_for_customer"],
    ["BAHNE","railway_station_for_express_shipping"],
    ["BAHNS","train_station"],
    ["BBBNR","international_location_number_part_1"],
    ["BBSNR","international_location_number_part_2"],
    ["BEGRU","authorization_group"],
    ["BRSCH","industrial_branch_key"],
    ["BUBKZ","check_digit_for_international_company_number"],
    ["DATLT","data_transmission_line_number"],
    ["ERDAT","record_creation_date"],
    ["ERNAM","name_of_the_person_in_charge_who_added_the_object"],
    ["EXABL","existence_of_unloading_stations"],
    ["FAKSD","central_blocking_of_inovice_for_client"],
    ["FISKN","master_record_account_number_with_fiscal_address"],
    ["KNAZK","working_time_client_calendar"],
    ["KNRZA","alternate_payer_account_number"],
    ["KONZS","group_key"],
    ["KTOKD","debtor_account_group"],
    ["KUKLA","customer_classification"],
    ["LIFNR","vendor_or_creditor_account_number"],
    ["LIFSD","central_delivery_lock_for_customer"],
    ["LOCCO","place_coordinates"],
    ["LOEVM","master_record_central_deletion_request"],
    ["NAME3","client_name_3"],
    ["NAME4","client_name_4"],
    ["NIELS","nielsen_district"],
    ["ORT02","district"],
    ["PFACH","pulled_apart"],
    ["PSTL2","postal_code_of_the_section"],
    ["COUNC","country_code"],
    ["CITYC","municipal_code"],
    ["RPMKR","regional_market"],
    ["SPERR","central_posting_lock"],
    ["SPRAS","language_key"],
    ["STCD1","tax_identification_number_1"],
    ["STCD2","supplemental_tax_identification_number"],
    ["STKZA","collaboration_company_subject_to_equivalent_surcharge"],
    ["STKZU","subject_to_iva"],
    ["TELBX","telebox_number"],
    ["TELF2","phone_number_2"],
    ["TELTX","teletex_number"],
    ["TELX1","telex_number"],
    ["LZONE","transport_area_where_deliveries_are_made"],
    ["XZEMP","is_an_alternate_paeer_allowed_on_document"],
    ["VBUND","associated_gl_company_number"],
    ["STCEG","community_tax_identification_number"],
    ["DEAR1","competition"],
    ["DEAR2","sales_partner"],
    ["DEAR3","interested"],
    ["DEAR4","assortment_reference_customer"],
    ["DEAR5","default_applicant"],
    ["GFORM","legal_status"],
    ["BRAN1","branch_code_1"],
    ["BRAN2","branch_code_2"],
    ["BRAN3","branch_code_3"],
    ["BRAN4","branch_code_4"],
    ["BRAN5","branch_code_5"],
    ["EKONT","first_contact"],
    ["UMSAT","vol_neg_annual_1"],
    ["UMJAH","year_for_which_the_sales_volume_is_indicated"],
    ["UWAER","turnover_currency"],
    ["JMZAH","number_of_employees_year"],
    ["JMJAH","year_of_which_the_number_of_employees_has_been_indicated"],
    ["KATR1","attribute_1"],
    ["KATR2","attribute_2"],
    ["KATR3","attribute_3"],
    ["KATR4","attribute_4"],
    ["KATR5","attribute_5"],
    ["KATR6","attribute_6"],
    ["KATR7","attribute_7"],
    ["KATR8","attribute_8"],
    ["KATR9","attribute_9"],
    ["KATR10","attribute_10"],
    ["STKZN","physical_person"],
    ["UMSA1","vol_neg_annual_2"],
    ["TXJCD","tax_residence"],
    ["PERIV","exercise_variant"],
    ["ABRVW","usage_indicator"],
    ["INSPBYDEBI","inspection_by_customer"],
    ["INSPATDEBI","delivery_note_inspection_delivery_after_delivery"],
    ["KTOCD","reference_account_group_for_account"],
    ["PFORT","population_of_the_section"],
    ["WERKS","center"],
    ["DTAMS","notification_key_for_isd"],
    ["DTAWS","instruction_key_for_isd"],
    ["DUEFL","status_data_transfer_to_next_release"],
    ["HZUOR","assignment_to_hierarchy"],
    ["SPERZ","payment_block"],
    ["ETIKG","group_of_clients_centers"],
    ["CIVVE","primarily_civilian_use"],
    ["MILVE","primarily_military_use"],
    ["KDKG1","clients_condition_group_1"],
    ["KDKG2","clients_condition_group_2"],
    ["KDKG3","clients_condition_group_3"],
    ["KDKG4","clients_condition_group_4"],
    ["KDKG5","clients_condition_group_5"],
    ["XKNZA","alternative_payer_by_account_number"],
    ["FITYP","tax_class"],
    ["STCDT","tax_identification_number_type"],
    ["STCD3","tax_identification_number_3"],
    ["STCD4","tax_identification_number_4"],
    ["STCD5","tax_number_5"],
    ["XICMS","the_debtor_is_exempt_from_icms_tax"],
    ["XXIPI","the_debtor_is_exempt_from_the_ipi_tax"],
    ["XSUBT","group_of_debtors_of_the_calculation_of_the_tax_substitution"],
    ["CFOPC","cfop_category_of_the_debtor"],
    ["TXLW1","tax_law_icms"],
    ["TXLW2","tax_law_ipi"],
    ["CCC01","war_with_chemical_biological_weapons"],
    ["CCC02","non_proliferation_nuclear_technology"],
    ["CCC03","national_security_for_legal_control"],
    ["CCC04","missile_technology_for_lawful_control"],
    ["CASSD","central_contact_blocking_for_debtor"],
    ["KNURL","uniform_resource_locator"],
    ["J_1KFREPRE","representative_name"],
    ["J_1KFTBUS","type_of_operation"],
    ["J_1KFTIND","industry_type"],
    ["CONFS","change_confirmation_status"],
    ["UPDAT","date_on_which_the_changes_were_confirmed"],
    ["UPTIM","time_of_the_last_modification_confirmation"],
    ["NODEL","central_delete_lock_for_the_master_record"],
    ["DEAR6","final_consumer_indicator"],
    ["CVP_XBLCK","indicator_for_fulfilled_business_objective"],
    ["SUFRAMA","suframa"],
    ["RG","rg"],
    ["EXP","exp"],
    ["UF","uf"],
    ["RGDATE","rgdate"],
    ["RIC","ric"],
    ["RNE","rne"],
    ["RNEDATE","rnedate"],
    ["CNAE","cnae"],
    ["LEGALNAT","legalnat"],
    ["CRTN","crtn"],
    ["ICMSTAXPAY","icmstaxpay"],
    ["INDTYP","indtyp"],
    ["TDT","tdt"],
    ["COMSIZE","comsize"],
    ["DECREGPC","decregpc"],
    ["/VSO/R_PALHGT","maximum_packaging_height_of_packaging_material"],
    ["/VSO/R_PAL_UL","length_unit_of_packaging"],
    ["/VSO/R_PK_MAT","customer_related_packaging_by_packaging_material_oac"],
    ["/VSO/R_MATPAL","customer_packaging_material_in_loading_area_optimization"],
    ["/VSO/R_I_NO_LYR","number_of_layers_before_intermediate_pallet"],
    ["/VSO/R_ONE_MAT","single_material_packaging_per_packaging_material_oac"],
    ["/VSO/R_ONE_SORT","single_package_type_packaging_by_em"],
    ["/VSO/R_ULD_SIDE","lateral_loading_unloading_preference"],
    ["/VSO/R_LOAD_PREF","load_unload_before_after_preference"],
    ["/VSO/R_DPOINT","collective_unloading_station_for_loading_area_optimization"],
    ["ALC","agency_location_code"],
    ["PMT_OFFICE","payment_office"],
    ["FEE_SCHEDULE","fee_schedule"],
    ["DUNS","duns"],
    ["DUNS4","duns_4"],
    ["PSOFG","responsible_team"],
    ["PSOIS","previous_procedure_third_party_account"],
    ["PSON1","person_1"],
    ["PSON2","person_2"],
    ["PSON3","person_3"],
    ["PSOVN","person"],
    ["PSOTL","title"],
    ["PSOHS","number_no_longer_used_as_of_release"],
    ["PSOST","street_no_longer_used_as_of_release"],
    ["PSOO1","description_1"],
    ["PSOO2","description_2"],
    ["PSOO3","description_3"],
    ["PSOO4","description_4"],
    ["PSOO5","description_5"],
    ["CALIMENTOS","calimentos"],
    ["TMBEBIDAS","tmbebidas"],
    ["TMALIMENTOS","tmalimentos"],
    ["TMOTROS","tmotros"],
    ["PEQUIP","pequip"]
]

# COMMAND ----------

class CleanProcess():
    def __init__(self, path_data, path, connection_string_data, in_container, out_container, actual_date, globallog):
        dl_connection_dict = { key: value for key, value in (pair.split('=', 1) for pair in connection_string_data.split(';')) }
        self.storage_account_name = dl_connection_dict['AccountName']
        self.storage_account_access_key = dl_connection_dict['AccountKey']
        self.path_data = path_data
        self.path = path
        self.dl_connection_data = connection_string_data
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file_sharepoint = ""
        self.globallog = globallog
        
    def extractFileSharepoint(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection_data, container_name=self.in_container,  blob_name=path_file)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file_sharepoint = bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos', optExcInfo=sys.exc_info())
    
    def extractTables(self, kna1_table, client_table):
        try:
            df_kna1 = spark.read.table(kna1_table).select(kna1_columns)
            df_client = spark.read.table(client_table).select(client_columns)
            df_spark = df_client.join(df_kna1, on="KUNNR", how="left_outer").select(*[i[0] for i in new_columns])
            print("registros ---> ",df_spark.count(), "Columnas -> ", len(df_spark.columns))
            
            self.dataframe = df_spark
        except Exception as e:
            self.globallog.error(
                f'Error al obtener informacion de las tablas {kna1_table} - {client_table}', optExcInfo=sys.exc_info())
    
    def processData(self):
        print("inicio de processData")
        try:
            df = self.dataframe
            del self.dataframe
            
            #df sharepoint inicia
            df_sharepoint = pd.read_excel(self.file_sharepoint, sheet_name="Hoja1")
        
            df_sharepoint = df_sharepoint[['Código SAP', 'IDENTIFICADOR']]
        
            columns = {
                'Código SAP':'client_code_custom',
                'IDENTIFICADOR':'id_client_usa',
            }
        
            df_sharepoint = df_sharepoint.rename(columns=columns)
            df_sharepoint = df_sharepoint.drop_duplicates(subset=['client_code_custom'])
            
            df_sharepoint["client_code_custom"]=df_sharepoint["client_code_custom"].astype(str)
            print("registros sharepoint -----> ", df_sharepoint.shape)
        
            df_sharepoint = spark.createDataFrame(df_sharepoint)
            #end df_sharepoint
        
            for column in new_columns:
                old_name, new_name = column
                df = df.withColumnRenamed(old_name, new_name)
            
            df = df.withColumn(
                "client_code_custom",
                regexp_replace(col("client_code"), "^0+", "")
            )
                
            df = df.join(
                df_sharepoint,
                on="client_code_custom",
                how="left_outer"
            )

            df = df.select(
                *[c for c in df.columns],
                to_date(lit(self.actual_date), 'yyyy/MM/dd').alias('ingest_date'),
                lit(str(date.today().year)).cast(LongType()).alias('year')
            )
            
            file_path = f'abfss://{self.out_container}@{self.storage_account_name}.dfs.core.windows.net/{self.path_data}{self.actual_date}'
            print(file_path)
            df.write.parquet(file_path, mode='overwrite')

        except Exception as e:
            self.globallog.error(
                f'Error al procesar CLIENTES SAP', optExcInfo=sys.exc_info())
            

# COMMAND ----------

def transformData():
    try:
        env_mode = dbutils.widgets.get('ENV_MODE')
    except:
        env_mode = "kvBelivDataProd"

    dl_connection_data = dbutils.secrets.get(scope=env_mode, key='DLBELIVDATA-CONNECTION')

    client_table = os.environ.get('CLIENT_TABLE_RAW')
    kna1_table = os.environ.get('APEX_SAP_TABLE_NAME')
    path_data = os.environ.get('BLOB_BASE_DIM_CLIENTES_BELIV')
    path = os.environ.get('BLOB_BASE_CLIENTES_USA_BELIV')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')

    actual_date = datetime.today().strftime('%Y/%m/%d')
    path_file = in_container + '/' + path + str(date.today().year) + "/" + str(date.today().month) + '/2/ClientesUSA.xlsx'

    log = GlobalLog(f'{in_container}/{path_data}', 'clientes SAP', dl_connection_data, log_container, log_file, out_container, f'{in_container}/{path_data}')

    clean_process = CleanProcess(path_data, path, dl_connection_data, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento clientes sap', ignore=False)
    print(path_file)
    clean_process.extractFileSharepoint(path_file)
    clean_process.extractTables(kna1_table, client_table)
    clean_process.processData()
    log.info('Fin de Procesamiento clientes sap', ignore=False)

# COMMAND ----------

transformData()
