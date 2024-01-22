# Databricks notebook source
# MAGIC %pip install pandas==2.1.0
# MAGIC %pip install azure-storage-blob
# MAGIC %pip install openpyxl
# MAGIC %pip install pyarrow
# MAGIC %pip install fastparquet

# COMMAND ----------

import pandas as pd
import io
import os
import re
import sys
import time
import logging

from datetime import date
from azure.storage.blob import BlobClient, BlobServiceClient

# COMMAND ----------

class GlobalLog:

    def __init__(self, filename, actual_date, fuente, dl_connection, log_container, log_file):
        self.filename = filename
        self.log = self.get_logger_debug(
            f'Inicio de Función CleanProcess {filename}')
        self.dl_connection = dl_connection
        self.log_container = log_container
        self.log_file = log_file + str(int(time.time())) + ".csv"
        self.path = actual_date + "/" + self.log_file
        blob_service_client = BlobServiceClient.from_connection_string(
            self.dl_connection)
        self.blob_client = blob_service_client.get_blob_client(
            container=self.log_container, blob=self.path)
        self.df = pd.DataFrame(columns=['timestamp', 'zona', 'origen', 'fuente', 'tipo',
                               'archivo', 'codigo_fuente', 'linea', 'excepcion', 'mensaje', 'contenido'])
        self.fuente = fuente

    def get_logger_debug(self, msg):
        logger = logging.getLogger(msg)

        logger.setLevel(logging.INFO)

        return logger

    def add_log(self, msg, exit, tipo, optExcInfo=None):
        filename = None
        line_number = None
        exception_type = None
        exception_object = None
        exception_traceback = None
        if optExcInfo:
            exception_type, exception_object, exception_traceback = sys.exc_info()
            filename = exception_traceback.tb_frame.f_code.co_filename
            line_number = exception_traceback.tb_lineno
        self.df = pd.concat([self.df, pd.DataFrame({
            "timestamp": [str(int(time.time()))],
            "zona": ["zona-procesados"],
            "origen": ["Sharepoint"],
            "fuente":[self.fuente],
            "tipo":[tipo],
            "archivo":[self.filename if self.filename else "N/A"],
            "codigo_fuente": [filename if filename else "N/A"],
            "linea":[line_number if line_number else "N/A"],
            "excepcion": [exception_type.__name__ if exception_type else "N/A"],
            "mensaje": [msg],
            "contenido":[str(exception_object)[:200] if exception_object else "N/A"],
        })], ignore_index=True)
        self.blob_client.upload_blob(self.df.to_csv(
            sep="|", header=True, index=False, encoding='utf-8'), overwrite=True)
        if exit:
            sys.exit()

    def error(self, msg, ignore=False, exit=True, optExcInfo=None):
        self.log.error(msg)
        if ignore:
            return
        self.add_log(msg, exit, "error", optExcInfo)

    def info(self, msg, ignore=True, optExcInfo=None):
        self.log.info(msg)
        if ignore:
            return
        self.add_log(msg, False, "info", optExcInfo)

# COMMAND ----------

class CleanProcess():
    def __init__(self, path_apex, path_data, path, connection_string_apex, connection_string_data, in_container, out_container, actual_date, globallog):
        self.path_apex = path_apex
        self.path_data = path_data
        self.path = path
        self.dl_connection_apex = connection_string_apex
        self.dl_connection_data = connection_string_data
        self.in_container = in_container
        self.out_container = out_container
        self.actual_date = actual_date
        self.file = ""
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

    def extractFile(self, path_file):
        try:
            path_file = path_file.replace((self.in_container + '/'), '')
            blob_client = BlobClient.from_connection_string(conn_str=self.dl_connection_apex, container_name=self.in_container,  blob_name=path_file)
            print(path_file,self.dl_connection_apex,self.in_container)
            blob_data = blob_client.download_blob()
            bytes_data = io.BytesIO()
            blob_data.download_to_stream(bytes_data)
            self.file = bytes_data
        except Exception as e:
            self.globallog.error(
                f'Error al obtener el documento del container zona-crudos APEX', optExcInfo=sys.exc_info())

    def processData(self):
        try:
            df = pd.read_parquet(self.file)
            df_sharepoint = pd.read_excel(self.file_sharepoint, sheet_name="Hoja1")
            
            df_sharepoint = df_sharepoint[['Código SAP', 'IDENTIFICADOR']]
            
            columns = {
                'Código SAP':'client_code_custom',
                'IDENTIFICADOR':'id_client_usa',
            }
            
            df_sharepoint = df_sharepoint.rename(columns=columns)
            df_sharepoint = df_sharepoint.drop_duplicates(subset=['client_code_custom'])
            
            df_sharepoint["client_code_custom"]=df_sharepoint["client_code_custom"].astype(str)
            
            columns = {
                "MANDT":"mandante",
                "KUNNR":"client_code",
                "LAND1":"country_key",
                "NAME1":"client_name_1",
                "NAME2":"client_name_2",
                "ORT01":"population",
                "PSTLZ":"postal_code",
                "REGIO":"region",
                "SORTL":"classification_field",
                "STRAS":"street_and_number",
                "TELF1":"first_phone_number",
                "TELFX":"fax_number",
                "XCPDK":"pro_diverse_account_cpd",
                "ADRNR":"address",
                "MCOD1":"search_criteria_to_use_matchcode_1",
                "MCOD2":"search_criteria_to_use_matchcode_2",
                "MCOD3":"search_criteria_to_use_matchcode_3",
                "ANRED":"treatment",
                "AUFSD":"central_order_blocking_for_customer",
                "BAHNE":"railway_station_for_express_shipping",
                "BAHNS":"train_station",
                "BBBNR":"international_location_number_part_1",
                "BBSNR":"international_location_number_part_2",
                "BEGRU":"authorization_group",
                "BRSCH":"industrial_branch_key",
                "BUBKZ":"check_digit_for_international_company_number",
                "DATLT":"data_transmission_line_number",
                "ERDAT":"record_creation_date",
                "ERNAM":"name_of_the_person_in_charge_who_added_the_object",
                "EXABL":"existence_of_unloading_stations",
                "FAKSD":"central_blocking_of_inovice_for_client",
                "FISKN":"master_record_account_number_with_fiscal_address",
                "KNAZK":"working_time_client_calendar",
                "KNRZA":"alternate_payer_account_number",
                "KONZS":"group_key",
                "KTOKD":"debtor_account_group",
                "KUKLA":"customer_classification",
                "LIFNR":"vendor_or_creditor_account_number",
                "LIFSD":"central_delivery_lock_for_customer",
                "LOCCO":"place_coordinates",
                "LOEVM":"master_record_central_deletion_request",
                "NAME3":"client_name_3",
                "NAME4":"client_name_4",
                "NIELS":"nielsen_district",
                "ORT02":"district",
                "PFACH":"pulled_apart",
                "PSTL2":"postal_code_of_the_section",
                "COUNC":"country_code",
                "CITYC":"municipal_code",
                "RPMKR":"regional_market",
                "SPERR":"central_posting_lock",
                "SPRAS":"language_key",
                "STCD1":"tax_identification_number_1",
                "STCD2":"supplemental_tax_identification_number",
                "STKZA":"collaboration_company_subject_to_equivalent_surcharge",
                "STKZU":"subject_to_iva",
                "TELBX":"telebox_number",
                "TELF2":"phone_number_2",
                "TELTX":"teletex_number",
                "TELX1":"telex_number",
                "LZONE":"transport_area_where_deliveries_are_made",
                "XZEMP":"is_an_alternate_paeer_allowed_on_document",
                "VBUND":"associated_gl_company_number",
                "STCEG":"community_tax_identification_number",
                "DEAR1":"competition",
                "DEAR2":"sales_partner",
                "DEAR3":"interested",
                "DEAR4":"assortment_reference_customer",
                "DEAR5":"default_applicant",
                "GFORM":"legal_status",
                "BRAN1":"branch_code_1",
                "BRAN2":"branch_code_2",
                "BRAN3":"branch_code_3",
                "BRAN4":"branch_code_4",
                "BRAN5":"branch_code_5",
                "EKONT":"first_contact",
                "UMSAT":"vol_neg_annual_1",
                "UMJAH":"year_for_which_the_sales_volume_is_indicated",
                "UWAER":"turnover_currency",
                "JMZAH":"number_of_employees_year",
                "JMJAH":"year_of_which_the_number_of_employees_has_been_indicated",
                "KATR1":"attribute_1",
                "KATR2":"attribute_2",
                "KATR3":"attribute_3",
                "KATR4":"attribute_4",
                "KATR5":"attribute_5",
                "KATR6":"attribute_6",
                "KATR7":"attribute_7",
                "KATR8":"attribute_8",
                "KATR9":"attribute_9",
                "KATR10":"attribute_10",
                "STKZN":"physical_person",
                "UMSA1":"vol_neg_annual_2",
                "TXJCD":"tax_residence",
                "PERIV":"exercise_variant",
                "ABRVW":"usage_indicator",
                "INSPBYDEBI":"inspection_by_customer",
                "INSPATDEBI":"delivery_note_inspection_delivery_after_delivery",
                "KTOCD":"reference_account_group_for_account",
                "PFORT":"population_of_the_section",
                "WERKS":"center",
                "DTAMS":"notification_key_for_isd",
                "DTAWS":"instruction_key_for_isd",
                "DUEFL":"status_data_transfer_to_next_release",
                "HZUOR":"assignment_to_hierarchy",
                "SPERZ":"payment_block",
                "ETIKG":"group_of_clients_centers",
                "CIVVE":"primarily_civilian_use",
                "MILVE":"primarily_military_use",
                "KDKG1":"clients_condition_group_1",
                "KDKG2":"clients_condition_group_2",
                "KDKG3":"clients_condition_group_3",
                "KDKG4":"clients_condition_group_4",
                "KDKG5":"clients_condition_group_5",
                "XKNZA":"alternative_payer_by_account_number",
                "FITYP":"tax_class",
                "STCDT":"tax_identification_number_type",
                "STCD3":"tax_identification_number_3",
                "STCD4":"tax_identification_number_4",
                "STCD5":"tax_number_5",
                "XICMS":"the_debtor_is_exempt_from_icms_tax",
                "XXIPI":"the_debtor_is_exempt_from_the_ipi_tax",
                "XSUBT":"group_of_debtors_of_the_calculation_of_the_tax_substitution",
                "CFOPC":"cfop_category_of_the_debtor",
                "TXLW1":"tax_law_icms",
                "TXLW2":"tax_law_ipi",
                "CCC01":"war_with_chemical_biological_weapons",
                "CCC02":"non_proliferation_nuclear_technology",
                "CCC03":"national_security_for_legal_control",
                "CCC04":"missile_technology_for_lawful_control",
                "CASSD":"central_contact_blocking_for_debtor",
                "KNURL":"uniform_resource_locator",
                "J_1KFREPRE":"representative_name",
                "J_1KFTBUS":"type_of_operation",
                "J_1KFTIND":"industry_type",
                "CONFS":"change_confirmation_status",
                "UPDAT":"date_on_which_the_changes_were_confirmed",
                "UPTIM":"time_of_the_last_modification_confirmation",
                "NODEL":"central_delete_lock_for_the_master_record",
                "DEAR6":"final_consumer_indicator",
                "CVP_XBLCK":"indicator_for_fulfilled_business_objective",
                "SUFRAMA":"suframa",
                "RG":"rg",
                "EXP":"exp",
                "UF":"uf",
                "RGDATE":"rgdate",
                "RIC":"ric",
                "RNE":"rne",
                "RNEDATE":"rnedate",
                "CNAE":"cnae",
                "LEGALNAT":"legalnat",
                "CRTN":"crtn",
                "ICMSTAXPAY":"icmstaxpay",
                "INDTYP":"indtyp",
                "TDT":"tdt",
                "COMSIZE":"comsize",
                "DECREGPC":"decregpc",
                "/VSO/R_PALHGT":"maximum_packaging_height_of_packaging_material",
                "/VSO/R_PAL_UL":"length_unit_of_packaging",
                "/VSO/R_PK_MAT":"customer_related_packaging_by_packaging_material_oac",
                "/VSO/R_MATPAL":"customer_packaging_material_in_loading_area_optimization",
                "/VSO/R_I_NO_LYR":"number_of_layers_before_intermediate_pallet",
                "/VSO/R_ONE_MAT":"single_material_packaging_per_packaging_material_oac",
                "/VSO/R_ONE_SORT":"single_package_type_packaging_by_em",
                "/VSO/R_ULD_SIDE":"lateral_loading_unloading_preference",
                "/VSO/R_LOAD_PREF":"load_unload_before_after_preference",
                "/VSO/R_DPOINT":"collective_unloading_station_for_loading_area_optimization",
                "ALC":"agency_location_code",
                "PMT_OFFICE":"payment_office",
                "FEE_SCHEDULE":"fee_schedule",
                "DUNS":"duns",
                "DUNS4":"duns_4",
                "PSOFG":"responsible_team",
                "PSOIS":"previous_procedure_third_party_account",
                "PSON1":"person_1",
                "PSON2":"person_2",
                "PSON3":"person_3",
                "PSOVN":"person",
                "PSOTL":"title",
                "PSOHS":"number_no_longer_used_as_of_release",
                "PSOST":"street_no_longer_used_as_of_release",
                "PSOO1":"description_1",
                "PSOO2":"description_2",
                "PSOO3":"description_3",
                "PSOO4":"description_4",
                "PSOO5":"description_5",
                "CALIMENTOS":"calimentos",
                "TMBEBIDAS":"tmbebidas",
                "TMALIMENTOS":"tmalimentos",
                "TMOTROS":"tmotros",
                "PEQUIP":"pequip"
            }
            
            df = df.rename(columns=columns)
            
            df["mandante"]=df["mandante"].astype(str)
            df["client_code"]=df["client_code"].astype(str)
            df["client_code_custom"]=[x[re.search("[^0]", x).start():] for x in df["client_code"]]
            df["country_key"]=df["country_key"].astype(str)
            df["client_name_1"]=df["client_name_1"].astype(str)
            df["client_name_2"]=df["client_name_2"].astype(str)
            df["population"]=df["population"].astype(str)
            df["postal_code"]=df["postal_code"].astype(str)
            df["region"]=df["region"].astype(str)
            df["classification_field"]=df["classification_field"].astype(str)
            df["street_and_number"]=df["street_and_number"].astype(str)
            df["first_phone_number"]=df["first_phone_number"].astype(str)
            df["fax_number"]=df["fax_number"].astype(str)
            df["pro_diverse_account_cpd"]=df["pro_diverse_account_cpd"].astype(str)
            df["address"]=df["address"].astype(str)
            df["search_criteria_to_use_matchcode_1"]=df["search_criteria_to_use_matchcode_1"].astype(str)
            df["search_criteria_to_use_matchcode_2"]=df["search_criteria_to_use_matchcode_2"].astype(str)
            df["search_criteria_to_use_matchcode_3"]=df["search_criteria_to_use_matchcode_3"].astype(str)
            df["treatment"]=df["treatment"].astype(str)
            df["central_order_blocking_for_customer"]=df["central_order_blocking_for_customer"].astype(str)
            df["railway_station_for_express_shipping"]=df["railway_station_for_express_shipping"].astype(str)
            df["train_station"]=df["train_station"].astype(str)
            df["international_location_number_part_1"]=df["international_location_number_part_1"].astype(str)
            df["international_location_number_part_2"]=df["international_location_number_part_2"].astype(str)
            df["authorization_group"]=df["authorization_group"].astype(str)
            df["industrial_branch_key"]=df["industrial_branch_key"].astype(str)
            df["check_digit_for_international_company_number"]=df["check_digit_for_international_company_number"].astype(str)
            df["data_transmission_line_number"]=df["data_transmission_line_number"].astype(str)
            df["record_creation_date"]=df["record_creation_date"].astype(str)
            df["name_of_the_person_in_charge_who_added_the_object"]=df["name_of_the_person_in_charge_who_added_the_object"].astype(str)
            df["existence_of_unloading_stations"]=df["existence_of_unloading_stations"].astype(str)
            df["central_blocking_of_inovice_for_client"]=df["central_blocking_of_inovice_for_client"].astype(str)
            df["master_record_account_number_with_fiscal_address"]=df["master_record_account_number_with_fiscal_address"].astype(str)
            df["working_time_client_calendar"]=df["working_time_client_calendar"].astype(str)
            df["alternate_payer_account_number"]=df["alternate_payer_account_number"].astype(str)
            df["group_key"]=df["group_key"].astype(str)
            df["debtor_account_group"]=df["debtor_account_group"].astype(str)
            df["customer_classification"]=df["customer_classification"].astype(str)
            df["vendor_or_creditor_account_number"]=df["vendor_or_creditor_account_number"].astype(str)
            df["central_delivery_lock_for_customer"]=df["central_delivery_lock_for_customer"].astype(str)
            df["place_coordinates"]=df["place_coordinates"].astype(str)
            df["master_record_central_deletion_request"]=df["master_record_central_deletion_request"].astype(str)
            df["client_name_3"]=df["client_name_3"].astype(str)
            df["client_name_4"]=df["client_name_4"].astype(str)
            df["nielsen_district"]=df["nielsen_district"].astype(str)
            df["district"]=df["district"].astype(str)
            df["pulled_apart"]=df["pulled_apart"].astype(str)
            df["postal_code_of_the_section"]=df["postal_code_of_the_section"].astype(str)
            df["country_code"]=df["country_code"].astype(str)
            df["municipal_code"]=df["municipal_code"].astype(str)
            df["regional_market"]=df["regional_market"].astype(str)
            df["central_posting_lock"]=df["central_posting_lock"].astype(str)
            df["language_key"]=df["language_key"].astype(str)
            df["tax_identification_number_1"]=df["tax_identification_number_1"].astype(str)
            df["supplemental_tax_identification_number"]=df["supplemental_tax_identification_number"].astype(str)
            df["collaboration_company_subject_to_equivalent_surcharge"]=df["collaboration_company_subject_to_equivalent_surcharge"].astype(str)
            df["subject_to_iva"]=df["subject_to_iva"].astype(str)
            df["telebox_number"]=df["telebox_number"].astype(str)
            df["phone_number_2"]=df["phone_number_2"].astype(str)
            df["teletex_number"]=df["teletex_number"].astype(str)
            df["telex_number"]=df["telex_number"].astype(str)
            df["transport_area_where_deliveries_are_made"]=df["transport_area_where_deliveries_are_made"].astype(str)
            df["is_an_alternate_paeer_allowed_on_document"]=df["is_an_alternate_paeer_allowed_on_document"].astype(str)
            df["associated_gl_company_number"]=df["associated_gl_company_number"].astype(str)
            df["community_tax_identification_number"]=df["community_tax_identification_number"].astype(str)
            df["competition"]=df["competition"].astype(str)
            df["sales_partner"]=df["sales_partner"].astype(str)
            df["interested"]=df["interested"].astype(str)
            df["assortment_reference_customer"]=df["assortment_reference_customer"].astype(str)
            df["default_applicant"]=df["default_applicant"].astype(str)
            df["legal_status"]=df["legal_status"].astype(str)
            df["branch_code_1"]=df["branch_code_1"].astype(str)
            df["branch_code_2"]=df["branch_code_2"].astype(str)
            df["branch_code_3"]=df["branch_code_3"].astype(str)
            df["branch_code_4"]=df["branch_code_4"].astype(str)
            df["branch_code_5"]=df["branch_code_5"].astype(str)
            df["first_contact"]=df["first_contact"].astype(str)
            # df["vol_neg_annual_1"]=df["vol_neg_annual_1"].astype(str)
            df["year_for_which_the_sales_volume_is_indicated"]=df["year_for_which_the_sales_volume_is_indicated"].astype(str)
            df["turnover_currency"]=df["turnover_currency"].astype(str)
            df["number_of_employees_year"]=df["number_of_employees_year"].astype(str)
            df["year_of_which_the_number_of_employees_has_been_indicated"]=df["year_of_which_the_number_of_employees_has_been_indicated"].astype(str)
            df["attribute_1"]=df["attribute_1"].astype(str)
            df["attribute_2"]=df["attribute_2"].astype(str)
            df["attribute_3"]=df["attribute_3"].astype(str)
            df["attribute_4"]=df["attribute_4"].astype(str)
            df["attribute_5"]=df["attribute_5"].astype(str)
            df["attribute_6"]=df["attribute_6"].astype(str)
            df["attribute_7"]=df["attribute_7"].astype(str)
            df["attribute_8"]=df["attribute_8"].astype(str)
            df["attribute_9"]=df["attribute_9"].astype(str)
            df["attribute_10"]=df["attribute_10"].astype(str)
            df["physical_person"]=df["physical_person"].astype(str)
            # df["vol_neg_annual_2"]=df["vol_neg_annual_2"].astype(str)
            df["tax_residence"]=df["tax_residence"].astype(str)
            df["exercise_variant"]=df["exercise_variant"].astype(str)
            df["usage_indicator"]=df["usage_indicator"].astype(str)
            df["inspection_by_customer"]=df["inspection_by_customer"].astype(str)
            df["delivery_note_inspection_delivery_after_delivery"]=df["delivery_note_inspection_delivery_after_delivery"].astype(str)
            df["reference_account_group_for_account"]=df["reference_account_group_for_account"].astype(str)
            df["population_of_the_section"]=df["population_of_the_section"].astype(str)
            df["center"]=df["center"].astype(str)
            df["notification_key_for_isd"]=df["notification_key_for_isd"].astype(str)
            df["instruction_key_for_isd"]=df["instruction_key_for_isd"].astype(str)
            df["status_data_transfer_to_next_release"]=df["status_data_transfer_to_next_release"].astype(str)
            df["assignment_to_hierarchy"]=df["assignment_to_hierarchy"].astype(str)
            df["payment_block"]=df["payment_block"].astype(str)
            df["group_of_clients_centers"]=df["group_of_clients_centers"].astype(str)
            df["primarily_civilian_use"]=df["primarily_civilian_use"].astype(str)
            df["primarily_military_use"]=df["primarily_military_use"].astype(str)
            df["clients_condition_group_1"]=df["clients_condition_group_1"].astype(str)
            df["clients_condition_group_2"]=df["clients_condition_group_2"].astype(str)
            df["clients_condition_group_3"]=df["clients_condition_group_3"].astype(str)
            df["clients_condition_group_4"]=df["clients_condition_group_4"].astype(str)
            df["clients_condition_group_5"]=df["clients_condition_group_5"].astype(str)
            df["alternative_payer_by_account_number"]=df["alternative_payer_by_account_number"].astype(str)
            df["tax_class"]=df["tax_class"].astype(str)
            df["tax_identification_number_type"]=df["tax_identification_number_type"].astype(str)
            df["tax_identification_number_3"]=df["tax_identification_number_3"].astype(str)
            df["tax_identification_number_4"]=df["tax_identification_number_4"].astype(str)
            df["tax_number_5"]=df["tax_number_5"].astype(str)
            df["the_debtor_is_exempt_from_icms_tax"]=df["the_debtor_is_exempt_from_icms_tax"].astype(str)
            df["the_debtor_is_exempt_from_the_ipi_tax"]=df["the_debtor_is_exempt_from_the_ipi_tax"].astype(str)
            df["group_of_debtors_of_the_calculation_of_the_tax_substitution"]=df["group_of_debtors_of_the_calculation_of_the_tax_substitution"].astype(str)
            df["cfop_category_of_the_debtor"]=df["cfop_category_of_the_debtor"].astype(str)
            df["tax_law_icms"]=df["tax_law_icms"].astype(str)
            df["tax_law_ipi"]=df["tax_law_ipi"].astype(str)
            df["war_with_chemical_biological_weapons"]=df["war_with_chemical_biological_weapons"].astype(str)
            df["non_proliferation_nuclear_technology"]=df["non_proliferation_nuclear_technology"].astype(str)
            df["national_security_for_legal_control"]=df["national_security_for_legal_control"].astype(str)
            df["missile_technology_for_lawful_control"]=df["missile_technology_for_lawful_control"].astype(str)
            df["central_contact_blocking_for_debtor"]=df["central_contact_blocking_for_debtor"].astype(str)
            df["uniform_resource_locator"]=df["uniform_resource_locator"].astype(str)
            df["representative_name"]=df["representative_name"].astype(str)
            df["type_of_operation"]=df["type_of_operation"].astype(str)
            df["industry_type"]=df["industry_type"].astype(str)
            df["change_confirmation_status"]=df["change_confirmation_status"].astype(str)
            df["date_on_which_the_changes_were_confirmed"]=df["date_on_which_the_changes_were_confirmed"].astype(str)
            df["time_of_the_last_modification_confirmation"]=df["time_of_the_last_modification_confirmation"].astype(str)
            df["central_delete_lock_for_the_master_record"]=df["central_delete_lock_for_the_master_record"].astype(str)
            df["final_consumer_indicator"]=df["final_consumer_indicator"].astype(str)
            df["indicator_for_fulfilled_business_objective"]=df["indicator_for_fulfilled_business_objective"].astype(str)
            df["suframa"]=df["suframa"].astype(str)
            df["rg"]=df["rg"].astype(str)
            df["exp"]=df["exp"].astype(str)
            df["uf"]=df["uf"].astype(str)
            df["rgdate"]=df["rgdate"].astype(str)
            df["ric"]=df["ric"].astype(str)
            df["rne"]=df["rne"].astype(str)
            df["rnedate"]=df["rnedate"].astype(str)
            df["cnae"]=df["cnae"].astype(str)
            df["legalnat"]=df["legalnat"].astype(str)
            df["crtn"]=df["crtn"].astype(str)
            df["icmstaxpay"]=df["icmstaxpay"].astype(str)
            df["indtyp"]=df["indtyp"].astype(str)
            df["tdt"]=df["tdt"].astype(str)
            df["comsize"]=df["comsize"].astype(str)
            df["decregpc"]=df["decregpc"].astype(str)
            # df["maximum_packaging_height_of_packaging_material"]=df["maximum_packaging_height_of_packaging_material"].astype(str)
            df["length_unit_of_packaging"]=df["length_unit_of_packaging"].astype(str)
            df["customer_related_packaging_by_packaging_material_oac"]=df["customer_related_packaging_by_packaging_material_oac"].astype(str)
            df["customer_packaging_material_in_loading_area_optimization"]=df["customer_packaging_material_in_loading_area_optimization"].astype(str)
            df["number_of_layers_before_intermediate_pallet"]=df["number_of_layers_before_intermediate_pallet"].astype(str)
            df["single_material_packaging_per_packaging_material_oac"]=df["single_material_packaging_per_packaging_material_oac"].astype(str)
            df["single_package_type_packaging_by_em"]=df["single_package_type_packaging_by_em"].astype(str)
            df["lateral_loading_unloading_preference"]=df["lateral_loading_unloading_preference"].astype(str)
            df["load_unload_before_after_preference"]=df["load_unload_before_after_preference"].astype(str)
            df["collective_unloading_station_for_loading_area_optimization"]=df["collective_unloading_station_for_loading_area_optimization"].astype(str)
            df["agency_location_code"]=df["agency_location_code"].astype(str)
            df["payment_office"]=df["payment_office"].astype(str)
            df["fee_schedule"]=df["fee_schedule"].astype(str)
            df["duns"]=df["duns"].astype(str)
            df["duns_4"]=df["duns_4"].astype(str)
            df["responsible_team"]=df["responsible_team"].astype(str)
            df["previous_procedure_third_party_account"]=df["previous_procedure_third_party_account"].astype(str)
            df["person_1"]=df["person_1"].astype(str)
            df["person_2"]=df["person_2"].astype(str)
            df["person_3"]=df["person_3"].astype(str)
            df["person"]=df["person"].astype(str)
            df["title"]=df["title"].astype(str)
            df["number_no_longer_used_as_of_release"]=df["number_no_longer_used_as_of_release"].astype(str)
            df["street_no_longer_used_as_of_release"]=df["street_no_longer_used_as_of_release"].astype(str)
            df["description_1"]=df["description_1"].astype(str)
            df["description_2"]=df["description_2"].astype(str)
            df["description_3"]=df["description_3"].astype(str)
            df["description_4"]=df["description_4"].astype(str)
            df["description_5"]=df["description_5"].astype(str)
            df["calimentos"]=df["calimentos"].astype(str)
            df["tmbebidas"]=df["tmbebidas"].astype(str)
            df["tmalimentos"]=df["tmalimentos"].astype(str)
            df["tmotros"]=df["tmotros"].astype(str)
            df["pequip"]=df["pequip"].astype(str)
            
            df["id_client_usa"] = df["client_code_custom"].map(df_sharepoint.set_index("client_code_custom")["id_client_usa"])

            
            df['ingest_date'] = pd.to_datetime(self.actual_date)
            df['year'] = pd.to_datetime(self.actual_date).year

            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection_data)

            # Process to save data in zona-procesados
            df_parquet = df.to_parquet(index=False)

            blob_client = blob_service_client.get_blob_client(container=self.out_container, blob=(self.path_data + self.actual_date + '/CLIENTES.parquet'))
            blob_client.upload_blob(df_parquet, overwrite=True)
        except Exception as e:
            self.globallog.error(
                f'Error al procesar CLIENTES SAP', optExcInfo=sys.exc_info())

# COMMAND ----------

def transformData():
    path_apex = os.environ.get('BLOB_BASE_DIM_CLIENTES_APEX')
    path_data = os.environ.get('BLOB_BASE_DIM_CLIENTES_BELIV')
    path = os.environ.get('BLOB_BASE_CLIENTES_USA_BELIV')
    dl_connection_apex = os.environ.get('DLBELIVAPEX_CONNECTION')
    dl_connection_data = os.environ.get('DLBELIVDATA_CONNECTION')
    in_container = os.environ.get('CRUDOS_CONTAINER_NAME')
    out_container = os.environ.get('PROCESADOS_CONTAINER_NAME')
    log_container = os.environ.get('LOG_CONTAINER')
    log_file = os.environ.get('LOG_FILE')
    actual_date = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
    path_file_apex = in_container + '/' + path_apex + 'bf_kna1.parquet'
    path_file = in_container + '/' + path + str(date.today().year) + "/" + str(date.today().month) + '/1/ClientesUSA.xlsx'
    log = GlobalLog('bf_kan1.parquet', actual_date, 'clientes SAP', dl_connection_data, log_container, log_file)

    clean_process = CleanProcess(path_apex, path_data, path, dl_connection_apex, dl_connection_data, in_container, out_container, actual_date, log)

    log.info('Inicio de Procesamiento clientes sap', ignore=False)
    clean_process.extractFileSharepoint(path_file)
    clean_process.extractFile(path_file_apex)
    clean_process.processData()
    log.info('Fin de Procesamiento clientes sap', ignore=False)

# COMMAND ----------

transformData()
