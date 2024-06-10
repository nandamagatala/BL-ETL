querys_to_lake = [
    # Queries de bpm
	{
		"tabla": "field/",
		"esquema": "/ryd/tech/bpm/",
		"zona": "zona-crudos",
		"query": """SELECT	FIELD.field_id,
							FIELD.name,
							FIELD.name_en,
							FIELD.description,
							FIELD.field_type_id,
							FT.name	AS 'field_type_name',
							FIELD.default_value,
							FIELD.required,
							FIELD.source_type_id,
							ST.name AS 'source_type_name',
							FIELD.source,
							FIELD.source_value,
							FIELD.source_text,
							FIELD.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM bpm.field AS FIELD
							LEFT JOIN bpm.field_type  FT ON FT.field_type_id = FIELD.field_type_id
							LEFT JOIN bpm.source_type ST ON ST.source_type_id = FIELD.source_type_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = FIELD.status_id
		WHERE (FIELD.updated_at IS NULL AND FIELD.created_at >= '{}' ) OR (FIELD.updated_at IS NOT NULL AND FIELD.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, str, str, 'Int64', str, str, bool, 'Int64', str, str, str, str, 'Int64', str, str]
	},
	{
		"tabla": "file_type/",
		"esquema": "/ryd/tech/bpm/",
		"zona": "zona-crudos",
		"query": """SELECT	FILE.file_type_id,
							FILE.name,
							FILE.name_en,
							FILE.menu_id,
							FILE.required
						FROM bpm.file_type AS FILE
		""",
		"tipos": ['Int64', str, str, 'Int64', bool]
	},
	{
		"tabla": "process/",
		"esquema": "/ryd/tech/bpm/",
		"zona": "zona-crudos",
		"query": """SELECT	PRO.process_id,
							PRO.name,
							PRO.name_en,
							PRO.description,
							PRO.parent_id,
							PARENT.name AS 'parent_name',
							PARENT.name_en AS 'parent_name_en',
							PRO.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM bpm.process AS PRO
							LEFT JOIN bpm.process PARENT ON PARENT.process_id = PRO.parent_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = PRO.status_id
		WHERE (PRO.updated_at IS NULL AND PRO.created_at >= '{}' ) OR (PRO.updated_at IS NOT NULL AND PRO.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, str, str, 'Int64', str, str, 'Int64', str, str]
	},
	{
		"tabla": "section/",
		"esquema": "/ryd/tech/bpm/",
		"zona": "zona-crudos",
		"query": """SELECT	SECTION.section_id,
							SECTION.name,
							SECTION.name_en,
							SECTION.process_id,
							PRO.name AS 'process_name',
							PRO.name_en AS 'process_name_en',
							PRO.parent_id AS 'parent_process_id',
							PARENT.name AS 'parent_process_name',
							PARENT.name_en AS 'parent_process_name_en',
							SECTION.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM bpm.section AS SECTION
							LEFT JOIN bpm.process AS PRO ON PRO.process_id = SECTION.process_id
								LEFT JOIN bpm.process AS PARENT ON PARENT.process_id = PRO.parent_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = SECTION.status_id
		WHERE (SECTION.updated_at IS NULL AND SECTION.created_at >= '{}' ) OR (SECTION.updated_at IS NOT NULL AND SECTION.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, str, 'Int64', str, str, 'Int64', str, str, 'Int64', str, str]
	},
	# Queries de common
	{
		"tabla": "business/",
		"esquema": "/ryd/tech/common/",
		"zona": "zona-crudos",
		"query": """SELECT  BUSINESS.business_unit_id,
							BUSINESS.code,
							BUSINESS.name,
							BUSINESS.company_id,
							COMPANY.name AS 'company_name',
							BUSINESS.status_id,
							STATUS.name AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM common.business_unit AS BUSINESS
							LEFT JOIN common.company COMPANY ON COMPANY.company_id = BUSINESS.company_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = BUSINESS.status_id
		WHERE (BUSINESS.updated_at IS NULL AND BUSINESS.created_at >= '{}' ) OR (BUSINESS.updated_at IS NOT NULL AND BUSINESS.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, str, 'Int64', str, 'Int64', str, str]
	},
	{
		"tabla": "company/",
		"esquema": "/ryd/tech/common/",
		"zona": "zona-crudos",
		"query": """SELECT  COMPANY.company_id,
							COMPANY.code,
							COMPANY.name,
							COMPANY.business_name,
							COMPANY.status_id,
							STATUS.name AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM common.company AS COMPANY
							LEFT JOIN common.status STATUS ON STATUS.status_id = COMPANY.status_id
		WHERE (COMPANY.updated_at IS NULL AND COMPANY.created_at >= '{}' ) OR (COMPANY.updated_at IS NOT NULL AND COMPANY.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, str, str, 'Int64', str, str]
	},
	{
		"tabla": "country/",
		"esquema": "/ryd/tech/common/",
		"zona": "zona-crudos",
		"query": """SELECT  COUNTRY.country_id,
							COUNTRY.code,
							COUNTRY.name,
							COUNTRY.name_en,
							COUNTRY.domain_code,
							COUNTRY.phone_code
						FROM common.country AS COUNTRY
		""",
		"tipos": ['Int64', str, str, str, str, 'Int64']
	},
	{
		"tabla": "functionality/",
		"esquema": "/ryd/tech/common/",
		"zona": "zona-crudos",
		"query": """SELECT	FUNCTIONALITY.functionality_id,
							FUNCTIONALITY.name,
							FUNCTIONALITY.name_en
						FROM common.functionality AS FUNCTIONALITY
		WHERE (FUNCTIONALITY.updated_at IS NULL AND FUNCTIONALITY.created_at >= '{}' ) OR (FUNCTIONALITY.updated_at IS NOT NULL AND FUNCTIONALITY.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, str]
	},
	{
		"tabla": "language/",
		"esquema": "/ryd/tech/common/",
		"zona": "zona-crudos",
		"query": """SELECT	LANGUAGE.language_id,
							LANGUAGE.name,
							LANGUAGE.name_en
						FROM common.language AS LANGUAGE
		""",
		"tipos": ['Int64', str, str]
	},
	{
		"tabla": "measure/",
		"esquema": "/ryd/tech/common/",
		"zona": "zona-crudos",
		"query": """SELECT	MEASURE.measure_id,
							MEASURE.code,
							MEASURE.name,
							MEASURE.name_en,
							MEASURE.measure_type_id,
							MT.name AS 'measure_type_name',
							MT.name_en AS 'measure_type_name_en'
						FROM common.measure AS MEASURE
							LEFT JOIN common.measure_type MT ON MT.measure_type_id=MEASURE.measure_type_id
		""",
		"tipos": ['Int64', str, str, str, 'Int64', str, str]
	},
	{
		"tabla": "status/",
		"esquema": "/ryd/tech/common/",
		"zona": "zona-crudos",
		"query": """SELECT	STATUS.status_id,
							STATUS.name,
							STATUS.name_en,
							STATUS.code,
							STATUS.parent	AS 'parent_id',
							ST_PARENT.name	AS 'parent_name',
							ST_PARENT.name_en AS 'parent_name_en',
							ST_PARENT.code	AS 'parent_code'
						FROM common.status AS STATUS
							LEFT JOIN common.status ST_PARENT ON ST_PARENT.status_id= STATUS.parent
		""",
		"tipos": ['Int64', str, str, str,'Int64', str, str, str]
	},
	{
		"tabla": "supplier/",
		"esquema": "/ryd/tech/common/",
		"zona": "zona-crudos",
		"query": """SELECT	SUPPLIER.supplier_id,
							SUPPLIER.code,
							SUPPLIER.name,
							SUPPLIER.supplier_classification_id,
							SC.name AS 'supplier_classification_name',
							SC.name_en AS 'supplier_classification_name_en',
							SUPPLIER.country_id,
							COUNTRY.name AS 'country_name',
							COUNTRY.name_en AS 'country_name_en',
							SUPPLIER.url,
							SUPPLIER.status_id,
							STATUS.name AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM common.supplier AS SUPPLIER
							LEFT JOIN common.supplier_classification SC ON SC.supplier_classification_id = SUPPLIER.supplier_classification_id
							LEFT JOIN common.country COUNTRY ON COUNTRY.country_id=SUPPLIER.country_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = SUPPLIER.status_id
		WHERE (SUPPLIER.updated_at IS NULL AND SUPPLIER.created_at >= '{}' ) OR (SUPPLIER.updated_at IS NOT NULL AND SUPPLIER.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, str, 'Int64', str, str, 'Int64', str, str, str,'Int64', str, str]
	},
	{
		"tabla": "supplier_country/",
		"esquema": "/ryd/tech/common/",
		"zona": "zona-crudos",
		"query": """SELECT	SUPPLIER_COUNTRY.country_id,
							COUNTRY.name AS 'country_name',
							COUNTRY.name_en AS 'country_name_en',
							SUPPLIER_COUNTRY.supplier_id,
							SUPPLIER.name AS 'supplier_name'
						FROM common.supplier_country AS SUPPLIER_COUNTRY
							LEFT JOIN common.country COUNTRY ON COUNTRY.country_id = SUPPLIER_COUNTRY.country_id
							LEFT JOIN common.supplier SUPPLIER ON SUPPLIER.supplier_id = SUPPLIER_COUNTRY.supplier_id
		""",
		"tipos": ['Int64', str, str, 'Int64', str]
	},
	{
		"tabla": "user/",
		"esquema": "/ryd/tech/common/",
		"zona": "zona-crudos",
		"query": """SELECT	USER.user_id,
							USER.username,
							USER.person_id,
							CONCAT(PERSON.name," ", PERSON.surname) AS "person_name"
						FROM common.`user` AS USER
							LEFT JOIN common.person AS PERSON ON PERSON.person_id = USER.person_id
		""",
		"tipos": ['Int64', str, 'Int64', str]
	},
	# Queries de market
	{
		"tabla": "brand/",
		"esquema": "/ryd/tech/market/",
		"zona": "zona-crudos",
		"query": """SELECT	BRAND.brand_id,
							BRAND.code,
							BRAND.name,
							BRAND.business_unit_id,
							BUSINESS.name AS 'bussines_unit_name',
							BRAND.parent_id AS 'parent_brand_id',
							PARENT_BRAND.name AS 'parent_brand_name',
							BRAND.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM market.brand AS BRAND
							LEFT JOIN common.business_unit BUSINESS ON BUSINESS.business_unit_id= BRAND.business_unit_id
							LEFT JOIN market.brand PARENT_BRAND ON PARENT_BRAND.brand_id = BRAND.parent_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = BRAND.status_id
		WHERE (BRAND.updated_at IS NULL AND BRAND.created_at >= '{}' ) OR (BRAND.updated_at IS NOT NULL AND BRAND.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, str, 'Int64', str, 'Int64', str, 'Int64', str, str]
	},
	{
		"tabla": "cap/",
		"esquema": "/ryd/tech/market/",
		"zona": "zona-crudos",
		"query": """SELECT	CAP.cap_type_id,
							CAP.name,
							CAP.name_en
						FROM market.cap_type AS CAP
		""",
		"tipos": ['Int64', str, str]
	},
	{
		"tabla": "health/",
		"esquema": "/ryd/tech/market/",
		"zona": "zona-crudos",
		"query": """SELECT	HEALTH.prod_health_register_id,
							HEALTH.code,
							HEALTH.product_id,
							PRODUCT.name AS 'product_name',
							PRODUCT.name_en AS 'product_name_en',
							HEALTH.country_id,
							COUNTRY.name AS 'country_name',
							COUNTRY.name_en AS 'country_name_en',
							HEALTH.date_start,
							HEALTH.date_end,
							HEALTH.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en',
							FORMULA.prod_formula_id as 'formula_id',
							FORMULA.code as 'formula_code',
							FORMULA.prod_formula_model_id as 'formula_model_id',
							MODEL.name as 'formula_model_name',
							MODEL.name_en as 'formula_model_name_en',
							FORMULA.status_id as 'formula_status_id',
							FSTATUS.name as 'formula_status_name',
							FSTATUS.name_en as 'formula_status_name_en'
						FROM market.prod_health_register AS HEALTH
							LEFT JOIN market.product PRODUCT ON PRODUCT.product_id = HEALTH.product_id
							LEFT JOIN common.country COUNTRY ON COUNTRY.country_id = HEALTH.country_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = HEALTH.status_id
							LEFT JOIN ryd.prod_formula FORMULA on FORMULA.product_id  = product.product_id
							LEFT JOIN ryd.prod_formula_model MODEL on MODEL.prod_formula_model_id = FORMULA.prod_formula_model_id
							LEFT JOIN common.status FSTATUS ON FSTATUS.status_id = FORMULA.status_id
		WHERE (HEALTH.updated_at IS NULL AND HEALTH.created_at >= '{}' ) OR (HEALTH.updated_at IS NOT NULL AND HEALTH.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, 'Int64', str, str, 'Int64', str, str, 'datetime64[ns]', 'datetime64[ns]', 'Int64', str, str, 'Int64', str, 'Int64', str, str, 'Int64', str, str]
	},
	{
		"tabla": "presentation/",
		"esquema": "/ryd/tech/market/",
		"zona": "zona-crudos",
		"query": """SELECT	PRESENTATION.prod_presentation_id
							,PRESENTATION.sku
							,PRESENTATION.bar_code
							,PRESENTATION.name
							,PRESENTATION.name_en
							,PRESENTATION.product_id
							,PRODUCT.name AS 'product_name'
							,PRODUCT.name_en AS 'product_name_en'
							,PRESENTATION.package_id
							,PACKAGE.name AS 'package_name'
							,PACKAGE.name_en AS 'package_name_en'
							,PRESENTATION.package_type_id
							,PACKAGET.name AS 'package_type_name'
							,PACKAGET.name_en AS 'package_type_name_en'
							,PRESENTATION.presentation_type_id
							,PRESENTATIONT.name AS 'presentation_type_name'
							,PRESENTATIONT.name_en AS 'presentation_type_name_en'
							,PRESENTATION.package_supplier_id
							,SUPPLIER.name AS 'package_supplier_name'
							,PRESENTATION.comment
							,PRESENTATION.comment_en
							,FORMULA.prod_formula_id AS 'formula_id'
							,FORMULA.code AS 'formula_code'
							,PRESENTATION.status_id
							,STATUS.name AS 'status_name'
							,STATUS.name_en AS 'status_name_en'
						FROM market.prod_presentation PRESENTATION
							LEFT JOIN market.product PRODUCT ON PRODUCT.product_id = PRESENTATION.product_id
							LEFT JOIN market.package PACKAGE ON PACKAGE.package_id = PRESENTATION.package_id
							LEFT JOIN market.package_type PACKAGET ON PACKAGET.package_type_id = PRESENTATION.package_type_id
							LEFT JOIN market.prod_presentation_type PRESENTATIONT ON PRESENTATIONT.prod_presentation_type_id = PRESENTATION.presentation_type_id
							LEFT JOIN common.supplier SUPPLIER ON SUPPLIER.supplier_id = PRESENTATION.package_supplier_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = PRESENTATION.status_id
							LEFT JOIN ryd.prod_formula FORMULA ON PRESENTATION.product_id = FORMULA.product_id
		WHERE (PRESENTATION.updated_at IS NULL AND PRESENTATION.created_at >= '{}' ) OR (PRESENTATION.updated_at IS NOT NULL AND PRESENTATION.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, str, str, str, 'Int64', str, str, 'Int64', str, str, 'Int64', str, str, 'Int64', str, str, 'Int64', str, str, str, 'Int64', str, 'Int64', str, str]
	},
	{
		"tabla": "presentation_spec/",
		"esquema": "/ryd/tech/market/",
		"zona": "zona-crudos",
		"query": """SELECT	PRESENTATION_SPEC.prod_presentation_id,
							PRESENTATION.name AS 'prod_presentation_name',
							PRESENTATION.name_en AS 'prod_presentation_name_en',
							PRESENTATION_SPEC.field_id,
							FIELD.name AS 'field_name',
							FIELD.name_en AS 'field_name_en',
							PRESENTATION_SPEC.value,
							PRESENTATION_SPEC.value_en,
							PRESENTATION_SPEC.description,
							PRESENTATION_SPEC.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM market.prod_presentation_spec AS PRESENTATION_SPEC
							LEFT JOIN market.prod_presentation PRESENTATION ON PRESENTATION.prod_presentation_id = PRESENTATION_SPEC.prod_presentation_id
							LEFT JOIN bpm.field FIELD ON FIELD.field_id = PRESENTATION_SPEC.field_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = PRESENTATION_SPEC.status_id
		WHERE (PRESENTATION_SPEC.updated_at IS NULL AND PRESENTATION_SPEC.created_at >= '{}' ) OR (PRESENTATION_SPEC.updated_at IS NOT NULL AND PRESENTATION_SPEC.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, str, 'Int64', str, str, str, str, str, 'Int64', str, str]
	},
	{
		"tabla": "prod_market/",
		"esquema": "/ryd/tech/market/",
		"zona": "zona-crudos",
		"query": """SELECT	PROD_MARKET.prod_market_id,
							PROD_MARKET.prod_production_id,
							PRODUCTION.prod_presentation_id,
							PRESENTATION.name AS 'prod_presentation_name',
							PRESENTATION.name_en AS 'prod_presentation_name_en',
							PROD_MARKET.country_id,
							COUNTRY.name AS 'country_name',
							COUNTRY.name_en AS 'country_name_en',
							PROD_MARKET.import_code,
							PROD_MARKET.distributors_data,
							PROD_MARKET.distributors_data_en,
							PROD_MARKET.regulatory_requirement,
							PROD_MARKET.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM market.prod_market AS PROD_MARKET
							LEFT JOIN market.prod_production PRODUCTION ON PRODUCTION.prod_production_id = PROD_MARKET.prod_production_id
								LEFT JOIN market.prod_presentation PRESENTATION ON PRESENTATION.prod_presentation_id = PRODUCTION.prod_presentation_id
							LEFT JOIN common.country COUNTRY ON COUNTRY.country_id = PROD_MARKET.country_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = PROD_MARKET.status_id
		WHERE (PROD_MARKET.updated_at IS NULL AND PROD_MARKET.created_at >= '{}' ) OR (PROD_MARKET.updated_at IS NOT NULL AND PROD_MARKET.updated_at >= '{}')
		""",
		"tipos": ['Int64', 'Int64', 'Int64', str, str, 'Int64', str, str, str, str, str, str, 'Int64', str, str]
	},
	{
		"tabla": "prod_market_file/",
		"esquema": "/ryd/tech/market/",
		"zona": "zona-crudos",
		"query": """SELECT	PROD_MARKET_FILE.prod_market_file_id,
							PROD_MARKET_FILE.prod_market_id,
							PROD_MARKET.prod_production_id AS 'prod_production_id',
							PRODUCTION.prod_presentation_id AS 'prod_presentation_id',
							PRESENTATION.name AS 'prod_presentation_name',
							PRESENTATION.name_en AS 'prod_presentation_name_en',
							PROD_MARKET_FILE.document_url,
							PROD_MARKET_FILE.document_name,
							PROD_MARKET_FILE.file_type_id,
							FT.name AS 'file_type_name',
							PROD_MARKET_FILE.comment,
							PROD_MARKET_FILE.comment_en,
							PROD_MARKET_FILE.language_id,
							LANGUAGE.name AS 'language_name',
							LANGUAGE.name_en AS 'language_name_en',
							PROD_MARKET_FILE.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM market.prod_market_file AS PROD_MARKET_FILE
							LEFT JOIN market.prod_market PROD_MARKET ON PROD_MARKET.prod_market_id = PROD_MARKET_FILE.prod_market_id
								LEFT JOIN market.prod_production PRODUCTION ON PRODUCTION.prod_production_id = PROD_MARKET.prod_production_id
									LEFT JOIN market.prod_presentation PRESENTATION ON PRESENTATION.prod_presentation_id = PRODUCTION.prod_presentation_id
							LEFT JOIN bpm.file_type FT ON FT.file_type_id = PROD_MARKET_FILE.file_type_id
							LEFT JOIN common.language LANGUAGE ON LANGUAGE.language_id = PROD_MARKET_FILE.language_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = PROD_MARKET_FILE.status_id
		WHERE (PROD_MARKET_FILE.updated_at IS NULL AND PROD_MARKET_FILE.created_at >= '{}' ) OR (PROD_MARKET_FILE.updated_at IS NOT NULL AND PROD_MARKET_FILE.updated_at >= '{}')
		""",
		"tipos": ['Int64', 'Int64', 'Int64', 'Int64', str, str, str, str, 'Int64', str, str, str, 'Int64', str, str, 'Int64', str, str]
	},
	{
		"tabla": "prod_production/",
		"esquema": "/ryd/tech/market/",
		"zona": "zona-crudos",
		"query": """SELECT	PROD_PRODUCTION.prod_production_id,
							PROD_PRODUCTION.prod_presentation_id,
							PRESENTATION.name AS 'prod_presentation_name',
							PRESENTATION.name_en AS 'prod_presentation_name_en',
							PROD_PRODUCTION.country_id,
							COUNTRY.name AS 'country_name',
							COUNTRY.name_en AS 'country_name_en',
							PROD_PRODUCTION.supplier_id,
							SUPPLIER.name AS 'supplier_name',
							PROD_PRODUCTION.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM market.prod_production AS PROD_PRODUCTION
							LEFT JOIN market.prod_presentation PRESENTATION ON PRESENTATION.prod_presentation_id = PROD_PRODUCTION.prod_presentation_id
							LEFT JOIN common.country COUNTRY ON COUNTRY.country_id = PROD_PRODUCTION.country_id
							LEFT JOIN common.supplier SUPPLIER ON SUPPLIER.supplier_id = PROD_PRODUCTION.supplier_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = PROD_PRODUCTION.status_id
		WHERE (PROD_PRODUCTION.updated_at IS NULL AND PROD_PRODUCTION.created_at >= '{}' ) OR (PROD_PRODUCTION.updated_at IS NOT NULL AND PROD_PRODUCTION.updated_at >= '{}')
		""",
		"tipos": ['Int64', 'Int64', str, str, 'Int64', str, str, 'Int64', str, 'Int64', str, str]
	},
	{
		"tabla": "product/",
		"esquema": "/ryd/tech/market/",
		"zona": "zona-crudos",
		"query": """SELECT	PRODUCT.product_id,
							PRODUCT.name,
							PRODUCT.name_en,
							PRODUCT.brand_id,
							BRAND.name AS 'brand_name',
							PRODUCT.product_category_id,
							CATEGORY.code AS 'product_category_code',
							CATEGORY.name AS 'product_category_name',
							CATEGORY.name_en AS 'product_category_name_en',
							PRODUCT.flavor_id,
							FLAVOR.name AS 'flavor_name',
							FLAVOR.name_en AS 'flavor_name_en',
							PRODUCT.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM market.product AS PRODUCT
							LEFT JOIN market.brand BRAND ON BRAND.brand_id = PRODUCT.brand_id
							LEFT JOIN market.product_category CATEGORY ON CATEGORY.product_category_id = PRODUCT.product_category_id
							LEFT JOIN market.flavor FLAVOR ON FLAVOR.flavor_id = PRODUCT.flavor_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = PRODUCT.status_id
		WHERE (PRODUCT.updated_at IS NULL AND PRODUCT.created_at >= '{}' ) OR (PRODUCT.updated_at IS NOT NULL AND PRODUCT.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, str, 'Int64', str,'Int64', str, str, str, 'Int64', str, str, 'Int64', str, str]
	},
	# Queries de ryd
	{
		"tabla": "composition/",
		"esquema": "/ryd/tech/ryd/",
		"zona": "zona-crudos",
		"query": """SELECT	COMPOSITION_D.prod_composition_detail_id,
							COMPOSITION_D.prod_composition_id,
							COMPOSITION.description as 'prod_composition_name',
							COMPOSITION.description_en as 'prod_composition_name_en',
							COMPOSITION.density as 'prod_composition_density',
							COMPOSITION.prod_formula_id,
							FORMULA.code as 'prod_formula_code',
							COMPOSITION_D.ingredient_id,
							INGREDIENT.code as 'ingredient_code',
							INGREDIENT.name as 'ingredient_name',
							INGREDIENT.name_en as 'ingredient_name_en',
							COMPOSITION_D.technological_function_id,
							TF.name as 'technological_function_name',
							TF.name_en as 'technological_function_name_en',
							COMPOSITION_D.regulation_detail_id,
							COMPOSITION_D.aggregation_order,
							COMPOSITION_D.weight_measure_id,
							MEASUREW.name as 'weight_measure_name',
							MEASUREW.name as 'weight_measure_name_en',
							MTW.name as 'weight_measure_type',
							MTW.name_en as 'weight_measure_type_en',
							COMPOSITION_D.weight_measure_value,
							COMPOSITION_D.volume_measure_id,
							MEASUREV.name as 'volume_measure_name',
							MEASUREV.name_en as 'volume_measure_name_en',
							MTV.name as 'volume_measure_type',
							MTV.name_en as 'volume_measure_type_en',
							COMPOSITION_D.volume_measure_value,
							COMPOSITION_D.percentage_in_formula,
							COMPOSITION_D.use_in_100_ml,
							COMPOSITION_D.ppm,
							COMPOSITION_D.acidity,
							COMPOSITION_D.sugar_solids_content,
							COMPOSITION_D.cost,
							COMPOSITION_D.cost_per_liter,
							COMPOSITION_D.ins,
							COMPOSITION_D.line_input,
							COMPOSITION_D.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM ryd.prod_composition_detail as COMPOSITION_D
							LEFT JOIN ryd.prod_composition COMPOSITION ON COMPOSITION.prod_composition_id = COMPOSITION_D.prod_composition_id
								LEFT JOIN ryd.prod_formula FORMULA ON FORMULA.prod_formula_id = COMPOSITION.prod_formula_id
							LEFT JOIN ryd.ingredient INGREDIENT ON INGREDIENT.ingredient_id = COMPOSITION_D.ingredient_id
							LEFT JOIN ryd.technological_function TF ON TF.technological_function_id = COMPOSITION_D.technological_function_id
							LEFT JOIN common.measure MEASUREW ON MEASUREW.measure_id = COMPOSITION_D.weight_measure_id
								LEFT JOIN common.measure_type MTW ON MTW.measure_type_id = MEASUREW.measure_type_id
							LEFT JOIN common.measure MEASUREV ON MEASUREV.measure_id = COMPOSITION_D.weight_measure_id
								LEFT JOIN common.measure_type MTV ON MTV.measure_type_id = MEASUREV.measure_type_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = COMPOSITION_D.status_id
		WHERE (COMPOSITION_D.updated_at IS NULL AND COMPOSITION_D.created_at >= '{}' ) OR (COMPOSITION_D.updated_at IS NOT NULL AND COMPOSITION_D.updated_at >= '{}')
		""",
		"tipos": ['Int64', 'Int64', str, str, float, 'Int64', str, 'Int64', str, str, str, 'Int64', str, str, 'Int64', 'Int64', 'Int64', str, str, str, str, float, 'Int64', str, str, str, str, float, float, float, float, float, float, float, float, str, bool, 'Int64', str, str]
	},
	{
		"tabla": "formula/",
		"esquema": "/ryd/tech/ryd/",
		"zona": "zona-crudos",
		"query": """SELECT	FORMULA.prod_formula_id,
							FORMULA.code,
							FORMULA.product_id,
							PRODUCT.name as 'product_name',
							PRODUCT.name_en as 'product_name_en',
							FORMULA.prod_formula_model_id,
							PFM.name as 'prod_formula_model_name',
							PFM.name_en as 'prod_formula_model_name_en',
							FORMULA.prod_process_type_id,
							PPT.name as 'prod_process_type_name',
							PPT.name_en as 'prod_process_type_name_en',
							FORMULA.prod_formula_previous_id,
							PREVIOUS.code as 'prod_formula_previous_code',
							FORMULA.version,
							FORMULA.dilution,
							FORMULA.category,
							FORMULA.spicy,
							FORMULA.water_treatment,
							FORMULA.water_treatment_en,
							FORMULA.sanitizing_category,
							FORMULA.sanitizing_category_en,
							FORMULA.max_sanitation_frenquency,
							FORMULA.max_sanitation_frenquency_en,
							FORMULA.inactivity_time,
							FORMULA.inactivity_time_en,
							FORMULA.agitation,
							FORMULA.agitation_en,
							FORMULA.instructions,
							FORMULA.instructions_en,
							FORMULA.due_date,
							FORMULA.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM ryd.prod_formula as FORMULA
							LEFT JOIN market.product PRODUCT on PRODUCT.product_id = FORMULA.product_id
							LEFT JOIN ryd.prod_formula_model PFM ON PFM.prod_formula_model_id = FORMULA.prod_formula_model_id
							LEFT JOIN ryd.prod_process_type PPT ON PPT.prod_process_type_id = FORMULA.prod_process_type_id
							LEFT JOIN ryd.prod_formula PREVIOUS ON PREVIOUS.prod_formula_id = FORMULA.prod_formula_previous_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = FORMULA.status_id
		WHERE (FORMULA.updated_at IS NULL AND FORMULA.created_at >= '{}' ) OR (FORMULA.updated_at IS NOT NULL AND FORMULA.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, 'Int64', str, str, 'Int64', str, str, 'Int64', str, str, 'Int64', str, 'Int64', 'Int64', str, bool, str, str, str, str, str, str, str, str, str, str, str, str, 'datetime64[ns]', 'Int64', str, str]
	},
	{
		"tabla": "formula_control/",
		"esquema": "/ryd/tech/ryd/",
		"zona": "zona-crudos",
		"query": """SELECT	FORMULA_C.prod_formula_control_id,
							FORMULA_C.prod_formula_id,
							FORMULA.code as 'prod_formula_code',
							FORMULA_C.description,
							FORMULA_C.description_en,
							FORMULA_C.version,
							FORMULA_C.recorded_at,
							FORMULA_C.recorded_user_id,
							CONCAT(RECORDED_PERSON.name," ", RECORDED_PERSON.surname) AS "recorded_user_name"
						FROM ryd.prod_formula_control as FORMULA_C
							LEFT JOIN ryd.prod_formula FORMULA ON FORMULA.prod_formula_id = FORMULA_C.prod_formula_id
							LEFT JOIN common.`user` RECORDED_USER ON FORMULA_C.recorded_user_id = RECORDED_USER.user_id
								LEFT JOIN common.person RECORDED_PERSON ON RECORDED_PERSON.person_id = RECORDED_USER.person_id
		""",
		"tipos": ['Int64', 'Int64', str, str, str, 'Int64', 'datetime64[ns]', 'Int64', str]
	},
	{
		"tabla": "formula_detail/",
		"esquema": "/ryd/tech/ryd/",
		"zona": "zona-crudos",
		"query": """SELECT	FORMULA_D.prod_formula_detail_id,
							FORMULA_D.prod_formula_id,
							FORMULA.code AS 'prod_formula_code',
							FORMULA_D.section_id,
							SECTION.name as 'section_name',
							SECTION.name_en as 'section_name_en',
							FORMULA_D.field_id,
							FIELD.name AS 'field_name',
							FIELD.name_en AS 'field_name_en',
							FORMULA_D.min_value,
							FORMULA_D.min_value_en,
							FORMULA_D.target_value,
							FORMULA_D.target_value_en,
							FORMULA_D.max_value,
							FORMULA_D.max_value_en,
							FORMULA_D.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM ryd.prod_formula_detail as FORMULA_D
							LEFT JOIN ryd.prod_formula FORMULA ON FORMULA.prod_formula_id = FORMULA_D.prod_formula_id
							LEFT JOIN bpm.section SECTION ON SECTION.section_id = FORMULA_D.section_id
							LEFT JOIN bpm.field FIELD ON FIELD.field_id = FORMULA_D.field_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = FORMULA_D.status_id
		WHERE (FORMULA_D.updated_at IS NULL AND FORMULA_D.created_at >= '{}' ) OR (FORMULA_D.updated_at IS NOT NULL AND FORMULA_D.updated_at >= '{}')
		""",
		"tipos": ['Int64', 'Int64', str, 'Int64', str, str, 'Int64', str, str, str, str, str, str, str, str, 'Int64', str, str]
	},
	{
		"tabla": "formula_section/",
		"esquema": "/ryd/tech/ryd/",
		"zona": "zona-crudos",
		"query": """SELECT	FORMULA_S.prod_formula_id,
							FORMULA.code as 'prod_formula_code',
							FORMULA_S.section_id,
							SECTION.name as 'section_name',
							SECTION.name_en as 'section_name_en',
							FORMULA_S.description,
							FORMULA_S.description_en
						FROM ryd.prod_formula_section as FORMULA_S
							LEFT JOIN ryd.prod_formula FORMULA ON FORMULA.prod_formula_id = FORMULA_S.prod_formula_id
							LEFT JOIN bpm.section SECTION ON SECTION.section_id = FORMULA_S.section_id
		WHERE (FORMULA_S.updated_at IS NULL AND FORMULA_S.created_at >= '{}' ) OR (FORMULA_S.updated_at IS NOT NULL AND FORMULA_S.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, 'Int64', str, str, str, str]
	},
	{
		"tabla": "ingredient/",
		"esquema": "/ryd/tech/ryd/",
		"zona": "zona-crudos",
		"query": """SELECT	INGREDIENT_D.ingredient_id,
							INGREDIENT.code,
							INGREDIENT.name,
							INGREDIENT.name_en,
							INGREDIENT.description,
							INGREDIENT.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en',
							INGREDIENT_D.supplier_id,
							SUPPLIER.name as 'supplier_name'
						FROM ryd.ingredient_supplier AS INGREDIENT_D
							LEFT JOIN ryd.ingredient INGREDIENT ON INGREDIENT_D.ingredient_id = INGREDIENT.ingredient_id
							LEFT JOIN common.supplier SUPPLIER ON SUPPLIER.supplier_id = INGREDIENT_D.supplier_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = INGREDIENT_D.status_id
		WHERE (INGREDIENT_D.updated_at IS NULL AND INGREDIENT_D.created_at >= '{}' ) OR (INGREDIENT_D.updated_at IS NOT NULL AND INGREDIENT_D.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, str, str, str, 'Int64', str, str, 'Int64', str]
	},
	{
		"tabla": "ingredient_document/",
		"esquema": "/ryd/tech/ryd/",
		"zona": "zona-crudos",
		"query": """SELECT	ID.ingredient_document_id,
							ID.ingredient_id,
							INGREDIENT.name as 'ingredient_name',
							INGREDIENT.name_en as 'ingredient_name_en',
							ID.file_type_id,
							FT.name as 'file_type_name',
							FT.name_en as 'file_type_name_en',
							ID.url_document,
							ID.file_name
						FROM ryd.ingredient_document as ID
							LEFT JOIN ryd.ingredient INGREDIENT ON ID.ingredient_id = INGREDIENT.ingredient_id
							LEFT JOIN bpm.file_type FT ON FT.file_type_id = ID.file_type_id
		WHERE (ID.updated_at IS NULL AND ID.created_at >= '{}' ) OR (ID.updated_at IS NOT NULL AND ID.updated_at >= '{}')
		""",
		"tipos": ['Int64', 'Int64', str, str, 'Int64', str, str, str, str]
	},
	{
		"tabla": "prod_cert/",
		"esquema": "/ryd/tech/ryd/",
		"zona": "zona-crudos",
		"query": """SELECT	PROD_CERT.prod_cert_id,
							PROD_CERT.name,
							PROD_CERT.name_en
						FROM ryd.prod_cert AS PROD_CERT
		""",
		"tipos": ['Int64', str, str]
	},
	{
		"tabla": "regulation/",
		"esquema": "/ryd/tech/ryd/",
		"zona": "zona-crudos",
		"query": """SELECT	REGULATION.regulation_id,
							REGULATION.name,
							REGULATION.name_en,
							REGULATION.type_regulation_id,
							TP.name AS 'type_regulation_name',
							TP.name_en AS 'type_regulation_name_en',
							REGULATION.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM ryd.regulation as REGULATION
							LEFT JOIN ryd.type_regulation TP ON REGULATION.type_regulation_id = TP.type_regulation_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = REGULATION.status_id
		WHERE (REGULATION.updated_at IS NULL AND REGULATION.created_at >= '{}' ) OR (REGULATION.updated_at IS NOT NULL AND REGULATION.updated_at >= '{}')
		""",
		"tipos": ['Int64', str, str, 'Int64', str, str, 'Int64', str, str]
	},
	{
		"tabla": "regulation_detail/",
		"esquema":"/ryd/tech/ryd/",
		"zona":"zona-crudos",
		"query": """SELECT	REGULATION_DETAIL.regulation_detail_id,
							REGULATION_DETAIL.regulation_id,
							REGULATION.name as 'regulation_name',
							REGULATION.name_en as 'regulation_name_en',
							REGULATION.type_regulation_id,
							TP.name as 'type_regulation_name',
							TP.name_en as 'type_regulation_name_en',
							REGULATION_DETAIL.technological_function_id,
							TF.name AS 'technological_function_name',
							TF.name_en AS 'technological_function_name_en',
							REGULATION_DETAIL.ingredient_id,
							INGREDIENT.name as 'ingredient_name',
							INGREDIENT.name_en as 'ingredient_name_en',
							REGULATION_DETAIL.country_id,
							COUNTRY.name AS 'country_name',
							COUNTRY.name_en AS 'country_name_en',
							REGULATION_DETAIL.product_category_id,
							PC.name as 'product_category_name',
							PC.name_en as 'product_category_name_en',
							REGULATION_DETAIL.min,
							REGULATION_DETAIL.max,
							REGULATION_DETAIL.measure_id,
							MEASURE.name as 'measure_name',
							MEASURE.name_en as 'measure_name_en',
							MEASURE.measure_type_id,
							MT.name as 'measure_type_name',
							MT.name_en as 'measure_type_name_en',
							REGULATION_DETAIL.status_id,
							STATUS.name	AS 'status_name',
							STATUS.name_en AS 'status_name_en'
						FROM ryd.regulation_detail as REGULATION_DETAIL
							LEFT JOIN ryd.regulation REGULATION ON REGULATION.regulation_id = REGULATION_DETAIL.regulation_id
								LEFT JOIN ryd.type_regulation TP ON REGULATION.type_regulation_id = TP.type_regulation_id
							LEFT JOIN ryd.technological_function TF ON REGULATION_DETAIL.technological_function_id = TF.technological_function_id
							LEFT JOIN ryd.ingredient INGREDIENT ON INGREDIENT.ingredient_id = REGULATION_DETAIL.ingredient_id
							LEFT JOIN common.country COUNTRY ON COUNTRY.country_id = REGULATION_DETAIL.country_id
							LEFT JOIN market.product_category PC ON REGULATION_DETAIL.product_category_id = PC.product_category_id
							LEFT JOIN common.measure MEASURE ON MEASURE.measure_id = REGULATION_DETAIL.measure_id
								LEFT JOIN common.measure_type MT ON MT.measure_type_id = MEASURE.measure_type_id
							LEFT JOIN common.status STATUS ON STATUS.status_id = REGULATION_DETAIL.status_id
		WHERE (REGULATION_DETAIL.updated_at IS NULL AND REGULATION_DETAIL.created_at >= '{}' ) OR (REGULATION_DETAIL.updated_at IS NOT NULL AND REGULATION_DETAIL.updated_at >= '{}')
		""",
		"tipos": ['Int64', 'Int64', str, str, 'Int64', str, str, 'Int64', str, str, 'Int64', str, str, 'Int64', str, str, 'Int64', str, str, float, float, 'Int64', str, str, 'Int64', str, str, 'Int64', str, str]
	},
	{
		"tabla": "strategy/",
		"esquema": "/ryd/tech/ryd/",
		"zona": "zona-crudos",
		"query": """SELECT	STRATEGY.strategy_id,
							STRATEGY.name,
							STRATEGY.name_en
						FROM ryd.strategy as STRATEGY
		""",
		"tipos": ['Int64', str, str]
	}
]
