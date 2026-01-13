# Documentación Técnica - Limpieza
## Fuente: PowerMyAnalytics - Amazon ADS

### 🔎 Origen de datos

|||
|--------------|-----------------------------------------------------------------------|
| Fuente Amazon Ads     | Amazon_Ads_*.csv|
| Fuente Amazon Seller Sales    | Amazon_Seller_Sales*.csv|
| Fuente Amazon Seller Order    | Amazon_Seller_Orders*.csv|
| Fuente Amazon Seller Sales By Asin    | Amazon_Seller_Sales_By_Asin*.csv|
| Tipo de origen       | FTP |
| Referencia       | https://hub.powermyanalytics.com/organizations/YE2JM86ahB6AvbzeGfWj/integrations/exports/ftp|
| Extracción   | Si |
| Formato      | csv |
| Periodicidad | Diaria - 7:45 a.m. |
| Flujo        | Comercial_PowerMyAnalytics |

### 📔 Extracción de origen

|              |                                                                       |
|--------------|-----------------------------------------------------------------------|
| Herramienta utilizada       | PowerMyAnalytics                                              |
| Horario de extracción       | 6:00 a.m.                                      |
| Periodicidad                | Diaria                                      |

#### Descripción

1. Se utlizó Power My Analytics para descarga desde la sftp.

**Referencia PowerMyAnalytics:** [sftpcontaineraz](https://hub.powermyanalytics.com/organizations/YE2JM86ahB6AvbzeGfWj/integrations/exports/ftp)

### Limpieza de la data

|||
|--------------|-----------------------------------------------------------------------|
| Lenguaje de programación       |  Python                                             |
| Horario de limpieza            |  7:45 a.m.                                  |
| Periodicidad                   |  Diario                                  |
| Formato de almacenamiento      |  Parquet                                            |

#### Descripción

1. Lee el archivo fuente en formato csv
2. Aplica `skiprows` en opciones de lectura.
3. Limpia valores: reemplaza `nan`, `None`, `"nan"` y vacíos por `NULL`.
4. Renombra columnas en `rename_columns`.
5. Genera el path de salida combinando contenedor, ruta y fecha.
6. Guarda el DataFrame limpio en Blob Storage en parquet.
7. Registra en el log que el archivo se procesó (o falló) con fecha/hora.

### Renombre de columnas

#### Tabla: beliv_prd.syndicated_data.amazon_ads

| Nombre de columna en tabla | Nombre de columna reporte FTP |
|----------------------------|-------------------------------|
| sales                      | amazon_sales                  |
| orders                     | amazon_orders                 |
| ctr                        | amazon_ctr                    |
| cpc                        | amazon_cpc                    |
| roas                       | amazon_roas                   |
| acos                       | amazon_acos                   |
| addtocart                  | amazon_addToCart              |
| addtocartclicks            | amazon_addToCartClicks        |
| addtocartviews             | amazon_addToCartViews         |
| asin                       | amazon_asin                   |
| brandedsearches            | amazon_brandedSearches        |
| campaignid                 | amazon_campaignId             |
| campaignname               | amazon_campaignName           |
| clicks                     | amazon_clicks                 |
| cost                       | amazon_cost                   |
| date                       | amazon_date                   |
| impressions                | amazon_impressions            |
| sku                        | amazon_sku                    |
| state                      | amazon_state                  |
| status                     | amazon_status                 |
| report_date                | amazon_date                   |
| ingest_date                | N/A                           |

#### Tabla: beliv_prd.syndicated_data.amazon_seller_orders

| Nombre de columna en tabla | Nombre de columna reporte FTP     |
|----------------------------|-----------------------------------|
| order_total                | amazonmws_order_total             |
| sales_channel_name         | amazonmws_sales_channel_name      |
| order_item_id              | amazonmws_order_item_id           |
| in                         | amazonmws_in                      |
| is_business_order          | amazonmws_is_business_order       |
| item_price                 | amazonmws_item_price              |
| item_promotion_discount    | amazonmws_item_promotion_discount |
| item_tax                   | amazonmws_item_tax                |
| last_updated_date          | amazonmws_last_updated_date       |
| number_of_items            | amazonmws_number_of_items         |
| order_status               | amazonmws_order_status            |
| original_order_id          | amazonmws_original_order_id       |
| parent_asin                | amazonmws_parent_asin             |
| product_name               | amazonmws_product_name            |
| promotion_ids              | amazonmws_promotion_ids           |
| ty                         | amazonmws_ty                      |
| sales_channel              | amazonmws_sales_channel           |
| ship_city                  | amazonmws_ship_city               |
| ship_country               | amazonmws_ship_country            |
| ship_postal_code           | amazonmws_ship_postal_code        |
| ship_state                 | amazonmws_ship_state              |
| shipping_price             | amazonmws_shipping_price          |
| shipping_tax               | amazonmws_shipping_tax            |
| report_date                | amazonmws_date                    |
| ingest_date                | N/A                               |

#### Tabla: beliv_prd.syndicated_data.amazon_seller_sales

| Nombre de columna en tabla                          | Nombre de columna reporte FTP                          |
|-----------------------------------------------------|--------------------------------------------------------|
| sales_average_sales_per_order_item_amount           | amazonmws_sales_averagesalesperorderitem_amount        |
| sales_average_selling_price_amount                  | amazonmws_sales_averagesellingprice_amount             |
| sales_average_units_per_order_item                  | amazonmws_sales_averageunitsperorderitem               |
| traffic_order_item_session_percentage               | amazonmws_traffic_orderitemsessionpercentage           |
| traffic_order_item_session_percentage_b2_b          | amazonmws_traffic_orderitemsessionpercentageb2b        |
| traffic_unit_session_percentage                     | amazonmws_traffic_unitsessionpercentage                |
| traffic_unit_session_percentage_b2_b                | amazonmws_traffic_unitsessionpercentageb2b             |
| avg_traffic_average_offer_count                     | amazonmws_avg_traffic_averageoffercount                |
| marketplace_id                                      | amazonmws_marketplace_id                               |
| sales_average_sales_per_order_item_b2_b_amount      | amazonmws_sales_averagesalesperorderitemb2b_amount     |
| sales_average_sales_per_order_item_b2_b_currency_code | amazonmws_sales_averagesalesperorderitemb2b_currencycode |
| sales_average_sales_per_order_item_currency_code    | amazonmws_sales_averagesalesperorderitem_currencycode  |
| sales_average_selling_price_b2_b_amount             | amazonmws_sales_averagesellingpriceb2b_amount          |
| sales_average_selling_price_b2_b_currency_code      | amazonmws_sales_averagesellingpriceb2b_currencycode    |
| sales_average_selling_price_currency_code           | amazonmws_sales_averagesellingprice_currencycode       |
| sales_average_units_per_order_item_b2_b             | amazonmws_sales_averageunitsperorderitemb2b            |
| sales_claims_amount_amount                          | amazonmws_sales_claimsamount_amount                    |
| sales_claims_amount_currency_code                   | amazonmws_sales_claimsamount_currencycode              |
| sales_claims_granted                                | amazonmws_sales_claimsgranted                          |
| sales_ordered_product_sales_b2_b_amount             | amazonmws_sales_orderedproductsalesb2b_amount          |
| sales_ordered_product_sales_b2_b_currency_code      | amazonmws_sales_orderedproductsalesb2b_currencycode    |
| sales_ordered_product_sales_amount                  | amazonmws_sales_orderedproductsales_amount             |
| sales_ordered_product_sales_currency_code           | amazonmws_sales_orderedproductsales_currencycode       |
| sales_orders_shipped                                | amazonmws_sales_ordersshipped                          |
| sales_refund_rate                                   | amazonmws_sales_refundrate                             |
| sales_shipped_product_sales_amount                  | amazonmws_sales_shippedproductsales_amount             |
| sales_shipped_product_sales_currency_code           | amazonmws_sales_shippedproductsales_currencycode       |
| sales_total_order_items                             | amazonmws_sales_totalorderitems                        |
| sales_total_order_items_b2_b                        | amazonmws_sales_totalorderitemsb2b                     |
| sales_units_ordered                                 | amazonmws_sales_unitsordered                           |
| sales_units_ordered_b2_b                            | amazonmws_sales_unitsorderedb2b                        |
| sales_units_refunded                                | amazonmws_sales_unitsrefunded                          |
| sales_units_shipped                                 | amazonmws_sales_unitsshipped                           |
| traffic_average_offer_count                         | amazonmws_traffic_averageoffercount                    |
| traffic_average_parent_items                        | amazonmws_traffic_averageparentitems                   |
| traffic_browser_page_views                          | amazonmws_traffic_browserpageviews                     |
| traffic_browser_page_views_b2_b                     | amazonmws_traffic_browserpageviewsb2b                  |
| traffic_browser_sessions                            | amazonmws_traffic_browsersessions                      |
| traffic_browser_sessions_b2_b                       | amazonmws_traffic_browsersessionsb2b                   |
| traffic_buy_box_percentage                          | amazonmws_traffic_buyboxpercentage                     |
| traffic_buy_box_percentage_b2_b                     | amazonmws_traffic_buyboxpercentageb2b                  |
| traffic_feedback_received                           | amazonmws_traffic_feedbackreceived                     |
| traffic_mobile_app_page_views                       | amazonmws_traffic_mobileapppageviews                   |
| traffic_mobile_app_page_views_b2_b                  | amazonmws_traffic_mobileapppageviewsb2b                |
| traffic_mobile_app_sessions                         | amazonmws_traffic_mobileappsessions                    |
| traffic_mobile_app_sessions_b2_b                    | amazonmws_traffic_mobileappsessionsb2b                 |
| traffic_negative_feedback_received                  | amazonmws_traffic_negativefeedbackreceived             |
| traffic_page_views                                  | amazonmws_traffic_pageviews                            |
| traffic_page_views_b2_b                             | amazonmws_traffic_pageviewsb2b                         |
| traffic_received_negative_feedback_rate             | amazonmws_traffic_receivednegativefeedbackrate         |
| traffic_sessions                                    | amazonmws_traffic_sessions                             |
| traffic_sessions_b2_b                               | amazonmws_traffic_sessionsb2b                          |
| report_date                                         | amazonmws_date_actual                                  |
| ingest_date                                         | N/A                                                    |

#### Tabla: beliv_prd.syndicated_data.amazon_seller_sales_by_asin

| Nombre de columna en tabla                     | Nombre de columna reporte FTP                   |
|------------------------------------------------|------------------------------------------------|
| traffic_by_asin_unit_session_percentage        | amazonmws_trafficbyasin_unitsessionpercentage   |
| asin                                           | amazonmws_asin                                 |
| parent_asin                                    | amazonmws_parent_asin                          |
| sales_by_asin_ordered_product_sales_amount     | amazonmws_salesbyasin_orderedproductsales_amount |
| sales_by_asin_total_order_items                | amazonmws_salesbyasin_totalorderitems          |
| sales_by_asin_units_ordered                    | amazonmws_salesbyasin_unitsordered             |
| title                                          | amazonmws_title                                |
| traffic_by_asin_browser_page_views             | amazonmws_trafficbyasin_browserpageviews       |
| traffic_by_asin_browser_page_views_percentage  | amazonmws_trafficbyasin_browserpageviewspercentage |
| traffic_by_asin_browser_session_percentage     | amazonmws_trafficbyasin_browsersessionpercentage |
| traffic_by_asin_browser_sessions               | amazonmws_trafficbyasin_browsersessions        |
| traffic_by_asin_buy_box_percentage             | amazonmws_trafficbyasin_buyboxpercentage       |
| traffic_by_asin_mobile_app_page_views          | amazonmws_trafficbyasin_mobileapppageviews     |
| traffic_by_asin_mobile_app_page_views_percentage | amazonmws_trafficbyasin_mobileapppageviewspercentage |
| traffic_by_asin_mobile_app_session_percentage  | amazonmws_trafficbyasin_mobileappsessionpercentage |
| traffic_by_asin_mobile_app_sessions            | amazonmws_trafficbyasin_mobileappsessions      |
| traffic_by_asin_page_views                     | amazonmws_trafficbyasin_pageviews              |
| traffic_by_asin_page_views_percentage          | amazonmws_trafficbyasin_pageviewspercentage    |
| traffic_by_asin_session_percentage             | amazonmws_trafficbyasin_sessionpercentage      |
| traffic_by_asin_sessions                       | amazonmws_trafficbyasin_sessions               |
| report_date                                    | amazonmws_date_actual                          |
| ingest_date                                    | N/A                                            |

### Comentarios

En todas las tablas es un upsert de nuevas filas, a diferencia de todas las tablas que traen un acumulado anual, el Amazon By Asin trae información del dia anterior.
