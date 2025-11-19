diccionario_refresco={
    'report date':['report_date','datetime64[ns]'],             # report_date         # exist
    'distributor':['distributor',str],                          # distributor         # exist
    'company':['company',str],                                  # company             # exist
    # código cliente                                            # client_code         # notexist
    'customer number':['external_client_name',str],             # client_name         # exist
    'customer number - location (key)':['external_address_client',str],  # address_client      # exist
    'tier 2':['external_channel',str],                                   # channel             # exist
    'material - key':['external_sku',str],                      # sku                 # exist
    'material - text':['external_sku_description',str],         # sku_description     # exist
    'ph2 - category':['category',str],                          # category            # exist
    'ph9 - brand':['brand',str],                                # brand               # exist
    # extension de marca                                        # brand_extension     # notexist
    'material - unit volume in ml (key)':['ml_per_unit',float], # ml_per_unit         # exist
    'ph5 - package cont.':['package',str],                      # package             # exist
    # sabor                                                     # flavor              # notexist
    'sales in units':['sales_units',float],                     # sales_units         # exist
    'units per case':['units_per_box',float],                   # units_per_box       # exist
    'sales in cases':['cases_distributor',float],               # cases_distributor   # exist
    'sales local currency':['currency',str],                    # sales               # exist
    'billing doc. date':['sales_date','datetime64[ns]'],        # sales_date          # exist
    # dias hábiles                                              # days_available      # notexist
    # dias transcurridos                                        # days_passed         # notexist
}

diccionario_transmundi={
    'report_date':['report_date','datetime64[ns]'],  # report_date        # new
    'distributor':['distributor',str],               # distributor        # new
    'company':['company',str],                       # company            # exist
    'codcliente':['external_client_code',float],     # client_code        # exist
    'cliente':['external_client_name',str],          # client_name        # exist
    'origen':['external_address_client',str],                 # address_client     # exist
    'tarifa':['external_channel',str],                        # channel            # exist
    'referencia':['external_sku',str],               # sku                # exist
    'descripcion':['external_sku_description',str],  # sku_description    # exist
    'categoria':['category',str],                    # category           # new
    'linea':['brand',str],                           # brand              # exist
    # extensión de marca                             # brand_extension    # notexist
    'familia':['ml_per_unit',str],                   # ml_per_unit        # exist
    # empaque                                        # package            # notexist
    # sabor                                          # flavor             # notexist
    'sum of unidadestotal':['sales_units',float],    # sales_units        # exist
    # unidades por caja                              # units_per_box      # notexist
    'sum of caja':['cases_distributor',float],       # cases_distributor  # exist
    # venta en moneda local                          # sales              # notexist
    'fechafactura':['sales_date','datetime64[ns]'],  # sales_date         # exist
    # dias_habiles                                   # days_available     # notexist
    # dias_transcurridos                             # days_passed        # notexist
    'codvendedor':['vendor_code',float],             # extra              # exist
    'vendedor':['vendor_name',str],                  # extra              # exist
}

diccionario_volio={
    'fecha_reporte':['report_date','datetime64[ns]'], # report_date           # exist
    'distributor':['distributor',str],                # distributor           # new
    'company':['company',str],                        # company               # exist
    # código de cliente                               # client_code           # notexist
    # nombre de cliente                               # client_name           # notexist
    # ubicación                                       # address_client        # notexist
    # canal                                           # channel               # notexist
    'codigo_sku':['external_sku',str],                # sku                   # exist
    'descripción':['external_sku_description',str],   # sku_description       # exist
    # categoria                                       # category              # notexist
    # marca                                           # brand                 # notexist
    'extensión_de_marca':['brand',str],               # brand_extension       # exist
    'tamaño (ml)':['ml_per_unit',float],              # ml_per_unit           # exist
    # empaque                                         # package               # notexist
    # sabor                                           # flavor                # notexist
    'venta (unidades)':['sales_units',int],           # sales_units           # exist
    # unidades por caja                               # units_per_box         # notexist
    # ventas en cajas                                 # cases_distributor     # notexist
    # venta en moneda local                           # sales                 # notexist
    'fecha_venta':['sales_date','datetime64[ns]'],    # sales_date            # exist
    'días hábiles':['days_available',int],            # days_available        # exist
    'días transcurridos':['days_passed',int],         # days_passed           # exist
}

"""
diccionario_corripio={
    #'report_date':['report_date','datetime64[ns]'],                # report_date         # new
    'distributor':['distributor',str],                              # distributor         # new
    'company':['company',str],                                      # company             # exist
    #'canal':['external_channel',str],                                       # channel             # exist
    #'external_sku':['external_sku',str],                           # sku                 # exist
    #'external_sku_description':['external_sku_description',str],   # sku_description     # exist
    'valor':['cases_distributor',float],                            # cases_distributor         # exist
    'fecha':['sales_date','datetime64[ns]'],                        # sales_date          # exist
}
"""

diccionario_corripio={
    'fecha':['sales_date','datetime64[ns]'],                        # sales_date          # exist
    'channel':['external_channel',str],                                        # sales_date          # exist
    'report_date':['report_date','datetime64[ns]'],                 # report_date         # new         ###
    'sales_date':['sales_date','datetime64[ns]'],                   # report_date         # new         ###
    'vendedor':['vendor_seller',str],                                 # vendor_code         # new         ###
    'nombre_vendedor':['seller',str],                          # vendor_name         # exist       ###
    'coordinador_sala':['room_coordinator',str],                    # coordinador_sala    # new         ###*
    'supervisor_sala':['room_supervisor',str],                      # supervisor_sala     # new         ###*
    'zona_venta':['sales_zone',str],                                # zona_venta          # new         ###*
    'categoria':['category',str],                                   # category            # new         ###*
    'distributor':['distributor',str],                              # distributor         # new
    'company':['company',str],                                      # company             # exist
    'codigo_cliente':['external_client_code',str],                  # client_name         # exist       ###
    'nombre_cliente':['external_client_name',str],                  # client_name         # exist       ###
    'codigo_sku':['external_sku',str],                              # sku                 # exist       ###
    'desc_articulo':['external_sku_description',str],               # sku_description     # exist       ###
    'marca':['brand',str],                                          # brand               # exist       ###
    'sabor':['flavor',str],                                         # flavor              # exist       ###
    'fact estadisticas':['fact_statistics',float],                  # sales_units         # exist       ###*
    'cantidad_unidades':['sales_units',float],                      # sales_units         # exist       ###
    'cantidad_cajas':['cases_distributor',float],                   # cases_distributor   # exist       ###
    'ventasmonedalocal':['sales_local_currency',float],             # sales               # exist       ###
    'ventames':['monthly_sales',float],                             # sales               # exist       ###*
    'tipo_articulo':['sku_type',str],                               # tipo_articulo       # new         ###*
    'desc_canal':['channel',str],                                   # desc_canal          # new         ###*
    'cases_distributor':['cases_distributor',float],                # cases_distributor   # exist
}

diccionario_impadoel_historico={
    'fecha_reporte':['report_date','datetime64[ns]'],  # report_date        # exist
    'distribuidor':['distributor',str],                # distributor        # exist
    'company':['company',str],                         # company            # exist
    'codigo_cliente':['external_client_code',str],     # client_code        # exist
    'nombre_cliente':['external_client_name',str],     # client_name        # exist
    # ubicación                                        # address_client     # notexist
    # canal                                            # channel            # notexist
    'codigo_sku':['external_sku',str],                 # sku                # exist
    'descripcion':['external_sku_description',str],    # sku_description    # exist
    # categoría                                        # category           # notexist
    # marca                                            # brand              # notexist
    # extensión de marca                               # brand_extension    # notexist
    # tamaño (ml)                                      # ml_per_unit        # notexist
    # empaque                                          # package            # notexist
    # sabor                                            # flavor             # notexist
    # venta (unidades)                                 # sales_units        # notexist
    # unidades por caja                                # units_per_box      # notexist
    'venta_cajas':['cases_distributor',float],         # cases_distributor        # exist
    'venta_moneda_local':['sales_local_currency',float],   # sales              # exist
    'fecha_venta':['sales_date','datetime64[ns]'],     # sales_date         # exist
    # dias hábiles                                     # days_available     # notexist
    # dias transcurridos                               # days_passed        # notexist
}

diccionario_impadoel={
    'report_date':['report_date','datetime64[ns]'],     # report_date          # new
    'distributor':['distributor',str],                  # distributor          # new
    'company':['company',str],                          # company              # exist
    'no cliente':['external_client_code',str],          # client_code          # exist
    'nbr cliente':['external_client_name',str],         # client_name          # exist
    'descripcion':['route_description',str],            # sku_description      # exist
    'descripcion.1':['route_dtt_description',str],      # sku_description      # exist
    'ruta dtt':['route_dtt',str],                       # route                # exist
    'ruta':['route',str],                               # route                # exist
    # ubicación                                         # address_client       # notexist
    # canal                                             # channel              # notexist
    #"articulo"   :['external_sku',str],                # sku                  # exist
    'articulo':['external_sku_description',str],        # sku_description      # exist
    # extensión de marca                                # category             # notexist
    'nbr marca':['brand',str],                          # brand                # exist
    # tamaño (ml)                                       # brand_extension      # notexist
    # empaque                                           # ml_per_unit          # notexist
    # sabor                                             # package              # notexist
    # flavor                                            # flavor               # notexist
    'venta real(u)':['sales_units',float],              # sales_units          # exist
    # unidades por caja                                 # units_per_box        # notexist
    # sales cases                                       # cases_distributor    # notexist
    'venta real($)':['sales_local_currency',float],     # sales                # exist
    'sales_date':['sales_date','datetime64[ns]'],       # sales_date           # exist
    # dias hábiles                                      # days_available       # notexist
    # dias transcurridos                                # days_passed          # notexist
    # nuevos                                            #
    'cia'             :['cia',str],                     # new
    'marca'           :['brand',str],                   # new
    'vendedor'        :['seller',str],                  # new
    'nbr. vendedor'   :['nbr_vendedor',str],            # new
    'venta neta(u)'   :['venta_neta_u',str],            # new
    'venta neta($)'   :['venta_neta_d',str],            # new
    'venta bruta(u)'  :['venta_bruta_u',str],           # new
    'venta bruta($)'  :['venta_bruta_d',str],           # new
    'impa oferta(u)'  :['impa_oferta_u',str],           # new
    'prove oferta(u)' :['prove_oferta_u',str],          # new
    'descto prove(u)' :['descto_prove_u',str],          # new
    'descto prove(%)' :['descto_prove_p',str],          # new
    'nombre_cia'      :['cia_name',str],                # new
    'anio'            :['year',str],                    # new
    'mes'             :['month',str],                   # new
    'dia'             :['day',str],                     # new
    'semana'          :['week',str],                    # new
    'ruc'             :['ruc',str],                     # new
    'upc'             :['upc',str],                     # new
    'ean'             :['ean',str],                     # new
    'area'            :['area',str],                    # area               # new
    'sucursal cliente':['external_client_office',str],  # client_branch      # new
    'no cliente'      :['external_client_code',str],    # client_code        # new
    'cliente'         :['external_client_name',str],    # client_name        # new
    'tipo cliente'    :['external_client_type',str],    # client_type        # new
    'no arti impa'    :['external_sku',str],            # external_skuv      # new
}

diccionario_feduro={
    'report date':['report_date','datetime64[ns]'],    # report_date         # exist
    'distributor':['distributor',str],                 # distributor         # exist
    'company':['company',str],                         # company             # exist
    # código cliente                                   # client_code         # notexist
    #'customer number':['external_client_name',str],   # client_name         # exist
    #'tier 2':['external_channel',str],                         # channel             # exist
    'codigo producto':['external_sku',str],            # sku                 # exist
    'sku nombre':['external_sku_description',str],     # sku_description     # exist
    #'ph2 - category':['category',str],                # category            # exist
    'marcas productos':['brand',str],                  # brand               # exist
    # extension de marca                               # brand_extension     # notexist
    #'ph5 - package cont.':['package',str],            # package             # exist
    # sabor                                            # flavor              # notexist
    'u_fact':['cases_distributor',float],              # sales_units         # exist
    #'units per case':['units_per_box',float],         # units_per_box       # exist
    #'sales in cases':['cases_distributor',float],     # cases_distributor   # exist
    #'sales local currency':['currency',str],          # sales               # exist
    'montoventas':['sales_local_currency',float],      # sales               # exist
    'fecha':['sales_date','datetime64[ns]'],           # sales_date          # exist
    'casa contable':['casa_contable',str],             # sales_date          # exist
    'categoria producto':['category',str],   # sales_date          # exist
}

diccionario_kasim={
    'report_date':['report_date','datetime64[ns]'],       # sales_date          # exist
    'sales_date':['sales_date','datetime64[ns]'],         # report_date         # exist
    'distributor':['distributor',str],                    # distributor         # exist
    'company':['company',str],                            # company             # exist
    # código cliente                                      # client_code         # notexist
    #'customer number':['external_client_name',str],      # client_name         # exist
    #'tier 2':['external_channel',str],                            # channel             # exist
    'sku':['external_sku',str],                           # sku                 # exist
    'sku_description':['external_sku_description',str],   # sku_description     # exist
    #'ph2 - category':['category',str],                   # category            # exist
    #'marcas productos':['brand',str],                    # brand               # exist
    # extension de marca                                  # brand_extension     # notexist
    #'ph5 - package cont.':['package',str],               # package             # exist
    # sabor                                               # flavor              # notexist
    'cases_distributor':['cases_distributor',float],      # sales_units         # exist
    #'units per case':['units_per_box',float],            # units_per_box       # exist
    'flavor':['flavor',str],                              # flavor              # exist
    'size':['size',str],                                  # size                # exist
    'category':['category',str],                          # category            # exist
    'external_address_client':['external_address_client',str],              # address_client      # exist
    'month':['sales_local_currency',str],                 # sales               # exist
    'days_elapsed':['sales_date',int],                    # sales_date          # exist
    'business_days':['business_days',int],                # sales_date          # exist
}

diccionario_kasim_v2 = {
    "sku code": ["external_sku", str],
    "sku description": ["external_sku_description", str],
    "sales date": ["sales_date", "datetime64[ns]"],
    "sales cases": ["cases_distributor", float],
    "client code": ["external_client_code", str],
    "client name": ["external_client_name", str],
}

diccionario_iberia={
    'report_date':['report_date','datetime64[ns]'],         # report_date       # exist
    'distributor':['distributor',str],                      # distributor       # exist
    'company':['company',str],                              # company           # exist
    'description':['external_sku_description',str],         # sales_units       # exist
    'code':['external_sku',str],                            # sales_units       # exist
    '1 month qty shipped this':['cases_distributor',float], # sales_date        # exist
    '1 month inv qty (on hand) this':['inventory',float],   # sales             # exist
    'salesdate':['sales_date','datetime64[ns]'],            # sales_date        # exist
    'original_company':['original_company',str],            # sales_date        # exist
}

diccionario_iberia_v2 = {
    "date[date]": ["sales_date", "datetime64[ns]"],
    "product nbr[coproduct]": ["external_sku", str],
    "product description[product]": ["external_sku_description", str],
    "original company": ["original_company", str],
    "qty shipped": ["cases_distributor", int],
}

diccionario_islena={
    'report_date':['report_date','datetime64[ns]'],      # report_date       # exist
    'distributor':['distributor',str],                   # distributor       # exist
    'sku_code':['external_sku',str],                     # sku               # exist
    'sku_description':['external_sku_description',str],  # sku_description   # exist
    'sales_cases':['cases_distributor',float],           # sales_date        # exist
    'sales_date':['sales_date','datetime64[ns]'],        # sales_date        # exist
    'company':['company',str],                           # sales_date        # exist
}

diccionario_merica={
    'report_date':['report_date','datetime64[ns]'],     # report_date         # exist
    'distribuidor':['distributor',str],                 # distributor         # exist
    'codigo_cliente':['external_client_code',str],      # client_code         # exist
    'nombre_cliente':['external_client_name',str],      # client_name         # exist
    'codigo_sku':['external_sku',str],                  # sku                 # exist
    'sku_descripcion':['external_sku_description',str], # sku_description     # exist
    'venta_unidades':['sales_units',float],             # sales_units         # exist
    'venta_cajas':['cases_distributor',float],          # cases_distributor   # exist
    'venta_moneda_local':['sales_local_currency',float],  # sales             # exist
    'fecha_venta':['sales_date','datetime64[ns]'],      # sales_date          # exist
    'company':['company',str],                          # compay              # exist
    'original_company':['original_company',str],        # original_company    # exist
    'delegacion':["delegation", str]                    # delegation          # exist
}

diccionario_gepp ={
    "distributor"       : ["distributor",str],
    "sku_code"          : ["external_sku",str],
    "sku_description"   : ["external_sku_description",str],
    "sales_cases"       : ["cases_distributor",float],
    "sales_date"        : ["sales_date","datetime64[ns]"],
    "company"           : ["company",str],
    'report_date'       : ['report_date','datetime64[ns]']
}

diccionario_concentrados={
    'report_date'       : ['report_date','datetime64[ns]'],
    'company'           : ['company',str],                  
    'distributor'       : ['distributor',str],
    'client_code'       : ['external_client_code',str],
    'client_name'       : ['external_client_name',str],
    'location'          : ['location',str],
    'channel'           : ['external_channel',str],
    'sku_code'          : ['external_sku',str],
    'sku_description'   : ['external_sku_description',str],
    'sales_units'       : ['sales_units',float],
    'sales_cases'       : ['cases_distributor',float],
    'currency'          : ['currency',float],
    'invoice value'     : ['sales_local_currency',float],
    'sales_date'        : ['sales_date', 'datetime64[ns]']
}
