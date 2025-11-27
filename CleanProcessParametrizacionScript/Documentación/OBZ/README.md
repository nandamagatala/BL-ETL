# Documentación Técnica - Limpieza
## Fuente: OBZ

### 🔎 Origen de datos

|||
|--------------|-----------------------------------------------------------------------|
| Fuente       | OBZ 2.0.xlsx|
| Tipo de origen       | Sharepoint |
| Referencia       | [OBZ 2.0.xlsx](https://mariposacbc.sharepoint.com/:x:/s/Be-Finance/EVooUHZeIC1Dq2eTRTwahIUB5IqXP62hPPO4FmG3FmzHqg?e=xYERDh)|
| Extracción   | Si |
| Formato      | Excel |
| Periodicidad | Bajo modificación |
| Flujo        | Transversal_CargaLotesParametrizacion |

### 📔 Extracción de origen

|              |                                                                       |
|--------------|-----------------------------------------------------------------------|
| Herramienta utilizada       | Logic App                                              |
| Horario de extracción       | Bajo modificación                                      |
| Periodicidad                | Bajo modificación                                      |

#### Descripción

1. Se utlizó Logic Apps para su ingesta, esta información se lee en LAGetSharepointBeFinance

**Referencia Logic Apps:** [Documentación Logic Apps](https://mariposacbc.sharepoint.com/:w:/r/sites/BelivData/Shared%20Documents/DATA/DATA/Documentaci%C3%B3n%20Logic%20App/Documentacion%20Logic%20App.docx?d=w25faa8bd70f24042aa1c80454ff2cffe&csf=1&web=1&e=qvIbxb)

### Limpieza de la data

|||
|--------------|-----------------------------------------------------------------------|
| Lenguaje de programación       |  Python                                             |
| Horario de limpieza            |  Bajo modificación                                  |
| Periodicidad                   |  Bajo modificación                                  |
| Formato de almacenamiento      |  Parquet                                            |

#### Descripción

1. Lee el archivo fuente en formato Excel
2. Aplica `skiprows` en opciones de lectura.
3. Limpia valores: reemplaza `nan`, `None`, `"nan"` y vacíos por `NULL`.
4. Limpia strings: aplica `strip()` a todas las columnas tipo texto.
5. Renombra columnas en `rename_columns`.
6. Genera el path de salida combinando contenedor, ruta y fecha.
7. Guarda el DataFrame limpio en Blob Storage en parquet.
8. Registra en el log que el archivo se procesó (o falló) con fecha/hora.

#### Configuración del JSON
```json
"OBZ 2.0": {
        "OBZ 2.0": {
            "in_container": "zona-crudos",
            "in_path": "creado_interno/base_obz_beliv/",
            "in_date": true,
            "in_file_name": "OBZ 2.0.xlsx",
            "format": "xlsx",
            "sheet": "OBZ 2.0",
            "read_options": {
              "skiprows":[0]
            },
            "rename_columns":[
              ["[R3]\n Cost Center - Order", "r3_ceco_order_code", "string"],
              ["[PS4] \nCost Center - Order", "s4_ceco_order_code", "string"],
              ["Ceco nuevos \"x\"", "ceco_code", "string"],
              ["Ordenes nuevas \"x\"", "ceco_order_code", "string"],
              ["Nombre ceco nuevo", "ceco_name", "string"],
              ["Nombre orden nueva", "ceco_order_name", "string"],
              ["Espejo Ops", "mirror_ops", "string"],
              ["Company code", "organization_code", "string"],
              ["[R3] Company Entity", "r3_entity_code", "string"],
              ["[PS4] Company Entity", "entity_code", "string"],
              ["Currency", "currency_code", "string"],
              ["Co. Invoice name", "organization_invoice_name", "string"],
              ["Company country", "country", "string"],
              ["Business Unit", "businnes_unit", "string"],
              ["Type", "type", "string"],
              ["Area", "area", "string"],
              ["Sub-area", "sub_area", "string"],
              ["Cliente code", "client_code_custom", "string"],
              ["Material (sku)", "sku_code_custom", "string"],
              ["ID", "id", "string"],
              ["Comentario", "comment", "string"],
              ["Uso", "use", "string"]
            ],
            "select_columns": true,
            "historical": false,
            "out_container": "zona-procesados",
            "out_path": "creado_interno/base_obz_beliv/obz/",
            "out_date": true,
            "out_name": "obz2.parquet",
            "required_columns": true,
            "table": "beliv_prd.financial.obz",
            "primary_columns": "id",
            "write_mode": "overwrite",
            "pipeline_name": "OBZ",
            "sql_scs": [
                [
                    "Se crearon los siguientes registros: ",
                    "SELECT * FROM beliv_prd.financial.obz LIMIT 10;"
                ]
            ]
        }
    }
```


### Renombre de columnas

| Nombre original               | Nombre estándar            |
|-------------------------------|----------------------------|
| [R3] Cost Center - Order      | r3_ceco_order_code         |
| [PS4] Cost Center - Order     | s4_ceco_order_code         |
| Ceco nuevos "x"               | ceco_code                  |
| Ordenes nuevas "x"            | ceco_order_code            |
| Nombre ceco nuevo             | ceco_name                  |
| Nombre orden nueva            | ceco_order_name            |
| Espejo Ops                    | mirror_ops                 |
| Company code                  | organization_code          |
| [R3] Company Entity           | r3_entity_code             |
| [PS4] Company Entity          | entity_code                |
| Currency                      | currency_code              |
| Co. Invoice name              | organization_invoice_name  |
| Company country               | country                    |
| Business Unit                 | businnes_unit              |
| Type                          | type                       |
| Area                          | area                       |
| Sub-area                      | sub_area                   |
| Cliente code                  | client_code_custom         |
| Material (sku)                | sku_code_custom            |
| ID                            | id                         |
| Comentario                    | comment                    |
| Uso                           | use                        |

### Comentarios
