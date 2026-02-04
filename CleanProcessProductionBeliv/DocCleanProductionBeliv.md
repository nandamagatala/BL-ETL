# Documentación Técnica - Limpieza
## Fuente: Production Beliv

### 🔎 Origen de datos

|                 |                                              |
|-----------------|----------------------------------------------|
| Fuente          | Transitos_{month}.xlsx (pestaña Production)  |
| Tipo de origen  | Sharepoint                                   |
| Referencia      | <sharepoint>/Supply/15. Tránsitos US         |
| Extracción      | Sí                                           |
| Formato         | xlsx                                         |
| Periodicidad    | Bajo modificación                            |
| Flujo           | [Commercial_ProductionBeliv](https://adb-2702793180102599.19.azuredatabricks.net/jobs/802760113769929/tasks/CleanProcessProductionBeliv?o=2702793180102599) |

### 📔 Lectura de origen

|                        |                                         |
|------------------------|-----------------------------------------|
| Herramienta utilizada  | Logic App                               |
| Horario de extracción  | Bajo modificación                       |
| Periodicidad           | Bajo modificación                       |
| Contenedor             | zona-crudos                             |
| Dirección              | creado_interno/production_beliv/{date}  |

#### Descripción

1. Al momento de llegar un archivo, la Logic App corre automáticamente para llevarlo a zona de crudos

**Referencia Logic Apps**: [Documentación Logic App](https://mariposacbc.sharepoint.com/:w:/r/sites/BelivData/_layouts/15/Doc.aspx?sourcedoc=%7B25FAA8BD-70F2-4042-AA1C-80454FF2CFFE%7D&file=Documentacion%20Logic%20App.docx&action=default&mobileredirect=true&isSPOFile=1&ovuser=e9193073-ba8b-4e38-8647-ba6687270821%2Cpbarahona%40be-liv-externos.com&wdOrigin=TEAMS-MAGLEV.null_ns.rwc&wdExp=TEAMS-TREATMENT&wdhostclicktime=1770227254268&web=1&clickparams=eyJBcHBOYW1lIjoiVGVhbXMtRGVza3RvcCIsIkFwcFZlcnNpb24iOiI0OS8yNjAxMDQwMDkyMyJ9)

### 🫧 Limpieza de la data

|                            |                                          |
|----------------------------|------------------------------------------|
| Lenguaje de programación   |  Python                                  |
| Horario de limpieza        |  Bajo modificación                       |
| Periodicidad               |  Bajo modificación                       |
| Formato de almacenamiento  |  Parquet                                 |
| Contenedor                 |  zona-procesados                         |
| Dirección                  |  creado_interno/production_beliv/{date}  |

#### Descripción

1. Se realiza la instalación de librerías como `azure-blob-storage`.
2. Se obtiene la data cruda de zona de crudos en el path `creado_interno/production_beliv`.
3. Se renombran las columnas del archivo crudo según el mapeo definido más adelante.
4. Se crea la columna `sku_code_custom` en la que entran los códigos de SKU homologados sin ceros a la izquierda.
5. Se obtiene el mes mínimo de producción en el archivo para obtener el mes a colocar en el archivo final, listo para su carga incremental.

```py
# Obtención del mes mínimo para tomar el año del archivo
min_month = df.select(date_format(spark_min(col("production_month")), "yyyy-MM").alias("min_month")).first()["min_month"]

# Limpieza del nombre del archivo para renombrarlo como tránsitos de X mes y de X año
file_name_without_extension = file.strip().split("/")[-1].split(".")[0]
file_name = file_name_without_extension.strip().split("/")[-1].split("_")
file_name = "_".join(file_name).upper()

# Path final en el que se almacenará el parquet
parquet_path = "/".join(file.strip().split("/")[:-1]) + "/" + f"{file_name}_{min_month.split('-')[0]}"
```

5. Al terminar esta limpieza y renombrado de columnas, los archivos limpios se escriben en zona de procesados, en el mismo path de zona de crudos.

### 🖋️ Renombre de columnas

| Nombre original   | Nombre estándar   | Tipo de dato  |
|-------------------|-------------------|---------------|
| Material          | sku_code          | str           |
| Brand             | brand             | str           |
| Description       | sku_description   | str           |
| Product QTY (CS)  | cases             | float         |
| Production Month  | production_month  | date          |
| Source            | region            | str           |
