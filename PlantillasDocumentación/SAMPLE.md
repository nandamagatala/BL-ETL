# Documentación Técnica - Limpieza
## Fuente: IRI UK Market Data

### 🔎 Origen de datos

|                |                                    |
|----------------|------------------------------------|
| Fuente         | dlk-total_market_uk.xlsx           |
| Tipo de origen | Datalake compartido                |
| Referencia     | share/IRI                          |
| Extracción     | Sí                                 |
| Formato        | xlsx                               |
| Periodicidad   | Diaria                             |
| Flujo          | SyndicatedData_IriUKMarketData     |

### 📔 Extracción de origen

|                        |                            |
|------------------------|----------------------------|
| Herramienta utilizada  | Databricks                 |
| Horario de extracción  | 5:45 A.M.                  |
| Periodicidad           | Diaria                     |
| Contenedor             | zona-crudos                |
| Dirección              | iri/uk_market_data/{date}  |

#### Descripción

1. En el flujo SyndicatedData_IriUKMarketData, la primera task es el notebook CopyDataIriUKMarketData.
2. Esta task va a buscar todos los archivos que se encuentren en el Datalake compartido en `share/IRI`, y los mueve a zona de crudos, en `iri/uk_market_data`.
3. La task hace uso de un parámetro a nivel de job, llamado "status", cuyo valor inicial es "stop".

```python
# Flag para detener la ejecución del flujo si no entró información
dbutils.jobs.taskValues.set(key="status", value="stop")
```

4. Al ir a buscar los archivos en `share/IRI`, se itera en una lista con los archivos a mover. Si se encuentran archivos nuevos a mover, el parámetro "status" cambia a "continue" para continuar la ejecución del resto del flujo. Si no se encuentran nuevos archivos no hay necesidad de procesar nada, por lo que el flujo termina con la ejecución de este notebook.

```python
# Iteración sobre los archivos obtenidos de IRI
for file in files:

  # Flag para continuar con la ejecución del flujo
  dbutils.jobs.taskValues.set(key="status", value="continue")

  # Obtención del blob en el storage compartido
  blob_client = azure_connection_beliv.get_blob_client(container=share_container, blob=file)

  # Obtención de las propiedades del archivo, especialmente el archivo de carga
  blob_properties = blob_client.get_blob_properties()
  load_date = blob_properties["last_modified"]

  # Conversión de la fecha del archivo a año, mes y día
  load_date = datetime.strptime(str(load_date), "%Y-%m-%d %H:%M:%S%z").strftime("%Y/%m/%d")

  # Descarga del archivo del storage compartido a memoria
  data = azure_connection.download_in_memory(container=share_container, path=file)

  # Path del archivo a cargar en zona de crudos
  save_path = f"{beliv_path}/{load_date}/{file.split('/')[-1]}"

  # Obtención del blob y subida del archivo a zona de crudos
  blob_client_beliv = azure_connection_beliv.get_blob_client(container=out_container, blob=save_path)
  blob_client_beliv.upload_blob(data, overwrite=True)

  # Eliminación del archivo en el storage compartido luego de copiarse a zona de crudos
  blob_client.delete_blob()
```

5. Cuando termina el ciclo, si el valor de la variable del job llamada "status" es "continue", se sigue la ejecución del flujo, si no, termina aquí.

### 🫧 Limpieza de la data

|                            |                             |
|----------------------------|-----------------------------|
| Lenguaje de programación   |  Python                     |
| Horario de limpieza        |  Bajo modificación          |
| Periodicidad               |  Bajo modificación          |
| Formato de almacenamiento  |  Parquet                    |
| Contenedor                 |  zona-procesados            |
| Dirección                  |  iri/uk_market_data/{date}  |


#### Descripción

1. Se realiza la instalación de librerías como `pandas` y `azure-blob-storage`.
2. Se obtiene la data cruda de zona de crudos en el path `iri/uk_market_data`.
3. Después se realiza el proceso de renombrar las columnas que vienen en el archivo crudo dado un mapeo detallado en la parte de abajo.
4. Los archivos se limpian utilizando una función llamada `add_dataframe_columns` que agrega columnas como `measure`, se calculan columnas como `sales_000_pounds` y `vlume_000_liters` haciendo la conversión de ventas y volumen dividido 1000. Lo más importante que se realiza es el `pivot_table` que convierte la columna "Data Value" en dos columnas diferentes, ya que a veces esta columna puede traer el valor "Volume" y el valor "Value" viene el volumen del SKU o sus ventas en libras esterlinas. Prácticamente permite pasar de tener esto el dataframe A al dataframe B.

| sku_code_custom  | data_value  | number   |
|------------------|-------------|----------|
| A                | Volume      | 355      |
| A                | Value       | 12       |

_Dataframe A_

| sku_code_custom  | volume   | value   |
|------------------|----------|---------|
| A                | 355      | 12      |

_Dataframe B_

```py
# Función que agrega otras columnas necesarias al dataframe
def add_dataframe_columns(df):

  # Cambio de las columnas de "measure" que dicen "Value" a "Sales Pounds"
  df["measure"] = df["measure"].apply(lambda item: item.replace("Value", "Sales Pounds"))

  # Filtramos las filas donde measure es "Sales Pounds"
  df_sales_pounds = df[df["measure"] == "Sales Pounds"].copy()

  # Para obtener los valores de volume, hacemos un pivot
  df_pivot = df.pivot_table(index=["period", "sku_description"], columns="measure", values="sales_pounds").reset_index()

  # Renombramos la columna "sales_pounds" a "sales_000_pounds" y dividimos entre 1000
  df_sales_pounds["sales_000_pounds"] = df_sales_pounds["sales_pounds"] / 1000

  # Eliminamos la columna "sales_pounds"
  df_sales_pounds.drop(columns=["sales_pounds"], inplace=True)

  # Añadimos la columna "volume_000_liters"
  df_pivot["volume_000_liters"] = df_pivot["Volume"] / 1000

  # Nos quedamos solo con las columnas necesarias
  df = df_sales_pounds.merge(df_pivot[["period", "sku_description", "volume_000_liters"]], on=["period", "sku_description"])

  # Eliminación de la columna de medida, que ya no es necesaria
  df = df.drop("measure", axis=1)

  # Cálculo de las ventas en miles por unidades
  df["sales_000_units"] = df["volume_000_liters"] / (df["size_total"] / 1_000)

  # Cálculo del precio promedio en libras esterlinas
  df["avg_price_pounds"] = np.where(df["sales_000_units"] == 0, 0, df["sales_000_pounds"] / df["sales_000_units"])

  # Fecha de creación del reporte y de ingestión de la data
  df["report_date"] = pd.to_datetime(report_date, format='%Y/%m/%d')
  df["ingest_date"] = pd.to_datetime(datetime.today().strftime("%y/%m/%d"), format="%y/%m/%d")

  # Retorno del dataframe con las transformaciones finalizadas
  return df
```

5. Al terminar esta limpieza y renombrado de columnas, los archivos limpios se escriben en zona de procesaos, en el mismo path de zona de crudos.

### 🖋️ Renombre de columnas

| Nombre original   | Nombre estándar     | Tipo de dato |
|-------------------|---------------------|--------------|
| time              | period              | str          |
| measure           | measure             | str          |
| product           | sku_description     | str          |
| market            | market              | str          |
| data value        | sales_pounds        | float        |
| category          | category            | str          |
| subcategory       | subcategory         | str          |
| brand             | brand               | str          |
| manufacturer      | manufacturer        | str          |
| sizedesc          | size_description    | str          |
| occasion          | occasion            | str          |
| segment           | segment             | str          |
| subsegment        | subsegment          | str          |
| size total        | size_total          | int          |
| packcount         | pack_count          | str          |
| locationinstore   | location_in_store   | str          |
| lunchbox          | lunchbox            | str          |
| private label     | private_label       | str          |
| flavour           | flavour             | str          |
| packtype          | pack_type           | str          |
| level             | level               | str          |
| brandtier         | brand_tier          | str          |
| superbrand        | super_brand         | str          |
| ean               | ean                 | str          |

### Comentarios
Sin comentarios

