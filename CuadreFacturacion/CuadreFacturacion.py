# Databricks notebook source
# MAGIC %pip install openpyxl

# COMMAND ----------

#cargar librerias necesarias
import pyspark.sql.functions as F
import pyspark.sql.types as T
import pyspark.pandas as ps

# COMMAND ----------

class Settings():
    DLBELIVDATA_KEY_CONNECTION="RvATTFM6WOKosdVRYx6750rySSj/zbsCKnyPULftDECHzO+WLofKo8Dez8tN0BOXLlzqliSEUBhR+AStIW7Rwg=="
    DLBELIVDATA_NAME="dlbelivdataprod"
settings = Settings()

# COMMAND ----------

spark.conf.set(f"fs.azure.account.key.{settings.DLBELIVDATA_NAME}.dfs.core.windows.net",settings.DLBELIVDATA_KEY_CONNECTION)

# COMMAND ----------

#Seleccionar ultimo maestro de clientes
#df_clientes = spark.sql("SELECT * FROM commercial_prd.cliente_public.prm_cliente_latest")
df_clientes = spark.sql("SELECT * FROM commercial_prd.cliente_public.vw_maestro_cliente_latest")

# COMMAND ----------

#seleccionar maestro de materiales para evitar tomar ventas que no esten relacionado a skus
df_materiales = spark.sql("SELECT * FROM commercial_prd.material_public.maestro_material_latest")
df_materiales = df_materiales.where(F.col("material_categoria_txt")!="CILINDRO")

# COMMAND ----------

display(df_materiales)

# COMMAND ----------

#filtro para tomar unicamente las org que necesito
orgs =[["GV01","GT"],["GV03","GT"],["JV02","JM"],["HV01","HN"],["NV01","NI"],["PV10","PR"],["RV01","PE"],["RV02","PE"],["RV03","PE"],["SV01","SV"],["EV01","EC"]]
columns = ["organizacion_de_ventas_id", "pais"]
df_orgs = spark.createDataFrame(orgs, columns)

# COMMAND ----------

#tomo la tabla intermedia para evitar filtros y tener la org cargada
df_int_facturacion = spark.sql("SELECT * FROM commercial_prd.facturacion_public.vw_maestro_facturacion")

# COMMAND ----------

#aplico casteo y alias a las columnas
df_int_facturacion = df_int_facturacion.select(
                             F.col("factura_id"),
                             F.to_date(F.col("fecha_factura_dt"), "yyyyMMdd").alias("fecha_factura_dt"),
                             F.col("cliente_id"),
                             #F.col("facturacion_total_val"),
                             F.col("documento_ventas_id"),
                             F.col("material_id"),
                             F.col("sector_cd"),
                             F.col("planta_cd"),
                             F.col("supervisor_ventas_id"),
                             F.col("oficina_de_ventas_estatica_id").alias("oficina_de_ventas_id"),
                             F.col("moneda_documento_cd"),
                             F.col("canal_cd"),
                             F.col("subcanal_cd"),
                             F.col("etiqueta_cd"),
                             F.col("organizacion_de_ventas_id"),
                             F.col("sociedad_de_ventas_id"),
                             F.col("unidades_qty"))

df_int_facturacion = df_int_facturacion.withColumn("anho", F.substring("fecha_factura_dt", 1,4))
df_int_facturacion = df_int_facturacion.withColumn("mes_cd",F.substring("fecha_factura_dt", 6,2))

# COMMAND ----------

#Join a la tabla de facturacion para tener el nombre del pais en la tabla facturacion
df_int_facturacion = (df_int_facturacion
        .join(
            F.broadcast(df_orgs),
            on=("organizacion_de_ventas_id"),
            how="inner"
            )
        )

# COMMAND ----------

df_int_facturacion = df_int_facturacion.filter(F.col("pais")=='GT')

# COMMAND ----------

#A la tabla facturacion le agrego el factor de cajas, la categoria y subcategoria
df_int_facturacion = (df_int_facturacion
        .join(
            df_materiales.select("material_id","material_caja_fisica_val","beliv_cat_txt","material_categoria_txt","franquicia_txt"),
            on=("material_id"),
            how="inner"
            )
        )

# COMMAND ----------

#seteo las fechas necesarias
fecha_min="2022-01-01"
fecha_max="2022-01-31"

# COMMAND ----------

df_int_facturacion2 = df_int_facturacion.filter(F.col("fecha_factura_dt").between(fecha_min,fecha_max))
df_int_facturacion2 = df_int_facturacion2.withColumn("join", F.concat(F.col("canal_cd") ,F.col("subcanal_cd")))

# COMMAND ----------

#Leer el archivo de excel CERRADO tomo los etiquetados tal cual el swtich True de Ruddik en PBI aca si tomo la opcion cerrada estoy tomando la informacion tal cual la indicaron por teams

storage_account_name = "dls0dat0data0lake"
container_name = "dls-data"
external_data_path = "bronze/randomstuff/"

file = dbutils.fs.ls(f"abfss://{container_name}@{storage_account_name}.dfs.core.windows.net/{external_data_path}CERRADO.xlsx")
x=file[0].path

df_canales_c = ps.read_excel(x, sheet_name="Hoja1",dtype=str).to_spark()
df_canales_c = df_canales_c.withColumnRenamed("CNL","channel_c")
df_canales_c = df_canales_c.withColumn("join",F.concat(F.col("CANAL"),F.col("SUBCANAL")))
display(df_canales_c)

# COMMAND ----------

#leer el archivo excel flexible donde reviso etiquetados y asigno un canal mas especifico al switch de ruddy.
storage_account_name = "dls0dat0data0lake"
container_name = "dls-data"
external_data_path = "bronze/randomstuff/"

file = dbutils.fs.ls(f"abfss://{container_name}@{storage_account_name}.dfs.core.windows.net/{external_data_path}FLEXIBLE.xlsx")
x=file[0].path

df_canales_f = ps.read_excel(x, sheet_name="Hoja1",dtype=str).to_spark()
df_canales_f = df_canales_f.withColumnRenamed("CNL","channel_f")
df_canales_f = df_canales_f.withColumn("join",F.concat(F.col("CANAL"),F.col("SUBCANAL")))
display(df_canales_c)

# COMMAND ----------

#Leer el archivo de excel OFICINAS IN PBI

storage_account_name = "dls0dat0data0lake"
container_name = "dls-data"
external_data_path = "bronze/randomstuff/"

file = dbutils.fs.ls(f"abfss://{container_name}@{storage_account_name}.dfs.core.windows.net/{external_data_path}OFICINASINPBI.xlsx")
x=file[0].path

df_oficinas = ps.read_excel(x, sheet_name="OFICINASINPBI",dtype=str).to_spark()
display(df_oficinas)
df_oficinas = df_oficinas.withColumnRenamed("Oficina de ventas clave","oficina_de_ventas_id")
df_oficinas = df_oficinas.withColumnRenamed("Organizacion_de_ventas","organizacion_de_ventas")
df_oficinas = df_oficinas.withColumnRenamed("Oficina de ventas texto","oficina_de_ventas_texto")
df_oficinas = df_oficinas.withColumnRenamed("Canal_Oficina_Descripcion","canal_oficina_descripcion")
df_oficinas = df_oficinas.withColumnRenamed("Canal_Oficina_Clave","canal_oficina_clave")
df_oficinas = df_oficinas.withColumnRenamed("organizacion_de_ventas","organizacion_de_ventas_id")

# COMMAND ----------

#Join para tener la columan de canal del archivo flexible y cerrado mediante el canal y subcanal
df_int_facturacion2 = (df_int_facturacion2
        .join(
            F.broadcast(df_canales_c.select("join","channel_c")),
            on=("join"),
            how="left"
            )
        .join(
            F.broadcast(df_canales_f.select("join","channel_f")),
            on=("join"),
            how="left"
            )
        )

#Join para tomar la descripcion de cada oficina segun el archivo de pbi
df_int_facturacion2 = (df_int_facturacion2
        .join(
            F.broadcast(df_oficinas.select("oficina_de_ventas_id","canal_oficina_descripcion","organizacion_de_ventas_id")),
            on=(["oficina_de_ventas_id","organizacion_de_ventas_id"]),
            how="inner"
            )
        )

# COMMAND ----------

#df_int_facturacion2 = df_int_facturacion2.withColumn("venta_usd", F.when(F.col("moneda_documento_cd")=="USD" , F.col("facturacion_total_val"))
#                                                                 .otherwise( F.col("facturacion_total_val")/F.col("TC"))
#                                                     )

df_int_facturacion2 = df_int_facturacion2.withColumn("fact_id", F.concat(F.col("organizacion_de_ventas_id"),F.col("factura_id") ) )

df_int_facturacion2 = df_int_facturacion2.withColumn("cajas_fisicas_val", F.col("unidades_qty") * F.col("material_caja_fisica_val") ) 


# COMMAND ----------

df_int_facturacion2 = df_int_facturacion2.filter(F.col("sociedad_de_ventas_id")=='G001')
df_int_facturacion2 = df_int_facturacion2.filter(F.col("organizacion_de_ventas_id")=='GV01')
#df_int_facturacion2 = df_int_facturacion2.filter(F.col("oficina_de_ventas_id")=='GP00')

# COMMAND ----------

display(df_int_facturacion2)

# COMMAND ----------

#groupby para tener las ventas por pais, organizacion de ventas, oficinas, factura, mes y los tipos de canal.
df_int_facturacion_final= df_int_facturacion2.groupby(  F.col("pais"),
                                                        #F.col("franquicia_txt"),
                                                        F.col("sociedad_de_ventas_id"),
                                                        F.col("organizacion_de_ventas_id"),
                                                        F.col("oficina_de_ventas_id"),
                                                        #F.col("factura_id"),
                                                        #F.col("fact_id"),
                                                        F.col("mes_cd"),
                                                        #F.col("channel_c"),
                                                        #F.col("channel_f"),
                                                        #F.col("canal_oficina_descripcion"),
                                                        #F.col("oficina_label"),
).agg( #F.sum(F.col("venta_usd")).alias("venta_usd"),
       #F.sum(F.col("facturacion_total_val")).alias("venta_ml"),
      F.sum(F.col("cajas_fisicas_val")).alias("cajas_fisicas"),
     ) 
display(df_int_facturacion_final)
