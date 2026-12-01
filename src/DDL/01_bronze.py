# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 · Bronze — carga de SEPA desde el Volume
# MAGIC
# MAGIC **Qué hace**
# MAGIC 1. Crea el schema `bronze` y tres tablas Delta (`comercio`, `sucursal`, `producto`) con **todas las columnas en STRING**, tal como llegan del origen.
# MAGIC 2. Agrega solo columnas de trazabilidad: `_fecha_datos`, `_archivo_origen`, `_ingestado_en`.
# MAGIC 3. Carga los CSV del *landing* con `COPY INTO` (idempotente: no vuelve a cargar archivos ya cargados).
# MAGIC 4. Construye `bronze.control_ingesta` a partir de los JSON que deja la ingesta local.
# MAGIC 5. **Concilia** filas cargadas vs. filas informadas por la ingesta; si no coinciden, el notebook falla.
# MAGIC
# MAGIC **Origen:** `<Volume>/landing/<tipo>/fecha=AAAA-MM-DD/<zip_de_origen>.csv.gz` (separador `|`, UTF-8, gzip).

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC --Creando el catalog, schema y volume
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS precios_sepa;
# MAGIC CREATE SCHEMA IF NOT EXISTS precios_sepa.sepa;
# MAGIC CREATE VOLUME IF NOT EXISTS precios_sepa.sepa.raw;
# MAGIC

# COMMAND ----------

# 1) PARAMETROS (pueden sobreescribirse desde un Job)
dbutils.widgets.text("catalogo", "precios_sepa", "Catálogo")
dbutils.widgets.text("raw_path", "/Volumes/precios_sepa/sepa/raw", "Ruta del Volume (landing)")

CAT = dbutils.widgets.get("catalogo")
RAW = dbutils.widgets.get("raw_path").rstrip("/")
BRONZE = f"{CAT}.bronze"
print("Catálogo:", CAT, "| Landing:", RAW)

# COMMAND ----------

# 2) SCHEMA Y TABLAS BRONZE (columnas originales en STRING + metadatos de trazabilidad)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BRONZE}")

COLUMNAS = {
    "comercio": [
        "id_comercio", "id_bandera", "comercio_cuit", "comercio_razon_social",
        "comercio_bandera_nombre", "comercio_bandera_url",
        "comercio_ultima_actualizacion", "comercio_version_sepa",
    ],
    "sucursal": [
        "id_comercio", "id_bandera", "id_sucursal", "sucursales_nombre", "sucursales_tipo",
        "sucursales_calle", "sucursales_numero", "sucursales_latitud", "sucursales_longitud",
        "sucursales_observaciones", "sucursales_barrio", "sucursales_codigo_postal",
        "sucursales_localidad", "sucursales_provincia",
        "sucursales_lunes_horario_atencion", "sucursales_martes_horario_atencion",
        "sucursales_miercoles_horario_atencion", "sucursales_jueves_horario_atencion",
        "sucursales_viernes_horario_atencion", "sucursales_sabado_horario_atencion",
        "sucursales_domingo_horario_atencion",
    ],
    "producto": [
        "id_comercio", "id_bandera", "id_sucursal", "id_producto", "productos_ean",
        "productos_descripcion", "productos_cantidad_presentacion",
        "productos_unidad_medida_presentacion", "productos_marca", "productos_precio_lista",
        "productos_precio_referencia", "productos_cantidad_referencia",
        "productos_unidad_medida_referencia", "productos_precio_unitario_promo1",
        "productos_leyenda_promo1", "productos_precio_unitario_promo2",
        "productos_leyenda_promo2",
    ],
}
META_DDL = "_fecha_datos DATE, _archivo_origen STRING, _ingestado_en TIMESTAMP"

for tabla, cols in COLUMNAS.items():
    ddl_cols = ", ".join(f"{c} STRING" for c in cols)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {BRONZE}.{tabla} ({ddl_cols}, {META_DDL})")
    print("Tabla lista:", f"{BRONZE}.{tabla}")

# COMMAND ----------

# 3) CARGA CON COPY INTO (idempotente por archivo)
# - 'header' = true: se toman las columnas por nombre; si falta alguna, la consulta falla (detecta cambios de esquema).
# - 'escape' = '"': el CSV fue escrito con comillas dobles duplicadas (estándar RFC 4180).
def cargar(tabla: str) -> dict:
    cols = ", ".join(COLUMNAS[tabla])
    res = spark.sql(f"""
        COPY INTO {BRONZE}.{tabla}
        FROM (
            SELECT {cols},
                   to_date(regexp_extract(_metadata.file_path, 'fecha=([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})', 1)) AS _fecha_datos,
                   _metadata.file_path AS _archivo_origen,
                   current_timestamp() AS _ingestado_en
            FROM '{RAW}/landing/{tabla}'
        )
        FILEFORMAT = CSV
        PATTERN = 'fecha=*/*.csv.gz'
        FORMAT_OPTIONS (
            'sep' = '|', 'header' = 'true', 'inferSchema' = 'false',
            'multiLine' = 'true', 'escape' = '"', 'encoding' = 'UTF-8'
        )
    """)
    return res.collect()[0].asDict()

for tabla in COLUMNAS:
    print(f"{tabla}: {cargar(tabla)}")

# COMMAND ----------

# 4) CONTROL DE INGESTA: una fila por zip de comercio y por día, desde los JSON de la ingesta local
from pyspark.sql import functions as F

ctrl_raw = spark.read.option("multiLine", True).json(f"{RAW}/_control/fecha=*/ingesta.json")
d = ctrl_raw.select(
    F.to_date("fecha_datos").alias("fecha_datos"), "dia", "last_modified_utc", "estado_final",
    F.explode("detalle").alias("d"),
)
campos = [f.name for f in d.schema["d"].dataType.fields]

def campo(nombre: str, tipo: str = "string"):
    # Los zips OMITIDOS no traen contadores: se rellenan con null.
    return (F.col(f"d.{nombre}") if nombre in campos else F.lit(None)).cast(tipo).alias(nombre)

control = d.select(
    "fecha_datos", "dia", "last_modified_utc", "estado_final",
    campo("zip"), campo("estado"), campo("motivo"),
    campo("comercio_filas", "long"), campo("sucursal_filas", "long"),
    campo("sucursal_conservadas", "long"),
    campo("producto_filas_leidas", "long"), campo("producto_filas_conservadas", "long"),
)
(control.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{BRONZE}.control_ingesta"))

display(spark.table(f"{BRONZE}.control_ingesta").orderBy("fecha_datos", "zip"))

# COMMAND ----------

# 5) CONCILIACION: filas cargadas en Bronze vs. filas que la ingesta dice haber subido
chequeos = {
    "comercio": "comercio_filas",
    "sucursal": "sucursal_conservadas",
    "producto": "producto_filas_conservadas",
}
fallos = []
for tabla, col_ctrl in chequeos.items():
    esperado = (spark.table(f"{BRONZE}.control_ingesta").groupBy("fecha_datos")
                .agg(F.coalesce(F.sum(col_ctrl), F.lit(0)).alias("esperado")))
    real = (spark.table(f"{BRONZE}.{tabla}")
            .groupBy(F.col("_fecha_datos").alias("fecha_datos"))
            .agg(F.count("*").alias("real")))
    cmp = (esperado.join(real, "fecha_datos", "full_outer")
           .na.fill(0, ["esperado", "real"])
           .withColumn("ok", F.col("esperado") == F.col("real"))
           .orderBy("fecha_datos"))
    print(f"--- {tabla}")
    cmp.show(truncate=False)
    fallos += [(tabla, str(r["fecha_datos"])) for r in cmp.where(~F.col("ok")).collect()]

if fallos:
    raise AssertionError(f"Conciliación Bronze fallida (tabla, fecha): {fallos}")
print("Conciliación OK: Bronze coincide con lo informado por la ingesta.")

# COMMAND ----------

# 6) MUESTRA Y TAMAÑO (evidencia para la presentación)
display(spark.table(f"{BRONZE}.producto").limit(10))
display(spark.sql(f"DESCRIBE DETAIL {BRONZE}.producto"))