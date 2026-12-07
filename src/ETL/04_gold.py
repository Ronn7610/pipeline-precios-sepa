# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold — modelo dimensional, SCD tipo 2 y métricas
# MAGIC
# MAGIC ## Modelo (esquema en estrella)
# MAGIC
# MAGIC ```
# MAGIC dim_fecha ─────┐
# MAGIC dim_comercio ──┤
# MAGIC dim_producto ──┼──►  fact_precio
# MAGIC dim_sucursal ──┘      (SCD tipo 2)
# MAGIC dim_provincia  ◄── dim_sucursal.provincia_codigo
# MAGIC ```
# MAGIC
# MAGIC **Granularidad de `fact_precio`:** una fila por **producto × sucursal × fecha** (el precio que una sucursal informó para un producto un día).
# MAGIC
# MAGIC **Claves:** cada dimensión tiene una *clave sustituta* (`sk_...`): un número calculado con `xxhash64` a partir de la clave natural. Es determinística: la misma entrada da siempre el mismo número, por eso se puede reconstruir una dimensión sin romper las claves de la tabla de hechos.
# MAGIC
# MAGIC | Dimensión | Clave natural | Tipo |
# MAGIC |---|---|---|
# MAGIC | `dim_fecha` | fecha | calendario |
# MAGIC | `dim_comercio` | `id_comercio` + `id_bandera` (la cadena) | tipo 1 (se queda con el último valor) |
# MAGIC | `dim_producto` | código de barras sin ceros a la izquierda | tipo 1 |
# MAGIC | `dim_provincia` | código ISO (`AR-C`, `AR-B`…) | referencia |
# MAGIC | `dim_sucursal` | `id_comercio` + `id_bandera` + `id_sucursal` | **SCD tipo 2** (guarda historial) |
# MAGIC
# MAGIC ## SCD tipo 2 en `dim_sucursal`
# MAGIC Cuando cambia un dato de una sucursal (horarios, dirección…), **no se pisa**: se cierra la versión vieja (`fecha_fin`, `es_vigente = false`) y se inserta una versión nueva (`fecha_inicio`, `es_vigente = true`). Para saber si hubo cambio se compara un *hash* de todos los atributos versionados. Una sucursal que **no aparece** un día no se cierra (hay cadenas que no publican todos los días).
# MAGIC
# MAGIC ## Métricas (vistas `gold.vw_*`)
# MAGIC Todas excluyen los comercios con datos desactualizados y comparan el **precio de lista del mismo producto** (mismo código de barras = mismo envase). No se usa el precio por kg/litro porque las cadenas informan cantidades y unidades de forma inconsistente (ver hallazgos de calidad).

# COMMAND ----------

import datetime as dt
from pyspark.sql import functions as F, Window

dbutils.widgets.text("catalogo", "precios_sepa", "Catálogo")
dbutils.widgets.dropdown("modo", "incremental", ["incremental", "reconstruir"], "Modo")

CAT = dbutils.widgets.get("catalogo")
MODO = dbutils.widgets.get("modo")
SILVER, GOLD = f"{CAT}.silver", f"{CAT}.gold"
DIAS = ["lunes", "martes", "miercoles", "jueves", "viernes", "sabado", "domingo"]
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")

def existe(tabla: str) -> bool:
    return spark.catalog.tableExists(f"{GOLD}.{tabla}")

def sobrescribir(df, tabla: str) -> None:
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.{tabla}")

if MODO == "reconstruir":
    for t in ("fact_precio", "dim_sucursal"):
        spark.sql(f"DROP TABLE IF EXISTS {GOLD}.{t}")
print("Modo:", MODO)

# COMMAND ----------

# 1) DIM_FECHA: calendario desde la primera hasta la última fecha con precios
rango = spark.table(f"{SILVER}.precio").agg(F.min("fecha_datos").alias("d0"), F.max("fecha_datos").alias("d1")).collect()[0]
dim_fecha = (
    spark.sql(f"SELECT explode(sequence(to_date('{rango['d0']}'), to_date('{rango['d1']}'), interval 1 day)) AS fecha")
    .select(
        F.date_format("fecha", "yyyyMMdd").cast("int").alias("sk_fecha"),
        "fecha",
        F.year("fecha").alias("anio"),
        F.month("fecha").alias("mes"),
        F.dayofmonth("fecha").alias("dia"),
        F.expr("elt(dayofweek(fecha), 'domingo','lunes','martes','miércoles','jueves','viernes','sábado')").alias("dia_semana"),
        F.dayofweek("fecha").isin(1, 7).alias("es_fin_de_semana"),
    )
)
sobrescribir(dim_fecha, "dim_fecha")

# 2) DIM_PROVINCIA
sobrescribir(
    spark.table(f"{SILVER}.ref_provincia").select(
        F.col("codigo_iso").alias("provincia_codigo"), F.col("nombre").alias("provincia_nombre")),
    "dim_provincia",
)

# 3) DIM_COMERCIO (la cadena): último valor conocido de cada comercio + bandera
w = Window.partitionBy("id_comercio", "id_bandera").orderBy(F.col("fecha_datos").desc())
dim_comercio = (
    spark.table(f"{SILVER}.comercio")
    .withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
    .select(
        F.xxhash64("id_comercio", "id_bandera").alias("sk_comercio"),
        "id_comercio", "id_bandera", "razon_social", "bandera_nombre", "cuit", "bandera_url",
        "ultima_actualizacion", "dato_desactualizado",
    )
)
sobrescribir(dim_comercio, "dim_comercio")

# COMMAND ----------

# 4) DIM_PRODUCTO
# Clave: código de barras SIN ceros a la izquierda (así '0000077903792' y '77903792' son el mismo producto).
def clave_producto(c: str = "id_producto"):
    sin_ceros = F.regexp_replace(F.col(c), r"^0+", "")
    return F.when(sin_ceros == "", F.col(c)).otherwise(sin_ceros)

def moda(df, clave: str, col: str):
    """Valor más frecuente de `col` para cada `clave` (los atributos de un producto varían entre cadenas)."""
    c = df.where(F.col(col).isNotNull()).groupBy(clave, col).count()
    w = Window.partitionBy(clave).orderBy(F.desc("count"), F.col(col))
    return c.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").select(clave, col)

p = spark.table(f"{SILVER}.precio").select(
    clave_producto().alias("id_producto_norm"), "descripcion", "marca", "unidad_base", "familia_presentacion")
base = p.select("id_producto_norm").distinct()
dim_producto = (
    base
    .join(moda(p, "id_producto_norm", "descripcion"), "id_producto_norm", "left")
    .join(moda(p, "id_producto_norm", "marca"), "id_producto_norm", "left")
    .join(moda(p, "id_producto_norm", "unidad_base"), "id_producto_norm", "left")
    .join(moda(p, "id_producto_norm", "familia_presentacion"), "id_producto_norm", "left")
    .select(
        F.xxhash64("id_producto_norm").alias("sk_producto"),
        "id_producto_norm", "descripcion",
        F.coalesce("marca", F.lit("SIN MARCA")).alias("marca"),
        "unidad_base", "familia_presentacion",
    )
)
sobrescribir(dim_producto, "dim_producto")
print("Productos en la dimensión:", dim_producto.count())

# COMMAND ----------

# 5) DIM_SUCURSAL — SCD TIPO 2
NK = ["id_comercio", "id_bandera", "id_sucursal"]
# Atributos que generan una versión nueva si cambian
ATR = ["nombre", "tipo", "es_web", "calle", "numero", "barrio", "localidad", "provincia_codigo",
       "codigo_postal"] + [f"horario_{d}" for d in DIAS]

def nuevas_versiones(df, fecha):
    f = F.lit(fecha).cast("date")
    return df.select(
        F.xxhash64(*[F.col(c) for c in NK], f).alias("sk_sucursal"),        # clave sustituta (una por versión)
        *NK, *ATR, "latitud", "longitud", "coord_valida", "hash_atributos",
        f.alias("fecha_inicio"),
        F.lit(None).cast("date").alias("fecha_fin"),
        F.lit(True).alias("es_vigente"),
        f.alias("ultima_fecha_vista"),
    )

def aplicar_scd2(fecha) -> None:
    src = (spark.table(f"{SILVER}.sucursal").where(F.col("fecha_datos") == F.lit(fecha).cast("date"))
           .select(*NK, *ATR, "latitud", "longitud", "coord_valida")
           .withColumn("hash_atributos", F.xxhash64(*[F.col(c) for c in ATR])))
    destino = f"{GOLD}.dim_sucursal"
    if not existe("dim_sucursal"):                       # primera carga: todo es versión inicial
        nuevas_versiones(src, fecha).write.mode("overwrite").saveAsTable(destino)
        return
    src.createOrReplaceTempView("src_sucursal")
    # Paso 1: cerrar las versiones vigentes que cambiaron; en las que no cambiaron, solo registrar que se vieron hoy.
    spark.sql(f"""
        MERGE INTO {destino} d
        USING src_sucursal s
          ON d.id_comercio = s.id_comercio AND d.id_bandera = s.id_bandera
         AND d.id_sucursal = s.id_sucursal AND d.es_vigente = true
        WHEN MATCHED AND d.hash_atributos <> s.hash_atributos THEN
          UPDATE SET d.fecha_fin = date_sub(DATE'{fecha}', 1), d.es_vigente = false
        WHEN MATCHED AND d.hash_atributos = s.hash_atributos THEN
          UPDATE SET d.ultima_fecha_vista = DATE'{fecha}', d.latitud = s.latitud,
                     d.longitud = s.longitud, d.coord_valida = s.coord_valida
    """)
    # Paso 2: insertar versión nueva para las sucursales nuevas o que acaban de cerrarse (ya no tienen versión vigente)
    vigentes = spark.table(destino).where("es_vigente = true").select(*NK)
    nuevas_versiones(src.join(vigentes, NK, "left_anti"), fecha).write.mode("append").saveAsTable(destino)

fechas_silver = sorted(r[0] for r in spark.table(f"{SILVER}.sucursal").select("fecha_datos").distinct().collect())
if existe("dim_sucursal"):
    ultima = spark.table(f"{GOLD}.dim_sucursal").agg(F.max("ultima_fecha_vista")).collect()[0][0]
    fechas_scd2 = [f for f in fechas_silver if f > ultima]
else:
    fechas_scd2 = fechas_silver
print("Fechas a aplicar al SCD2 (en orden):", [str(f) for f in fechas_scd2])
for f in fechas_scd2:
    aplicar_scd2(f)

# COMMAND ----------

# 5b) DEMOSTRACION DEL SCD2: la versión anterior se conserva
print("Sucursal 13/1/1 (cambió el horario) y sucursal 15/1/5482 (cambió la calle):")
display(
    spark.table(f"{GOLD}.dim_sucursal")
    .where("(id_comercio = 13 AND id_bandera = 1 AND id_sucursal = '1') OR (id_comercio = 15 AND id_bandera = 1 AND id_sucursal = '5482')")
    .select("id_comercio", "id_bandera", "id_sucursal", "sk_sucursal", "horario_lunes", "calle", "numero",
            "fecha_inicio", "fecha_fin", "es_vigente", "ultima_fecha_vista")
    .orderBy("id_comercio", "id_sucursal", "fecha_inicio")
)

print("Cantidad de versiones por sucursal:")
display(
    spark.table(f"{GOLD}.dim_sucursal").groupBy(*NK).count()
    .groupBy(F.col("count").alias("versiones_por_sucursal")).count()
    .withColumnRenamed("count", "sucursales").orderBy("versiones_por_sucursal")
)

# COMMAND ----------

# 6) FACT_PRECIO (incremental por fecha)
# Cada precio se asocia a la versión de la sucursal VIGENTE ese día (join por rango de fechas).
def existe_fact() -> bool:
    return existe("fact_precio")

fechas_precio = sorted(r[0] for r in spark.table(f"{SILVER}.precio").select("fecha_datos").distinct().collect())
if existe_fact():
    hechas = {r[0] for r in spark.table(f"{GOLD}.fact_precio").select("fecha_datos").distinct().collect()}
    fechas_fact = [f for f in fechas_precio if f not in hechas]
else:
    fechas_fact = fechas_precio
print("Fechas a cargar en fact_precio:", [str(f) for f in fechas_fact])

if fechas_fact:
    lista = ", ".join(f"'{f}'" for f in fechas_fact)
    pred = f"fecha_datos IN ({lista})"
    pr = spark.table(f"{SILVER}.precio").where(pred)
    ds = spark.table(f"{GOLD}.dim_sucursal").select(
        "sk_sucursal", F.col("id_comercio").alias("s_com"), F.col("id_bandera").alias("s_ban"),
        F.col("id_sucursal").alias("s_suc"), "fecha_inicio", "fecha_fin")
    cond = ((pr["id_comercio"] == ds["s_com"]) & (pr["id_bandera"] == ds["s_ban"]) & (pr["id_sucursal"] == ds["s_suc"])
            & (pr["fecha_datos"] >= ds["fecha_inicio"])
            & (ds["fecha_fin"].isNull() | (pr["fecha_datos"] <= ds["fecha_fin"])))
    fact = pr.join(ds, cond, "left").select(
        F.date_format("fecha_datos", "yyyyMMdd").cast("int").alias("sk_fecha"),
        pr["fecha_datos"].alias("fecha_datos"),
        "sk_sucursal",
        F.xxhash64(pr["id_comercio"], pr["id_bandera"]).alias("sk_comercio"),
        F.xxhash64(clave_producto("id_producto")).alias("sk_producto"),
        "precio_lista", "precio_promo1", "precio_promo2",
        (F.col("precio_promo1").isNotNull() | F.col("precio_promo2").isNotNull()).alias("tiene_promo"),
        "precio_por_unidad_base", "unidad_base", "cantidad_presentacion",
        F.coalesce(F.col("comercio_desactualizado"), F.lit(False)).alias("comercio_desactualizado"),
    )
    if existe_fact():
        fact.write.mode("overwrite").option("replaceWhere", pred).saveAsTable(f"{GOLD}.fact_precio")
    else:
        fact.write.mode("overwrite").saveAsTable(f"{GOLD}.fact_precio")

# COMMAND ----------

# 7) VERIFICACION: la tabla de hechos tiene las mismas filas que Silver y todas las claves resuelven
cmp = (
    spark.table(f"{SILVER}.precio").groupBy("fecha_datos").agg(F.count("*").alias("filas_silver"))
    .join(spark.table(f"{GOLD}.fact_precio").groupBy("fecha_datos").agg(
        F.count("*").alias("filas_fact"),
        F.sum(F.when(F.col("sk_sucursal").isNull(), 1).otherwise(0)).alias("sin_sucursal")), "fecha_datos", "left")
    .na.fill(0).withColumn("ok", (F.col("filas_silver") == F.col("filas_fact")) & (F.col("sin_sucursal") == 0))
    .orderBy("fecha_datos")
)
display(cmp)
if cmp.where(~F.col("ok")).count() > 0:
    raise AssertionError("fact_precio no coincide con Silver o tiene precios sin sucursal")
print("Verificación OK: fact_precio = silver.precio y todas las filas tienen sucursal")

# COMMAND ----------

# 8) VISTAS DE METRICAS (las usa el dashboard)
F_ = GOLD
spark.sql(f"""
CREATE OR REPLACE VIEW {F_}.vw_precio_detalle AS
SELECT f.fecha_datos AS fecha, s.provincia_codigo, pv.provincia_nombre,
       COALESCE(c.bandera_nombre, c.razon_social) AS cadena, c.id_comercio, c.id_bandera,
       s.id_sucursal, s.nombre AS sucursal, s.localidad,
       p.id_producto_norm AS id_producto, p.descripcion AS producto, p.marca, p.unidad_base,
       f.precio_lista, f.precio_por_unidad_base, f.tiene_promo, f.comercio_desactualizado
FROM {F_}.fact_precio f
JOIN {F_}.dim_sucursal s ON f.sk_sucursal = s.sk_sucursal
JOIN {F_}.dim_comercio c ON f.sk_comercio = c.sk_comercio
JOIN {F_}.dim_producto p ON f.sk_producto = p.sk_producto
LEFT JOIN {F_}.dim_provincia pv ON s.provincia_codigo = pv.provincia_codigo
""")

# M0) Precio de lista promedio por cadena, producto y día (promedio entre sus sucursales). Base de las demás métricas.
# Se compara el precio de lista del MISMO código de barras: un EAN identifica un envase concreto, así que no hace falta
# convertir a kg/litro (esas cantidades/unidades vienen mal informadas en varias cadenas).
spark.sql(f"""
CREATE OR REPLACE VIEW {F_}.vw_precio_cadena_producto_dia AS
SELECT fecha, provincia_codigo, provincia_nombre, cadena, id_producto, producto, marca, unidad_base,
       AVG(precio_lista) AS precio_prom, COUNT(*) AS n_sucursales
FROM {F_}.vw_precio_detalle
WHERE NOT comercio_desactualizado AND precio_lista IS NOT NULL
GROUP BY fecha, provincia_codigo, provincia_nombre, cadena, id_producto, producto, marca, unidad_base
""")

# M1) ¿Qué cadena es más barata? Índice de precio relativo: 1,00 = precio promedio del mercado para el mismo producto.
spark.sql(f"""
CREATE OR REPLACE VIEW {F_}.vw_indice_precio_cadena AS
WITH mercado AS (
  SELECT fecha, provincia_codigo, id_producto, AVG(precio_prom) AS precio_mercado
  FROM {F_}.vw_precio_cadena_producto_dia
  GROUP BY fecha, provincia_codigo, id_producto
  HAVING COUNT(DISTINCT cadena) >= 3
)
SELECT b.fecha, b.provincia_codigo, b.provincia_nombre, b.cadena,
       AVG(b.precio_prom / m.precio_mercado) AS indice_precio_relativo,
       COUNT(*) AS n_productos
FROM {F_}.vw_precio_cadena_producto_dia b
JOIN mercado m ON b.fecha = m.fecha AND b.provincia_codigo = m.provincia_codigo AND b.id_producto = m.id_producto
GROUP BY b.fecha, b.provincia_codigo, b.provincia_nombre, b.cadena
""")

# M2) ¿Qué productos variaron más? Variación entre el primer y el último día con precio de cada cadena, promediada entre cadenas.
spark.sql(f"""
CREATE OR REPLACE VIEW {F_}.vw_variacion_producto AS
WITH x AS (
  SELECT provincia_codigo, provincia_nombre, cadena, id_producto, producto,
         MIN(fecha) AS f0, MAX(fecha) AS f1,
         MIN_BY(precio_prom, fecha) AS p0, MAX_BY(precio_prom, fecha) AS p1
  FROM {F_}.vw_precio_cadena_producto_dia
  GROUP BY provincia_codigo, provincia_nombre, cadena, id_producto, producto
)
SELECT provincia_codigo, provincia_nombre, id_producto, producto,
       COUNT(*) AS n_cadenas, MIN(f0) AS fecha_inicial, MAX(f1) AS fecha_final,
       AVG(p1 / p0 - 1) AS variacion_promedio
FROM x
WHERE f1 > f0 AND p0 > 0
GROUP BY provincia_codigo, provincia_nombre, id_producto, producto
""")

# M3) ¿Cuánto difieren los precios entre cadenas para el mismo producto?
spark.sql(f"""
CREATE OR REPLACE VIEW {F_}.vw_dispersion_producto AS
SELECT fecha, provincia_codigo, provincia_nombre, id_producto, producto,
       COUNT(DISTINCT cadena) AS n_cadenas,
       MIN(precio_prom) AS precio_min, MAX(precio_prom) AS precio_max,
       MAX(precio_prom) / MIN(precio_prom) - 1 AS brecha_pct,
       MIN_BY(cadena, precio_prom) AS cadena_mas_barata
FROM {F_}.vw_precio_cadena_producto_dia
GROUP BY fecha, provincia_codigo, provincia_nombre, id_producto, producto
HAVING COUNT(DISTINCT cadena) >= 2
""")

# M4) Cobertura: ¿qué cadenas publicaron cada día? (explica caídas que no son de precios)
spark.sql(f"""
CREATE OR REPLACE VIEW {F_}.vw_cobertura_diaria AS
WITH obs AS (
  SELECT fecha_datos AS fecha, sk_comercio, COUNT(DISTINCT sk_sucursal) AS n_sucursales, COUNT(*) AS n_precios
  FROM {F_}.fact_precio GROUP BY fecha_datos, sk_comercio
)
SELECT d.fecha, COALESCE(c.bandera_nombre, c.razon_social) AS cadena, c.id_comercio, c.id_bandera,
       COALESCE(o.n_sucursales, 0) AS n_sucursales, COALESCE(o.n_precios, 0) AS n_precios,
       (o.n_precios IS NOT NULL) AS publico_ese_dia
FROM {F_}.dim_fecha d
CROSS JOIN (SELECT * FROM {F_}.dim_comercio WHERE sk_comercio IN (SELECT DISTINCT sk_comercio FROM {F_}.fact_precio)) c
LEFT JOIN obs o ON o.fecha = d.fecha AND o.sk_comercio = c.sk_comercio
""")
# M5) ¿Cómo evoluciona el precio de la CANASTA? Índice con base 100 en la primera fecha.
# Solo entran las combinaciones cadena-producto con precio todos los días del período y las cadenas con 100 productos o más,
# para que el índice no se mueva porque una cadena haya faltado un día.
spark.sql(f"""
CREATE OR REPLACE VIEW {F_}.vw_indice_canasta_cadena AS
WITH s AS (
  SELECT fecha, provincia_codigo, provincia_nombre, cadena, id_producto, precio_prom
  FROM {F_}.vw_precio_cadena_producto_dia
),
n AS (SELECT COUNT(DISTINCT fecha) AS n_fechas, MIN(fecha) AS fecha_base FROM s),
completas AS (
  SELECT provincia_codigo, cadena, id_producto
  FROM s
  GROUP BY provincia_codigo, cadena, id_producto
  HAVING COUNT(DISTINCT fecha) = (SELECT n_fechas FROM n)
),
base AS (
  SELECT s.provincia_codigo, s.cadena, s.id_producto, s.precio_prom AS precio_base
  FROM s CROSS JOIN n
  WHERE s.fecha = n.fecha_base
),
serie AS (
  SELECT s.fecha, s.provincia_codigo, s.provincia_nombre, s.cadena, s.id_producto,
         s.precio_prom / b.precio_base AS relativo
  FROM s
  JOIN completas c ON s.provincia_codigo = c.provincia_codigo AND s.cadena = c.cadena AND s.id_producto = c.id_producto
  JOIN base b ON s.provincia_codigo = b.provincia_codigo AND s.cadena = b.cadena AND s.id_producto = b.id_producto
)
SELECT fecha, provincia_codigo, provincia_nombre, cadena,
       100 * AVG(relativo) AS indice_canasta, COUNT(*) AS n_productos
FROM serie
GROUP BY fecha, provincia_codigo, provincia_nombre, cadena
HAVING COUNT(*) >= 100
""")
spark.sql(f"""
CREATE OR REPLACE VIEW {F_}.vw_indice_canasta AS
SELECT fecha, provincia_codigo, provincia_nombre,
       AVG(indice_canasta) AS indice_canasta, COUNT(DISTINCT cadena) AS n_cadenas, SUM(n_productos) AS n_series
FROM {F_}.vw_indice_canasta_cadena
GROUP BY fecha, provincia_codigo, provincia_nombre
""")
print("Vistas creadas")

# COMMAND ----------

# 9) EVIDENCIA PARA LA PRESENTACION
print("Filas por tabla de Gold:")
for t in ["dim_fecha", "dim_provincia", "dim_comercio", "dim_producto", "dim_sucursal", "fact_precio"]:
    print(f"  {t}: {spark.table(f'{GOLD}.{t}').count():,}")

print("\nM1 · Índice de precio relativo por cadena (1,00 = promedio del mercado):")
display(spark.sql(f"""
  SELECT cadena, provincia_nombre, ROUND(AVG(indice_precio_relativo), 3) AS indice, MAX(n_productos) AS n_productos
  FROM {GOLD}.vw_indice_precio_cadena GROUP BY cadena, provincia_nombre ORDER BY provincia_nombre, indice"""))

print("M2 · Productos con mayor variación de precio:")
display(spark.sql(f"""
  SELECT producto, provincia_nombre, n_cadenas, ROUND(variacion_promedio * 100, 2) AS variacion_pct
  FROM {GOLD}.vw_variacion_producto WHERE n_cadenas >= 3 ORDER BY ABS(variacion_promedio) DESC LIMIT 15"""))

print("M4 · Cobertura diaria (sucursales por cadena y fecha):")
display(spark.sql(f"SELECT * FROM {GOLD}.vw_cobertura_diaria ORDER BY cadena, fecha"))
