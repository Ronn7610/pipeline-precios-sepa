# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # EDA sobre Bronze — hallazgos que definen las reglas de Silver
# MAGIC
# MAGIC Este notebook **no modifica datos**: solo consulta las tablas Bronze para documentar la calidad de lo que llega y decidir:
# MAGIC 1. qué conversiones de tipos hacen falta,
# MAGIC 2. qué reglas de limpieza y de negocio aplicar en Silver,
# MAGIC 3. qué dimensión tiene **cambios reales** entre fechas (candidata a SCD tipo 2).
# MAGIC
# MAGIC Al final hay una tabla para completar con los hallazgos.

# COMMAND ----------

dbutils.widgets.text("catalogo", "precios_sepa", "Catálogo")
CAT = dbutils.widgets.get("catalogo")
BRONZE = f"{CAT}.bronze"

from pyspark.sql import functions as F

prod = spark.table(f"{BRONZE}.producto")
suc = spark.table(f"{BRONZE}.sucursal")
com = spark.table(f"{BRONZE}.comercio")
print("Catálogo:", CAT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Cobertura: qué hay cargado por fecha

# COMMAND ----------

for nombre, df in [("comercio", com), ("sucursal", suc), ("producto", prod)]:
    print(f"--- {nombre}: filas por fecha de datos")
    df.groupBy("_fecha_datos").count().orderBy("_fecha_datos").show()

# COMMAND ----------

# Concentración: cuántas filas de precios aporta cada comercio/bandera por fecha
display(
    prod.groupBy("_fecha_datos", "id_comercio", "id_bandera").count()
    .orderBy("_fecha_datos", F.desc("count"))
)

# COMMAND ----------

# Productos y sucursales distintos por fecha
display(
    prod.groupBy("_fecha_datos").agg(
        F.countDistinct("id_producto").alias("productos_distintos"),
        F.countDistinct("id_comercio", "id_bandera", "id_sucursal").alias("sucursales_con_precios"),
        F.countDistinct("id_comercio", "id_bandera").alias("cadenas"),
    ).orderBy("_fecha_datos")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Nulos y vacíos por columna

# COMMAND ----------

def perfil_nulos(tabla: str):
    df = spark.table(f"{BRONZE}.{tabla}")
    cols = [c for c in df.columns if not c.startswith("_")]
    total = df.count()
    exprs = [F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)).alias(c)
             for c in cols]
    fila = df.agg(*exprs).collect()[0].asDict()
    filas = [(c, int(fila[c] or 0), round(100.0 * (fila[c] or 0) / max(total, 1), 2)) for c in cols]
    return spark.createDataFrame(filas, "columna string, nulos_o_vacios long, pct double").orderBy(F.desc("pct"))

for t in ("comercio", "sucursal", "producto"):
    print(f"--- {t}")
    display(perfil_nulos(t))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Unicidad: claves duplicadas dentro de una misma fecha

# COMMAND ----------

def duplicados(df, claves, nombre):
    agrupado = df.groupBy("_fecha_datos", *claves).count()
    resumen = (agrupado.groupBy("_fecha_datos")
               .agg(F.sum("count").alias("filas"),
                    F.count("*").alias("claves_distintas"),
                    F.sum(F.when(F.col("count") > 1, F.col("count") - 1).otherwise(0)).alias("filas_sobrantes"))
               .orderBy("_fecha_datos"))
    print(f"--- {nombre}: clave = (_fecha_datos, {', '.join(claves)})")
    display(resumen)
    print("Ejemplos de claves repetidas:")
    display(agrupado.where(F.col("count") > 1).orderBy(F.desc("count")).limit(10))

duplicados(prod, ["id_comercio", "id_bandera", "id_sucursal", "id_producto"], "producto")
duplicados(suc, ["id_comercio", "id_bandera", "id_sucursal"], "sucursal")
duplicados(com, ["id_comercio", "id_bandera"], "comercio")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Precios y campos numéricos: ¿se pueden convertir a número?
# MAGIC `try_cast` devuelve null cuando el valor no es convertible, sin romper la consulta.

# COMMAND ----------

def perfil_numerico(df, columnas):
    out = None
    for c in columnas:
        num = F.expr(f"try_cast(trim({c}) AS DOUBLE)")
        vacio = F.col(c).isNull() | (F.trim(F.col(c)) == "")
        r = df.agg(
            F.count("*").alias("filas"),
            F.sum(F.when(vacio, 1).otherwise(0)).alias("vacios"),
            F.sum(F.when(~vacio & num.isNull(), 1).otherwise(0)).alias("no_numericos"),
            F.sum(F.when(F.col(c).contains(","), 1).otherwise(0)).alias("con_coma"),
            F.sum(F.when(num <= 0, 1).otherwise(0)).alias("cero_o_negativos"),
            F.min(num).alias("min"),
            F.expr(f"percentile_approx(try_cast(trim({c}) AS DOUBLE), array(0.01, 0.5, 0.99))").alias("p01_p50_p99"),
            F.max(num).alias("max"),
        ).withColumn("columna", F.lit(c))
        out = r if out is None else out.unionByName(r)
    return out.select("columna", "filas", "vacios", "no_numericos", "con_coma",
                      "cero_o_negativos", "min", "p01_p50_p99", "max")

display(perfil_numerico(prod, [
    "productos_precio_lista", "productos_precio_referencia", "productos_cantidad_presentacion",
    "productos_cantidad_referencia", "productos_precio_unitario_promo1", "productos_precio_unitario_promo2",
]))

# COMMAND ----------

# Coherencia entre precios: promociones mayores al precio de lista (¿error o dato legítimo?)
display(spark.sql(f"""
SELECT _fecha_datos,
       COUNT(*) AS filas,
       SUM(CASE WHEN try_cast(productos_precio_unitario_promo1 AS DOUBLE) > try_cast(productos_precio_lista AS DOUBLE) THEN 1 ELSE 0 END) AS promo1_mayor_a_lista,
       SUM(CASE WHEN try_cast(productos_precio_unitario_promo2 AS DOUBLE) > try_cast(productos_precio_lista AS DOUBLE) THEN 1 ELSE 0 END) AS promo2_mayor_a_lista
FROM {BRONZE}.producto
GROUP BY _fecha_datos ORDER BY _fecha_datos
"""))

# COMMAND ----------

# Valores de las columnas categóricas de producto
for c in ["productos_ean", "productos_unidad_medida_presentacion", "productos_unidad_medida_referencia"]:
    print(f"--- {c}")
    display(prod.groupBy(c).count().orderBy(F.desc("count")).limit(15))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Sucursales: ubicación y códigos

# COMMAND ----------

display(spark.sql(f"""
WITH g AS (
  SELECT *, try_cast(sucursales_latitud AS DOUBLE) AS lat, try_cast(sucursales_longitud AS DOUBLE) AS lon
  FROM {BRONZE}.sucursal
)
SELECT _fecha_datos,
       COUNT(*) AS filas,
       SUM(CASE WHEN lat IS NULL OR lon IS NULL THEN 1 ELSE 0 END) AS coord_nula_o_invalida,
       SUM(CASE WHEN lat IS NOT NULL AND lon IS NOT NULL
                 AND NOT (lat BETWEEN -56 AND -21 AND lon BETWEEN -74 AND -53) THEN 1 ELSE 0 END) AS coord_fuera_de_argentina,
       SUM(CASE WHEN lat = 0 OR lon = 0 THEN 1 ELSE 0 END) AS coord_en_cero
FROM g GROUP BY _fecha_datos ORDER BY _fecha_datos
"""))

# COMMAND ----------

for c in ["sucursales_provincia", "sucursales_tipo"]:
    print(f"--- {c}")
    display(suc.groupBy(c).count().orderBy(F.desc("count")))

# Formato del código postal
display(
    suc.withColumn("formato_cp",
                   F.when(F.col("sucursales_codigo_postal").rlike(r"^\d{4}$"), "4 dígitos")
                    .when(F.col("sucursales_codigo_postal").rlike(r"^[A-Za-z]\d{4}[A-Za-z]{3}$"), "CPA (letra+4+3 letras)")
                    .when(F.trim(F.col("sucursales_codigo_postal")) == "", "vacío")
                    .otherwise("otro"))
    .groupBy("formato_cp").count().orderBy(F.desc("count"))
)

# COMMAND ----------

# Comercios: versión SEPA y formato de la fecha de última actualización
display(com.groupBy("comercio_version_sepa").count().orderBy(F.desc("count")))
display(com.select("id_comercio", "id_bandera", "comercio_bandera_nombre",
                   "comercio_ultima_actualizacion", "_fecha_datos").orderBy("_fecha_datos").limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Integridad referencial entre tablas (por fecha)

# COMMAND ----------

k_suc = ["_fecha_datos", "id_comercio", "id_bandera", "id_sucursal"]
k_com = ["_fecha_datos", "id_comercio", "id_bandera"]

prod_sin_sucursal = prod.select(*k_suc).distinct().join(suc.select(*k_suc).distinct(), k_suc, "left_anti")
suc_sin_comercio = suc.select(*k_com).distinct().join(com.select(*k_com).distinct(), k_com, "left_anti")

print("Sucursales con precios que NO existen en la tabla sucursal:")
display(prod_sin_sucursal.groupBy("_fecha_datos").count().orderBy("_fecha_datos"))
print("Sucursales cuyo comercio/bandera NO existe en la tabla comercio:")
display(suc_sin_comercio.groupBy("_fecha_datos").count().orderBy("_fecha_datos"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Cambios entre fechas: ¿qué dimensión tiene historia real? (candidatas a SCD tipo 2)
# MAGIC Para cada clave natural, se cuenta cuántos valores distintos toma cada atributo a lo largo de las fechas cargadas.
# MAGIC Una clave con más de un valor distinto en un atributo es una clave que **cambió**.

# COMMAND ----------

def cambios(df, claves, atributos, nombre):
    por_clave = df.groupBy(*claves).agg(
        F.countDistinct("_fecha_datos").alias("_fechas"),
        *[F.countDistinct(a).alias(a) for a in atributos],
    )
    total = por_clave.count()
    fila = por_clave.agg(*[F.sum(F.when(F.col(a) > 1, 1).otherwise(0)).alias(a) for a in atributos]).collect()[0].asDict()
    filas = [(a, int(fila[a] or 0), round(100.0 * (fila[a] or 0) / max(total, 1), 3)) for a in atributos]
    print(f"--- {nombre}: {total:,} claves naturales")
    display(spark.createDataFrame(filas, "atributo string, claves_con_cambios long, pct double")
            .orderBy(F.desc("claves_con_cambios")))

cambios(suc, ["id_comercio", "id_bandera", "id_sucursal"],
        ["sucursales_nombre", "sucursales_tipo", "sucursales_calle", "sucursales_numero",
         "sucursales_barrio", "sucursales_codigo_postal", "sucursales_localidad", "sucursales_provincia",
         "sucursales_lunes_horario_atencion", "sucursales_sabado_horario_atencion",
         "sucursales_domingo_horario_atencion"],
        "sucursal")

cambios(com, ["id_comercio", "id_bandera"],
        ["comercio_cuit", "comercio_razon_social", "comercio_bandera_nombre",
         "comercio_bandera_url", "comercio_version_sepa", "comercio_ultima_actualizacion"],
        "comercio")

# COMMAND ----------

# Productos: cambios de descripción o marca para el mismo producto en la misma sucursal
cambios(prod, ["id_comercio", "id_bandera", "id_sucursal", "id_producto"],
        ["productos_descripcion", "productos_marca", "productos_unidad_medida_presentacion"],
        "producto (por sucursal)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Unidades de medida: todos los valores distintos

# COMMAND ----------

unidades = (
    prod.select(F.lit("presentacion").alias("campo"), F.col("productos_unidad_medida_presentacion").alias("valor"))
    .unionByName(prod.select(F.lit("referencia").alias("campo"), F.col("productos_unidad_medida_referencia").alias("valor")))
    .groupBy("campo", "valor").count()
    .orderBy("campo", F.desc("count"))
)
print("Valores distintos:", unidades.count())
display(unidades)

# COMMAND ----------

# Unidades ambiguas: qué productos las usan (para decidir a qué unidad estándar mapear)
for u in ["cmq", "EA", "UD"]:
    print(f"--- unidad = {u}")
    display(
        prod.where((F.col("productos_unidad_medida_presentacion") == u) | (F.col("productos_unidad_medida_referencia") == u))
        .select("productos_descripcion", "productos_cantidad_presentacion", "productos_unidad_medida_presentacion",
                "productos_unidad_medida_referencia", "productos_precio_lista", "productos_precio_referencia")
        .distinct().limit(8)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Códigos postales con formato "otro"

# COMMAND ----------

cp = F.col("sucursales_codigo_postal")
otros = suc.where(~cp.rlike(r"^\d{4}$") & ~cp.rlike(r"^[A-Za-z]\d{4}[A-Za-z]{3}$") & (F.trim(cp) != ""))
display(otros.groupBy("sucursales_codigo_postal").count().orderBy(F.desc("count")).limit(25))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Cambios en sucursales: valores sucesivos por sucursal
# MAGIC Se muestran solo las sucursales cuyo valor cambió, con el rango de fechas de cada valor.

# COMMAND ----------

K = ["id_comercio", "id_bandera", "id_sucursal"]

def episodios(columna: str):
    v = suc.select(*K, "_fecha_datos", F.col(columna).alias("valor"))
    cambiaron = v.groupBy(*K).agg(F.countDistinct("valor").alias("n")).where("n > 1").select(*K)
    return (v.join(cambiaron, K)
            .groupBy(*K, "valor")
            .agg(F.min("_fecha_datos").alias("desde"), F.max("_fecha_datos").alias("hasta"))
            .orderBy(*K, "desde"))

for col in ["sucursales_lunes_horario_atencion", "sucursales_sabado_horario_atencion",
            "sucursales_domingo_horario_atencion", "sucursales_calle"]:
    e = episodios(col)
    print(f"--- {col}: {e.select(*K).distinct().count()} sucursales con cambios")
    display(e.limit(40))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Cobertura diaria por cadena

# COMMAND ----------

print("Sucursales por cadena y fecha (null = la cadena no aparece ese día):")
display(suc.groupBy("id_comercio", "id_bandera").pivot("_fecha_datos").count()
        .orderBy("id_comercio", "id_bandera"))

# COMMAND ----------

print("Filas de precios por cadena y fecha:")
display(prod.groupBy("id_comercio", "id_bandera").pivot("_fecha_datos").count()
        .orderBy("id_comercio", "id_bandera"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12. Comercios con datos desactualizados
# MAGIC Días entre la fecha de los datos y la "última actualización" informada por el comercio (solo filas reales de comercio).

# COMMAND ----------

reales = com.where(F.col("id_comercio").rlike(r"^\d+$") & F.col("id_bandera").rlike(r"^\d+$"))
frescura = reales.withColumn(
    "dias_sin_actualizar",
    F.datediff(F.col("_fecha_datos"), F.to_date(F.substring("comercio_ultima_actualizacion", 1, 10))),
)
print("Distribución de días sin actualizar:")
display(frescura.groupBy("dias_sin_actualizar").count().orderBy("dias_sin_actualizar"))

print("Comercios con más de 3 días sin actualizar:")
display(frescura.where("dias_sin_actualizar > 3")
        .select("_fecha_datos", "id_comercio", "id_bandera", "comercio_bandera_nombre",
                "comercio_ultima_actualizacion", "dias_sin_actualizar")
        .orderBy("id_comercio", "_fecha_datos"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 13. Hallazgos y reglas aplicadas en Silver
# MAGIC
# MAGIC | # | Hallazgo (con número) | Regla en Silver | ¿Qué pasa con el registro? |
# MAGIC |---|---|---|---|
# MAGIC | 1 | 119 de 317 filas de `comercio` (37,5 %) no son comercios: líneas "Última actualización…" y filas vacías | Solo se conservan filas con `id_comercio` e `id_bandera` numéricos | Rechazado (`no_es_comercio`); quedan 198 filas |
# MAGIC | 2 | `comercio_version_sepa` viene en 3 formatos (`1.0`, `1`, `1.00`) | Se convierte a número | Normalizado |
# MAGIC | 3 | Textos con espacios sobrantes y valores vacíos | `trim`; vacío pasa a NULL | Normalizado |
# MAGIC | 4 | Provincia escrita "Buenos Aires" (7 filas) en vez de `AR-B` | Se unifica al código ISO | Normalizado |
# MAGIC | 5 | Código postal de 8 dígitos con ceros de relleno en 6.006 filas (42,9 %) | Se conservan los 4 dígitos | Normalizado (flag `cp_valido`) |
# MAGIC | 6 | 1 sucursal por día con coordenadas fuera de Argentina | Coordenadas pasan a NULL | Se conserva con `coord_valida = false` |
# MAGIC | 7 | `precio_referencia` ≤ 0 en 5.936 filas (0,10 %); `cantidad_presentacion` ≤ 0 en 6.083 (0,11 %) | El campo pasa a NULL | Se conserva con flag (el precio de lista es válido) |
# MAGIC | 8 | `precio_lista` sin valores inválidos (0 casos) | Si fuera vacío, no numérico o ≤ 0, se rechaza | Rechazado (`precio_lista_invalido`) |
# MAGIC | 9 | 71 variantes de unidades de medida (`gr`, `GRM`, `ml.`, `cmq`, `cc`…) | Tabla `ref_unidad_medida` con unidad estándar y factor | Normalizado; 0 sin mapeo |
# MAGIC | 10 | El precio de referencia de la cadena difiere del calculado en el 32,9 % de las filas | Se calcula `precio_por_unidad_base` | Se conservan ambos; Gold usa el calculado |
# MAGIC | 11 | Comercios 11 y 47 con datos congelados (desde 2017, 2021 y 2025): 126.665 filas (2,2 %) | `dato_desactualizado` si pasan más de 7 días sin actualizar | Se conserva con flag; Gold lo excluye |
# MAGIC | 12 | Duplicados: 0 en sucursal y precio. Integridad entre tablas: 0 huérfanos | Reglas de unicidad e integridad activas | Rechazado (`clave_duplicada`, `sucursal_inexistente`) si aparecen |
# MAGIC | 13 | Cobertura diaria irregular: el comercio 24 faltó 3 de 7 días, el 9 el 27/11 y el 13 publicó la mitad de sus sucursales el 29/11 | No es regla de limpieza: se mide como cobertura en Gold | El SCD2 no cierra una versión solo porque falte un día |
# MAGIC
# MAGIC **Dimensión elegida para SCD tipo 2:** `dim_sucursal`. Hay cambios reales en 7 días: 60 sucursales del comercio 13 cambiaron el horario de lunes y sábado entre el 24 y el 25/11, y una sucursal del comercio 15 cambió la calle el 28/11.