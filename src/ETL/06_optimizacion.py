# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 06 · Optimización de `fact_precio` (Delta)
# MAGIC
# MAGIC ## Qué pasó al medir la tabla real
# MAGIC `gold.fact_precio` hoy ocupa **1 archivo de ~30 MB**: la primera carga escribió los 9 días de golpe. Por eso `OPTIMIZE` no tenía nada que compactar (0 archivos agregados, 0 removidos) y los tiempos antes/después fueron iguales (689 ms → 665 ms y 576 ms → 585 ms: diferencias dentro del ruido).
# MAGIC
# MAGIC ## Por qué igual hay que optimizar
# MAGIC En producción el pipeline carga **un día por vez**, y cada carga agrega al menos un archivo. Con el tiempo la tabla se llena de archivos chicos, y cada consulta tiene que abrir más archivos de los necesarios.
# MAGIC
# MAGIC ## Experimento
# MAGIC Para mostrar el efecto sin esperar meses, se crea una **copia** de la tabla cargada **día por día** (como lo hace el pipeline diario), se mide, se aplica `OPTIMIZE ... ZORDER BY` y se vuelve a medir. La tabla real no se toca.
# MAGIC
# MAGIC ## Decisiones
# MAGIC | Decisión | Por qué |
# MAGIC |---|---|
# MAGIC | **No particionar** | ~800 mil filas y pocos MB por día: particionar por fecha crearía muchos archivos diminutos |
# MAGIC | `OPTIMIZE ... ZORDER BY (sk_producto, fecha_datos)` | Junta los archivos chicos y ordena los datos por las columnas que más se filtran. Delta guarda mínimo y máximo de cada columna por archivo, así puede saltear los que no contienen el producto o la fecha buscados (*data skipping*) |
# MAGIC | `optimizeWrite` + `autoCompact` (ya activados en la tabla real) | Las cargas diarias escriben archivos de buen tamaño y se compactan solas |
# MAGIC | `VACUUM` | Borra los archivos que quedaron sin uso después de optimizar |
# MAGIC
# MAGIC **Cómo leer el resultado:** con ~30 MB el tiempo de consulta está dominado por costos fijos, así que lo medible es la **cantidad de archivos** (de ~9 a 1). El efecto en tiempo crecería con el volumen.

# COMMAND ----------

import time
from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "precios_sepa", "Catálogo")
dbutils.widgets.dropdown("borrar_simulacion", "no", ["no", "si"], "Borrar la tabla de simulación al terminar")
CAT = dbutils.widgets.get("catalogo")
GOLD = f"{CAT}.gold"
T = f"{GOLD}.fact_precio"                 # tabla real (no se modifica)
S = f"{GOLD}.fact_precio_simulacion"      # copia cargada día por día

prods = [r[0] for r in spark.table(f"{GOLD}.dim_producto").select("sk_producto").limit(10).collect()]
fecha_max = spark.table(f"{GOLD}.dim_fecha").agg(F.max("fecha")).collect()[0][0]

def consultas(tabla: str):
    q1 = [f"SELECT fecha_datos, AVG(precio_lista) AS p FROM {tabla} WHERE sk_producto = {sk} "
          f"GROUP BY fecha_datos ORDER BY fecha_datos" for sk in prods]          # evolución de un producto
    q2 = [f"SELECT sk_sucursal, precio_lista FROM {tabla} WHERE sk_producto = {sk} "
          f"AND fecha_datos = DATE'{fecha_max}'" for sk in prods]                # precios de un producto en un día
    return q1, q2

def medir(qs) -> float:
    """Tiempo promedio por consulta en ms (una pasada de calentamiento y se mide la segunda)."""
    for q in qs:
        spark.sql(q).collect()
    t0 = time.perf_counter()
    for q in qs:
        spark.sql(q).collect()
    return round((time.perf_counter() - t0) * 1000 / len(qs), 1)

def estado(tabla: str, etapa: str, escenario: str):
    d = spark.sql(f"DESCRIBE DETAIL {tabla}").select("numFiles", "sizeInBytes").collect()[0]
    q1, q2 = consultas(tabla)
    return (escenario, etapa, int(d["numFiles"]), round(d["sizeInBytes"] / 1e6, 1), medir(q1), medir(q2))

d = spark.sql(f"DESCRIBE DETAIL {T}").select("numFiles", "sizeInBytes").collect()[0]
print(f"Tabla real {T}: {d['numFiles']} archivo(s), {d['sizeInBytes']/1e6:.1f} MB")

# COMMAND ----------

# 1) SIMULACION: copia de la tabla cargada día por día (un INSERT por fecha, como el pipeline diario)
spark.sql(f"DROP TABLE IF EXISTS {S}")
spark.sql(f"CREATE TABLE {S} AS SELECT * FROM {T} WHERE 1 = 0")
spark.sql(f"ALTER TABLE {S} SET TBLPROPERTIES (delta.autoOptimize.optimizeWrite = false, delta.autoOptimize.autoCompact = false)")

fechas = [r[0] for r in spark.table(T).select("fecha_datos").distinct().orderBy("fecha_datos").collect()]
for f in fechas:
    spark.sql(f"INSERT INTO {S} SELECT * FROM {T} WHERE fecha_datos = DATE'{f}'")
d = spark.sql(f"DESCRIBE DETAIL {S}").select("numFiles", "sizeInBytes").collect()[0]
print(f"Simulación cargada en {len(fechas)} pasos: {d['numFiles']} archivos, {d['sizeInBytes']/1e6:.1f} MB")

# COMMAND ----------

# 2) ANTES
antes = estado(S, "1_antes", "simulacion_cargas_diarias")
print("Antes:", antes)

# COMMAND ----------

# 3) OPTIMIZACION
display(spark.sql(f"OPTIMIZE {S} ZORDER BY (sk_producto, fecha_datos)"))

# COMMAND ----------

# 4) DESPUES
despues = estado(S, "2_despues", "simulacion_cargas_diarias")
print("Después:", despues)

# COMMAND ----------

# 5) EVIDENCIA (queda en gold.evidencia_optimizacion)
ev = spark.createDataFrame(
    [antes, despues],
    "escenario string, etapa string, archivos long, tamano_mb double, "
    "ms_promedio_evolucion_producto double, ms_promedio_precios_dia double",
).withColumn("medido_en", F.current_timestamp())
ev.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{GOLD}.evidencia_optimizacion")
display(ev.drop("medido_en"))
print(f"Archivos: {antes[2]} → {despues[2]} | evolución de un producto: {antes[4]} ms → {despues[4]} ms | "
      f"precios de un producto en un día: {antes[5]} ms → {despues[5]} ms")

# COMMAND ----------

# 6) HISTORIAL DE LA TABLA DE SIMULACION (muestra los archivos agregados/removidos por OPTIMIZE)
display(
    spark.sql(f"DESCRIBE HISTORY {S}")
    .select("version", "timestamp", "operation", "operationMetrics")
    .orderBy(F.desc("version")).limit(5)
)

# COMMAND ----------

# 7) LIMPIEZA y mantenimiento
if dbutils.widgets.get("borrar_simulacion") == "si":
    spark.sql(f"DROP TABLE IF EXISTS {S}")
    print("Tabla de simulación borrada")
spark.sql(f"VACUUM {T}")
print("VACUUM ejecutado sobre la tabla real")