# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Optimización de `fact_precio` (Delta)
# MAGIC
# MAGIC **Problema:** `fact_precio` se carga día por día, y cada carga deja varios archivos chicos. Con muchos archivos chicos, cada consulta tiene que abrir más archivos de los necesarios.
# MAGIC
# MAGIC **Decisiones**
# MAGIC | Decisión | Por qué |
# MAGIC |---|---|
# MAGIC | **No particionar** la tabla | ~800 mil filas por día y pocas decenas de MB por día: particionar por fecha crearía muchos archivos diminutos |
# MAGIC | `OPTIMIZE ... ZORDER BY (sk_producto, fecha_datos)` | Junta los archivos chicos y ordena los datos por las columnas que más se filtran. Delta guarda el mínimo y el máximo de cada columna por archivo, así puede **saltear los archivos que no contienen** el producto o la fecha buscados (*data skipping*) |
# MAGIC | `optimizeWrite` + `autoCompact` | Las cargas diarias futuras ya escriben archivos de buen tamaño y se compactan solas |
# MAGIC | `VACUUM` | Borra los archivos viejos que quedaron sin uso después de optimizar |
# MAGIC
# MAGIC **Evidencia:** cantidad de archivos, tamaño y tiempo promedio de dos consultas típicas del dashboard, antes y después. Como el volumen es chico, la mejora de tiempo puede ser modesta: lo más claro es la reducción de archivos.

# COMMAND ----------

import time
from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "precios_sepa", "Catálogo")
CAT = dbutils.widgets.get("catalogo")
GOLD = f"{CAT}.gold"
T = f"{GOLD}.fact_precio"

# Consultas típicas del dashboard (se usan los mismos productos antes y después)
prods = [r[0] for r in spark.table(f"{GOLD}.dim_producto").select("sk_producto").limit(10).collect()]
fecha_max = spark.table(f"{GOLD}.dim_fecha").agg(F.max("fecha")).collect()[0][0]

Q1 = [f"SELECT fecha_datos, AVG(precio_lista) AS p FROM {T} WHERE sk_producto = {sk} "
      f"GROUP BY fecha_datos ORDER BY fecha_datos" for sk in prods]            # evolución de un producto
Q2 = [f"SELECT sk_sucursal, precio_lista FROM {T} WHERE sk_producto = {sk} "
      f"AND fecha_datos = DATE'{fecha_max}'" for sk in prods]                  # precios de un producto en un día

def medir(consultas) -> float:
    """Tiempo promedio por consulta en ms (se ejecuta una vez de calentamiento y se mide la segunda)."""
    for q in consultas:
        spark.sql(q).collect()
    t0 = time.perf_counter()
    for q in consultas:
        spark.sql(q).collect()
    return round((time.perf_counter() - t0) * 1000 / len(consultas), 1)

def estado(etapa: str):
    d = spark.sql(f"DESCRIBE DETAIL {T}").select("numFiles", "sizeInBytes").collect()[0]
    return (etapa, int(d["numFiles"]), round(d["sizeInBytes"] / 1e6, 1), medir(Q1), medir(Q2))

# COMMAND ----------

# 1) ANTES
antes = estado("1_antes")
print("Antes:", antes)

# COMMAND ----------

# 2) OPTIMIZACION
spark.sql(f"""ALTER TABLE {T} SET TBLPROPERTIES (
    delta.autoOptimize.optimizeWrite = true,
    delta.autoOptimize.autoCompact = true)""")
display(spark.sql(f"OPTIMIZE {T} ZORDER BY (sk_producto, fecha_datos)"))

# COMMAND ----------

# 3) DESPUES
despues = estado("2_despues")
print("Después:", despues)

# COMMAND ----------

# 4) EVIDENCIA (queda guardada en gold.evidencia_optimizacion)
ev = spark.createDataFrame(
    [antes, despues],
    "etapa string, archivos long, tamano_mb double, ms_promedio_evolucion_producto double, ms_promedio_precios_dia double",
).withColumn("medido_en", F.current_timestamp())
ev.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{GOLD}.evidencia_optimizacion")
display(ev.drop("medido_en"))

print(f"Archivos: {antes[1]} → {despues[1]} | Consulta 'evolución de un producto': {antes[3]} ms → {despues[3]} ms | "
      f"Consulta 'precios de un producto en un día': {antes[4]} ms → {despues[4]} ms")

# COMMAND ----------

# 5) MANTENIMIENTO E HISTORIAL
spark.sql(f"VACUUM {T}")
display(
    spark.sql(f"DESCRIBE HISTORY {T}")
    .select("version", "timestamp", "operation", "operationMetrics")
    .orderBy(F.desc("version")).limit(10)
)
