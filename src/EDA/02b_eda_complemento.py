# Databricks notebook source
# MAGIC %md
# MAGIC # EDA complementario sobre Bronze
# MAGIC Cierra las preguntas que dejó `02_eda_bronze` antes de escribir Silver:
# MAGIC 1. Todos los valores de unidades de medida (para armar el mapeo de normalización).
# MAGIC 2. Códigos postales con formato "otro".
# MAGIC 3. Ejemplos de cambios en sucursales (¿cambios reales o de formato?) → decide el SCD tipo 2.
# MAGIC 4. Cobertura diaria por cadena (sucursales y filas de precios por fecha).
# MAGIC 5. Comercios con datos desactualizados.

# COMMAND ----------

dbutils.widgets.text("catalogo", "precios_sepa", "Catálogo")
CAT = dbutils.widgets.get("catalogo")
BRONZE = f"{CAT}.bronze"

from pyspark.sql import functions as F

prod = spark.table(f"{BRONZE}.producto")
suc = spark.table(f"{BRONZE}.sucursal")
com = spark.table(f"{BRONZE}.comercio")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Unidades de medida: todos los valores distintos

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
# MAGIC ## 2. Códigos postales con formato "otro"

# COMMAND ----------

cp = F.col("sucursales_codigo_postal")
otros = suc.where(~cp.rlike(r"^\d{4}$") & ~cp.rlike(r"^[A-Za-z]\d{4}[A-Za-z]{3}$") & (F.trim(cp) != ""))
display(otros.groupBy("sucursales_codigo_postal").count().orderBy(F.desc("count")).limit(25))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Cambios en sucursales: valores sucesivos por sucursal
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
# MAGIC ## 4. Cobertura diaria por cadena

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
# MAGIC ## 5. Comercios con datos desactualizados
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
