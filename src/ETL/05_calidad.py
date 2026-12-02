# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 · Calidad de datos
# MAGIC
# MAGIC Ejecuta validaciones sobre Bronze, Silver y Gold, guarda el resultado en `gold.calidad_resultados` (queda el historial de cada ejecución) y **falla el notebook si se rompe una regla bloqueante**. Así, dentro de un Job, una falla de calidad se ve como una tarea fallida.
# MAGIC
# MAGIC **Tipos de validación:** nulos · unicidad · tipos de datos · rangos · coherencia entre tablas (integridad) · frescura y cobertura.
# MAGIC
# MAGIC **Severidad**
# MAGIC - **bloqueante:** si se incumple, el resultado es `FALLA` y el pipeline se detiene.
# MAGIC - **advertencia:** si se incumple, el resultado es `ALERTA`: se informa pero el pipeline sigue.
# MAGIC
# MAGIC **Qué pasa con los registros que incumplen:** cada regla indica su acción en la columna `accion` (rechazo a `silver.rechazados`, campo en NULL con flag, o solo informe). Los registros rechazados no se pierden: quedan guardados con su motivo.
# MAGIC
# MAGIC **Demo de fallo:** con el parámetro `simular_fallo = si` se agrega una regla bloqueante que falla a propósito (no se guarda esa ejecución).

# COMMAND ----------

import datetime as dt
import uuid
from pyspark.sql import functions as F, Window

dbutils.widgets.text("catalogo", "precios_sepa", "Catálogo")
dbutils.widgets.dropdown("simular_fallo", "no", ["no", "si"], "Simular un fallo (demo)")

CAT = dbutils.widgets.get("catalogo")
SIMULAR = dbutils.widgets.get("simular_fallo") == "si"
BRONZE, SILVER, GOLD = f"{CAT}.bronze", f"{CAT}.silver", f"{CAT}.gold"
NK = ["id_comercio", "id_bandera", "id_sucursal"]

EJECUCION_ID = str(uuid.uuid4())[:8]
TS = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
RESULTADOS = []

def regla(capa, tabla, nombre, tipo, severidad, evaluadas, incumplen, accion, detalle=""):
    evaluadas, incumplen = int(evaluadas or 0), int(incumplen or 0)
    pct = round(100.0 * incumplen / evaluadas, 4) if evaluadas else 0.0
    if incumplen == 0:
        resultado = "OK"
    elif severidad == "bloqueante":
        resultado = "FALLA"
    else:
        resultado = "ALERTA"
    RESULTADOS.append((EJECUCION_ID, TS, capa, tabla, nombre, tipo, severidad,
                       evaluadas, incumplen, pct, resultado, accion, detalle))

print("Ejecución:", EJECUCION_ID)

# COMMAND ----------

# 1) BRONZE: coherencia con lo informado por la ingesta
mapa = {"comercio": "comercio_filas", "sucursal": "sucursal_conservadas", "producto": "producto_filas_conservadas"}
comparadas = distintas = 0
for tabla, col_ctrl in mapa.items():
    esperado = spark.table(f"{BRONZE}.control_ingesta").groupBy("fecha_datos").agg(
        F.coalesce(F.sum(col_ctrl), F.lit(0)).alias("esperado"))
    real = spark.table(f"{BRONZE}.{tabla}").groupBy(F.col("_fecha_datos").alias("fecha_datos")).agg(
        F.count("*").alias("real"))
    cmp = esperado.join(real, "fecha_datos", "full_outer").na.fill(0, ["esperado", "real"])
    comparadas += cmp.count()
    distintas += cmp.where("esperado <> real").count()
regla("bronze", "comercio, sucursal, producto", "Filas cargadas = filas informadas por la ingesta", "coherencia",
      "bloqueante", comparadas, distintas,
      "Si no coincide, Bronze falla y no se avanza a Silver", f"{comparadas} combinaciones tabla/fecha comparadas")

# COMMAND ----------

# 2) SILVER: conciliación y reglas sobre precio
cs = spark.table(f"{SILVER}.control_silver")
regla("silver", "comercio, sucursal, precio", "Filas Bronze = filas Silver + filas rechazadas", "coherencia",
      "bloqueante", cs.count(), cs.where(~F.col("ok")).count(),
      "Si no coincide, Silver falla: hay registros perdidos", "Revisa silver.control_silver")

sp = spark.table(f"{SILVER}.precio")
a = sp.agg(
    F.count("*").alias("n"),
    F.sum(F.when(F.col("precio_lista").isNull(), 1).otherwise(0)).alias("lista_nulo"),
    F.sum(F.when(F.col("precio_lista") <= 0, 1).otherwise(0)).alias("lista_no_pos"),
    F.sum(F.when(F.col("id_comercio").isNull() | F.col("id_bandera").isNull()
                 | F.col("id_sucursal").isNull() | F.col("id_producto").isNull(), 1).otherwise(0)).alias("claves_nulas"),
    F.sum(F.when(F.coalesce(F.col("precio_promo1") > F.col("precio_lista"), F.lit(False))
                 | F.coalesce(F.col("precio_promo2") > F.col("precio_lista"), F.lit(False)), 1).otherwise(0)).alias("promo_mayor"),
    F.sum(F.col("flag_precio_referencia_invalido").cast("int")).alias("ref_inv"),
    F.sum(F.col("flag_cantidad_presentacion_invalida").cast("int")).alias("cant_inv"),
    F.sum(F.col("flag_unidad_sin_mapeo").cast("int")).alias("uni_sin_mapeo"),
    F.sum(F.col("comercio_desactualizado").cast("int")).alias("desact"),
).collect()[0]
n = a["n"]

regla("silver", "precio", "precio_lista no nulo", "nulos", "bloqueante", n, a["lista_nulo"],
      "Si falta, el registro se rechaza a silver.rechazados (precio_lista_invalido)")
regla("silver", "precio", "Claves de comercio, bandera, sucursal y producto no nulas", "nulos", "bloqueante", n, a["claves_nulas"],
      "Se rechaza a silver.rechazados (clave_invalida)")
regla("silver", "precio", "precio_lista mayor a cero", "rango", "bloqueante", n, a["lista_no_pos"],
      "Se rechaza a silver.rechazados (precio_lista_invalido)")
dup = sp.groupBy("fecha_datos", *NK, "id_producto").count().where("count > 1").count()
regla("silver", "precio", "Clave única (fecha, comercio, bandera, sucursal, producto)", "unicidad", "bloqueante", n, dup,
      "Los duplicados se rechazan a silver.rechazados (clave_duplicada)", "Cuenta claves repetidas")
regla("silver", "precio", "Precio promocional no mayor al precio de lista", "coherencia", "advertencia", n, a["promo_mayor"],
      "Solo se informa; la fila se conserva")
regla("silver", "precio", "precio_referencia válido (> 0)", "rango", "advertencia", n, a["ref_inv"],
      "El campo pasa a NULL y se marca con flag; la fila se conserva")
regla("silver", "precio", "cantidad_presentacion válida (> 0)", "rango", "advertencia", n, a["cant_inv"],
      "El campo pasa a NULL y se marca con flag; la fila se conserva")
regla("silver", "precio", "Unidad de medida con mapeo definido", "coherencia", "advertencia", n, a["uni_sin_mapeo"],
      "Se marca con flag; la fila se conserva")
regla("silver", "precio", "Precio de un comercio con datos actualizados", "frescura", "advertencia", n, a["desact"],
      "Se marca con flag; Gold lo excluye de las comparaciones",
      "Comercios 11 (Changomas) y 47 (Unicoop): sin actualizar hace meses o años")

# COMMAND ----------

# 3) SILVER: sucursal y comercio
ss = spark.table(f"{SILVER}.sucursal")
ns = ss.count()
b = ss.agg(
    F.sum(F.when(F.col("provincia_codigo").isNull(), 1).otherwise(0)).alias("prov_nula"),
    F.sum(F.when(~F.col("coord_valida"), 1).otherwise(0)).alias("coord_inv"),
    F.sum(F.when(F.col("cp_valido") == False, 1).otherwise(0)).alias("cp_inv"),  # noqa: E712
).collect()[0]
ref_prov = spark.table(f"{SILVER}.ref_provincia").select(F.col("codigo_iso").alias("provincia_codigo"))
fuera_ref = ss.where(F.col("provincia_codigo").isNotNull()).join(ref_prov, "provincia_codigo", "left_anti").count()

regla("silver", "sucursal", "provincia informada", "nulos", "advertencia", ns, b["prov_nula"],
      "Se conserva con provincia NULL")
regla("silver", "sucursal", "provincia es un código ISO válido (ref_provincia)", "coherencia", "advertencia", ns, fuera_ref,
      "Se conserva y se informa")
regla("silver", "sucursal", "Coordenadas dentro de Argentina", "rango", "advertencia", ns, b["coord_inv"],
      "Las coordenadas pasan a NULL y coord_valida = false; la fila se conserva")
regla("silver", "sucursal", "Código postal normalizable a 4 dígitos", "tipos", "advertencia", ns, b["cp_inv"],
      "Se conserva con cp_valido = false")
dup_s = ss.groupBy("fecha_datos", *NK).count().where("count > 1").count()
regla("silver", "sucursal", "Clave única (fecha, comercio, bandera, sucursal)", "unicidad", "bloqueante", ns, dup_s,
      "Los duplicados se rechazan a silver.rechazados (clave_duplicada)")

sc = spark.table(f"{SILVER}.comercio")
dup_c = sc.groupBy("fecha_datos", "id_comercio", "id_bandera").count().where("count > 1").count()
regla("silver", "comercio", "Clave única (fecha, comercio, bandera)", "unicidad", "bloqueante", sc.count(), dup_c,
      "Los duplicados se rechazan a silver.rechazados (clave_duplicada)")

# Tipos de datos esperados
ESPERADOS = {
    f"{SILVER}.precio": {"fecha_datos": "date", "id_comercio": "int", "id_bandera": "int", "id_sucursal": "string",
                         "precio_lista": "decimal(12,2)", "precio_por_unidad_base": "double"},
    f"{SILVER}.sucursal": {"fecha_datos": "date", "id_comercio": "int", "latitud": "double",
                           "longitud": "double", "coord_valida": "boolean"},
    f"{SILVER}.comercio": {"fecha_datos": "date", "id_comercio": "int", "id_bandera": "int",
                           "version_sepa": "decimal(4,2)", "ultima_actualizacion": "timestamp"},
    f"{GOLD}.fact_precio": {"sk_fecha": "int", "sk_sucursal": "bigint", "sk_comercio": "bigint",
                            "sk_producto": "bigint", "precio_lista": "decimal(12,2)"},
}
revisadas, malas, detalle_tipos = 0, 0, []
for tabla, cols in ESPERADOS.items():
    reales = dict(spark.table(tabla).dtypes)
    for c, t in cols.items():
        revisadas += 1
        if reales.get(c) != t:
            malas += 1
            detalle_tipos.append(f"{tabla}.{c}: esperado {t}, real {reales.get(c)}")
regla("silver/gold", "precio, sucursal, comercio, fact_precio", "Tipos de datos esperados", "tipos", "bloqueante",
      revisadas, malas, "Si cambia un tipo, el pipeline falla antes de publicar", "; ".join(detalle_tipos))

# COMMAND ----------

# 4) GOLD: integridad entre tablas y validez del SCD2
fp = spark.table(f"{GOLD}.fact_precio")
nf = fp.count()

def huerfanos(dim: str, clave: str) -> int:
    return fp.join(spark.table(f"{GOLD}.{dim}").select(clave), clave, "left_anti").count()

for dim, clave, nombre in [("dim_sucursal", "sk_sucursal", "sucursal"), ("dim_comercio", "sk_comercio", "comercio"),
                           ("dim_producto", "sk_producto", "producto")]:
    regla("gold", "fact_precio", f"Todo precio tiene {nombre} en {dim}", "integridad", "bloqueante", nf,
          huerfanos(dim, clave), "Si falla, el modelo está roto: no se publica el dashboard")
fecha_ok = spark.table(f"{GOLD}.dim_fecha").select(F.col("sk_fecha").alias("sk_fecha"))
regla("gold", "fact_precio", "Todo precio tiene fecha en dim_fecha", "integridad", "bloqueante", nf,
      fp.join(fecha_ok, "sk_fecha", "left_anti").count(), "Si falla, el modelo está roto")

sil_f = spark.table(f"{SILVER}.precio").groupBy("fecha_datos").agg(F.count("*").alias("silver"))
gol_f = fp.groupBy("fecha_datos").agg(F.count("*").alias("gold"))
cmp_f = sil_f.join(gol_f, "fecha_datos", "full_outer").na.fill(0, ["silver", "gold"])
regla("gold", "fact_precio", "Filas de fact_precio = filas de silver.precio (por fecha)", "coherencia", "bloqueante",
      cmp_f.count(), cmp_f.where("silver <> gold").count(), "Si no coincide, se perdieron o duplicaron precios")

ds = spark.table(f"{GOLD}.dim_sucursal")
nd = ds.count()
regla("gold", "dim_sucursal", "Clave sustituta única", "unicidad", "bloqueante", nd,
      nd - ds.select("sk_sucursal").distinct().count(), "Si falla, el SCD2 generó versiones repetidas")
vig = ds.where("es_vigente").groupBy(*NK).count()
n_suc = ds.select(*NK).distinct().count()
regla("gold", "dim_sucursal", "Exactamente una versión vigente por sucursal", "unicidad", "bloqueante", n_suc,
      (n_suc - vig.count()) + vig.where("count > 1").count(), "Si falla, el historial SCD2 es inconsistente")
regla("gold", "dim_sucursal", "es_vigente coherente con fecha_fin", "coherencia", "bloqueante", nd,
      ds.where((F.col("es_vigente") & F.col("fecha_fin").isNotNull())
               | (~F.col("es_vigente") & F.col("fecha_fin").isNull())).count(),
      "Vigente debe tener fecha_fin nula; las versiones cerradas deben tener fecha_fin")
w = Window.partitionBy(*NK).orderBy("fecha_inicio")
solapes = (ds.withColumn("_prev_fin", F.lag("fecha_fin").over(w))
           .where((F.col("_prev_fin").isNotNull() & (F.col("fecha_inicio") <= F.col("_prev_fin")))
                  | (F.col("fecha_fin").isNotNull() & (F.col("fecha_fin") < F.col("fecha_inicio")))).count())
regla("gold", "dim_sucursal", "Versiones sin solapes y con fechas ordenadas", "coherencia", "bloqueante", nd, solapes,
      "Si falla, un precio podría asociarse a dos versiones de la misma sucursal")

# COMMAND ----------

# 5) FRESCURA DE LA INGESTA Y COBERTURA POR CADENA
ultima = fp.agg(F.max("fecha_datos")).collect()[0][0]
dias = (dt.date.today() - ultima).days
regla("gold", "fact_precio", "Datos de los últimos 2 días", "frescura", "advertencia", 1, 1 if dias > 2 else 0,
      "Si falla, revisar la ingesta diaria (tarea programada en la PC)", f"Última fecha de datos: {ultima} ({dias} días)")

cob = spark.table(f"{GOLD}.vw_cobertura_diaria")
ausencias = cob.where(~F.col("publico_ese_dia"))
detalle_aus = ", ".join(f"{r['cadena']} x{r['count']}" for r in
                        ausencias.groupBy("cadena").count().orderBy(F.desc("count")).collect())
regla("gold", "vw_cobertura_diaria", "Cada cadena publica todos los días", "cobertura", "advertencia", cob.count(),
      ausencias.count(), "Solo se informa; el SCD2 no cierra versiones por ausencia y las métricas usan los días publicados",
      f"Ausencias por cadena: {detalle_aus}")

# COMMAND ----------

# 6) REGLA SIMULADA (solo para la demostración de un fallo)
if SIMULAR:
    regla("gold", "(simulación)", "Fallo simulado para la demostración", "simulación", "bloqueante", 1, 1,
          "Ninguna: esta ejecución no se guarda", "Parámetro simular_fallo = si")

# COMMAND ----------

# 7) RESULTADOS
esquema = ("ejecucion_id string, ejecutado_en timestamp, capa string, tabla string, regla string, tipo string, "
           "severidad string, filas_evaluadas long, filas_incumplen long, pct_incumple double, resultado string, "
           "accion string, detalle string")
res = spark.createDataFrame(RESULTADOS, esquema)

if not SIMULAR:
    res.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{GOLD}.calidad_resultados")
    spark.sql(f"""
        CREATE OR REPLACE VIEW {GOLD}.vw_calidad_ultima_ejecucion AS
        SELECT * FROM {GOLD}.calidad_resultados
        WHERE ejecutado_en = (SELECT MAX(ejecutado_en) FROM {GOLD}.calidad_resultados)
    """)

display(res.orderBy(F.when(F.col("resultado") == "FALLA", 0).when(F.col("resultado") == "ALERTA", 1).otherwise(2),
                    "capa", "tabla"))
print("Resumen:")
display(res.groupBy("resultado").count().orderBy("resultado"))

print("Registros rechazados en Silver (qué pasa con los que incumplen):")
display(spark.table(f"{SILVER}.rechazados").groupBy("tabla_origen", "motivo").count().orderBy("tabla_origen", "motivo"))

# COMMAND ----------

# 8) CORTE DEL PIPELINE SI HAY FALLAS BLOQUEANTES
fallas = res.where("resultado = 'FALLA'").collect()
if fallas:
    lista = "; ".join(f"{r['tabla']}: {r['regla']} ({r['filas_incumplen']} filas)" for r in fallas)
    raise AssertionError(f"Calidad: {len(fallas)} regla(s) bloqueante(s) incumplida(s) → {lista}")
print("Calidad OK: ninguna regla bloqueante incumplida")