# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 · Silver — limpieza, tipos y reglas de negocio
# MAGIC
# MAGIC **Entrada:** tablas `bronze.comercio`, `bronze.sucursal` y `bronze.producto` (todo STRING).
# MAGIC **Salida (schema `silver`):**
# MAGIC
# MAGIC | Tabla | Contenido |
# MAGIC |---|---|
# MAGIC | `ref_unidad_medida` | Mapeo de las 71 variantes de unidades a una unidad estándar y un factor a unidad base (kg, l, unidad) |
# MAGIC | `ref_provincia` | Códigos ISO 3166-2 de provincias y su nombre |
# MAGIC | `comercio` | Solo comercios reales, tipos corregidos, frescura del dato (`dato_desactualizado`) |
# MAGIC | `sucursal` | Provincia y código postal normalizados, coordenadas validadas, horarios limpios |
# MAGIC | `precio` | Precios con tipos numéricos, unidades normalizadas y **precio por unidad base comparable entre cadenas** |
# MAGIC | `rechazados` | Registros que no cumplen las reglas, con motivo y el registro original en JSON |
# MAGIC | `control_silver` | Conciliación por fecha: filas Bronze = filas Silver + filas rechazadas |
# MAGIC
# MAGIC **Política:** *rechazar* (no es una entidad, clave inválida o precio principal inválido) · *conservar con el campo en NULL y un flag* (campos secundarios inválidos) · *normalizar* (formatos y unidades).
# MAGIC
# MAGIC **Idempotente:** reprocesa por fecha con `replaceWhere`; se puede ejecutar varias veces sin duplicar.

# COMMAND ----------

import datetime as dt
from functools import reduce
from pyspark.sql import functions as F, Window

dbutils.widgets.text("catalogo", "precios_sepa", "Catálogo")
dbutils.widgets.text("fechas", "pendientes", "Fechas: pendientes | todas | AAAA-MM-DD,AAAA-MM-DD")
dbutils.widgets.text("umbral_dias_desactualizado", "7", "Días sin actualizar para marcar dato desactualizado")

CAT = dbutils.widgets.get("catalogo")
UMBRAL = int(dbutils.widgets.get("umbral_dias_desactualizado"))
BRONZE, SILVER = f"{CAT}.bronze", f"{CAT}.silver"
DIAS = ["lunes", "martes", "miercoles", "jueves", "viernes", "sabado", "domingo"]
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER}")

# COMMAND ----------

# 1) FECHAS A PROCESAR
def existe(tabla: str) -> bool:
    return spark.catalog.tableExists(f"{SILVER}.{tabla}")

bronze_fechas = sorted(r[0] for r in spark.table(f"{BRONZE}.producto").select("_fecha_datos").distinct().collect())

def resolver_fechas():
    v = dbutils.widgets.get("fechas").strip().lower()
    if v == "todas":
        return bronze_fechas
    if v == "pendientes":
        if not existe("precio"):
            return bronze_fechas
        hechas = {r[0] for r in spark.table(f"{SILVER}.precio").select("fecha_datos").distinct().collect()}
        return [f for f in bronze_fechas if f not in hechas]
    pedidas = {dt.date.fromisoformat(x.strip()) for x in v.split(",")}
    return [f for f in bronze_fechas if f in pedidas]

FECHAS = resolver_fechas()
if not FECHAS:
    dbutils.notebook.exit("Sin fechas pendientes: Silver ya está al día")

_lista = ", ".join(f"'{f}'" for f in FECHAS)
PRED_B = f"_fecha_datos IN ({_lista})"
PRED_S = f"fecha_datos IN ({_lista})"
print("Fechas a procesar:", [str(f) for f in FECHAS])

# COMMAND ----------

# 2) TABLAS DE REFERENCIA
# Claves normalizadas: minúsculas y sin punto final (p. ej. 'GR.' -> 'gr'). Cubre las 71 variantes observadas en Bronze.
# factor_a_base: cuánto vale 1 unidad de origen en la unidad base (kg, l, unidad, m, m2).
UNIDADES = [
    # (valor_norm, unidad_std, familia, factor_a_base, unidad_base, observacion)
    ("gr", "g", "masa", 0.001, "kg", ""),
    ("grm", "g", "masa", 0.001, "kg", ""),
    ("grs", "g", "masa", 0.001, "kg", ""),
    ("kg", "kg", "masa", 1.0, "kg", ""),
    ("kgm", "kg", "masa", 1.0, "kg", ""),
    ("kgr", "kg", "masa", 1.0, "kg", ""),
    ("ml", "ml", "volumen", 0.001, "l", ""),
    ("cm3", "ml", "volumen", 0.001, "l", "1 cm3 = 1 ml"),
    ("cmq", "ml", "volumen", 0.001, "l", "Confirmado con descripciones de producto (200 CC, 1 LT)"),
    ("cc", "ml", "volumen", 0.001, "l", "Centímetros cúbicos"),
    ("l", "l", "volumen", 1.0, "l", ""),
    ("lt", "l", "volumen", 1.0, "l", ""),
    ("ltr", "l", "volumen", 1.0, "l", ""),
    ("uni", "unidad", "unidad", 1.0, "unidad", ""),
    ("un", "unidad", "unidad", 1.0, "unidad", ""),
    ("unidad", "unidad", "unidad", 1.0, "unidad", ""),
    ("ud", "unidad", "unidad", 1.0, "unidad", ""),
    ("ea", "unidad", "unidad", 1.0, "unidad", "each: precio de referencia por unidad"),
    ("cu", "unidad", "unidad", 1.0, "unidad", "c/u (cada uno)"),
    ("pck", "pack", "pack", None, None, "Pack sin cantidad de unidades: no comparable"),
    ("m", "m", "longitud", 1.0, "m", ""),
    ("cm", "cm", "longitud", 0.01, "m", ""),
    ("m2", "m2", "area", 1.0, "m2", ""),
    ("m21", "desconocida", "desconocida", None, None, "Sin significado confirmado (solo en unidad de referencia)"),
]
PROVINCIAS = [
    ("AR-A", "Salta"), ("AR-B", "Buenos Aires"), ("AR-C", "Ciudad Autónoma de Buenos Aires"),
    ("AR-D", "San Luis"), ("AR-E", "Entre Ríos"), ("AR-F", "La Rioja"), ("AR-G", "Santiago del Estero"),
    ("AR-H", "Chaco"), ("AR-J", "San Juan"), ("AR-K", "Catamarca"), ("AR-L", "La Pampa"),
    ("AR-M", "Mendoza"), ("AR-N", "Misiones"), ("AR-P", "Formosa"), ("AR-Q", "Neuquén"),
    ("AR-R", "Río Negro"), ("AR-S", "Santa Fe"), ("AR-T", "Tucumán"), ("AR-U", "Chubut"),
    ("AR-V", "Tierra del Fuego"), ("AR-W", "Corrientes"), ("AR-X", "Córdoba"),
    ("AR-Y", "Jujuy"), ("AR-Z", "Santa Cruz"),
]
(spark.createDataFrame(
    UNIDADES, "valor_norm string, unidad_std string, familia string, factor_a_base double, unidad_base string, observacion string")
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.ref_unidad_medida"))
(spark.createDataFrame(PROVINCIAS, "codigo_iso string, nombre string")
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.ref_provincia"))

# Unidades de Bronze que no quedan cubiertas por el mapeo (debe dar 0 filas)
def norm_unidad(c: str):
    return F.lower(F.regexp_replace(F.trim(F.col(c)), r"\.$", ""))

ref = spark.table(f"{SILVER}.ref_unidad_medida")
sin_mapeo = (
    spark.table(f"{BRONZE}.producto")
    .select(norm_unidad("productos_unidad_medida_presentacion").alias("u"))
    .unionByName(spark.table(f"{BRONZE}.producto").select(norm_unidad("productos_unidad_medida_referencia").alias("u")))
    .where(F.col("u").isNotNull() & (F.col("u") != ""))
    .distinct().join(ref, F.col("u") == ref.valor_norm, "left_anti")
)
print("Unidades sin mapeo:", sin_mapeo.count())
display(sin_mapeo)

# COMMAND ----------

# 3) HELPERS
def txt(c: str):
    """Texto limpio: trim y vacío -> NULL."""
    return F.when(F.trim(F.col(c)) == "", F.lit(None)).otherwise(F.trim(F.col(c)))

def num(c: str, tipo: str = "DECIMAL(12,2)", positivo: bool = False):
    """Conversión segura a número (NULL si no es convertible). Con positivo=True, valores <= 0 -> NULL."""
    e = F.expr(f"try_cast(trim({c}) AS {tipo})")
    return F.when(e > 0, e) if positivo else e

def solo_digitos(c: str):
    return F.coalesce(F.trim(F.col(c)).rlike(r"^[0-9]+$"), F.lit(False))

def no_vacio(c: str):
    return F.coalesce(F.trim(F.col(c)) != "", F.lit(False))

def escribir(df, tabla: str, predicado: str) -> None:
    destino = f"{SILVER}.{tabla}"
    if existe(tabla):
        df.write.mode("overwrite").option("replaceWhere", predicado).saveAsTable(destino)
    else:
        df.write.mode("overwrite").saveAsTable(destino)

def dedup(df, claves, orden):
    w = Window.partitionBy(*claves).orderBy(*orden)
    d = df.withColumn("_rn", F.row_number().over(w))
    return d.where("_rn = 1").drop("_rn"), d.where("_rn > 1").drop("_rn")

def rech(df, fecha, tabla: str, motivo, clave, registro):
    return df.select(
        fecha.alias("fecha_datos"), F.lit(tabla).alias("tabla_origen"), motivo.alias("motivo"),
        clave.alias("clave"), registro.alias("registro"), F.current_timestamp().alias("procesado_en"),
    )

# COMMAND ----------

# 4) COMERCIO
# Reglas: solo filas con id_comercio e id_bandera numéricos (las demás son líneas de pie o filas vacías del CSV);
# versión SEPA unificada ('1.0', '1', '1.00' -> 1.00); frescura del dato.
b = spark.table(f"{BRONZE}.comercio").where(PRED_B)
cols_b = [c for c in b.columns if not c.startswith("_")]
es_real = solo_digitos("id_comercio") & solo_digitos("id_bandera")

ULTIMA = F.expr(
    "try_to_timestamp(regexp_replace(regexp_replace(trim(comercio_ultima_actualizacion), "
    "'([+-][0-9]{2})([0-9]{2})$', '$1:$2'), 'T', ' '), 'yyyy-MM-dd HH:mm:ssXXX')"
)
DIAS_SIN_ACT = F.datediff(
    F.col("_fecha_datos"), F.expr("try_cast(substring(trim(comercio_ultima_actualizacion), 1, 10) AS DATE)")
)

limpio_c = b.where(es_real).select(
    F.col("_fecha_datos").alias("fecha_datos"),
    F.expr("try_cast(trim(id_comercio) AS INT)").alias("id_comercio"),
    F.expr("try_cast(trim(id_bandera) AS INT)").alias("id_bandera"),
    txt("comercio_cuit").alias("cuit"),
    txt("comercio_razon_social").alias("razon_social"),
    txt("comercio_bandera_nombre").alias("bandera_nombre"),
    txt("comercio_bandera_url").alias("bandera_url"),
    num("comercio_version_sepa", "DECIMAL(4,2)").alias("version_sepa"),
    ULTIMA.alias("ultima_actualizacion"),
    DIAS_SIN_ACT.alias("dias_sin_actualizar"),
    F.col("_ingestado_en").alias("_ing"),
).withColumn("dato_desactualizado", F.col("dias_sin_actualizar") > UMBRAL)

ok_c, dup_c = dedup(limpio_c, ["fecha_datos", "id_comercio", "id_bandera"], [F.col("_ing").desc()])

rej_c = rech(b.where(~es_real), F.col("_fecha_datos"), "comercio", F.lit("no_es_comercio"),
             F.col("id_comercio"), F.to_json(F.struct(*cols_b))).unionByName(
    rech(dup_c, F.col("fecha_datos"), "comercio", F.lit("clave_duplicada"),
         F.concat_ws("|", "id_comercio", "id_bandera"), F.to_json(F.struct(*dup_c.columns))))

escribir(ok_c.drop("_ing").withColumn("procesado_en", F.current_timestamp()), "comercio", PRED_S)
escribir(rej_c, "rechazados", f"{PRED_S} AND tabla_origen = 'comercio'")
print("comercio listo")

# COMMAND ----------

# 5) SUCURSAL
# Reglas: provincia a código ISO; código postal a 4 dígitos (quita ceros de relleno y desarma el CPA);
# coordenadas fuera de Argentina -> NULL + coord_valida = false; textos con trim y vacío -> NULL.
b = spark.table(f"{BRONZE}.sucursal").where(PRED_B)
cols_b = [c for c in b.columns if not c.startswith("_")]
valida = solo_digitos("id_comercio") & solo_digitos("id_bandera") & no_vacio("id_sucursal")

prov_raw = F.lower(F.trim(F.col("sucursales_provincia")))
provincia = (
    F.when(prov_raw == "buenos aires", F.lit("AR-B"))
    .when(prov_raw.isin("caba", "capital federal", "ciudad autonoma de buenos aires",
                        "ciudad autónoma de buenos aires"), F.lit("AR-C"))
    .when(prov_raw == "", F.lit(None))
    .otherwise(F.upper(F.trim(F.col("sucursales_provincia"))))
)

cp_txt = F.trim(F.col("sucursales_codigo_postal"))
_cp_a = F.regexp_extract(cp_txt, r"^0*([0-9]{4})$", 1)
_cp_b = F.regexp_extract(cp_txt, r"^[A-Za-z]([0-9]{4})[A-Za-z]{3}$", 1)
cp4 = F.coalesce(F.when(_cp_a != "", _cp_a), F.when(_cp_b != "", _cp_b))

lat = F.expr("try_cast(trim(sucursales_latitud) AS DOUBLE)")
lon = F.expr("try_cast(trim(sucursales_longitud) AS DOUBLE)")
coord_ok = F.coalesce(lat.between(-56, -21) & lon.between(-74, -53), F.lit(False))

limpio_s = b.where(valida).select(
    F.col("_fecha_datos").alias("fecha_datos"),
    F.expr("try_cast(trim(id_comercio) AS INT)").alias("id_comercio"),
    F.expr("try_cast(trim(id_bandera) AS INT)").alias("id_bandera"),
    F.trim(F.col("id_sucursal")).alias("id_sucursal"),
    txt("sucursales_nombre").alias("nombre"),
    txt("sucursales_tipo").alias("tipo"),
    (F.lower(F.trim(F.col("sucursales_tipo"))) == "web").alias("es_web"),
    txt("sucursales_calle").alias("calle"),
    txt("sucursales_numero").alias("numero"),
    txt("sucursales_barrio").alias("barrio"),
    txt("sucursales_localidad").alias("localidad"),
    provincia.alias("provincia_codigo"),
    txt("sucursales_codigo_postal").alias("codigo_postal_original"),
    cp4.alias("codigo_postal"),
    F.when(cp_txt == "", F.lit(None)).otherwise(cp4.isNotNull()).alias("cp_valido"),
    F.when(coord_ok, lat).alias("latitud"),
    F.when(coord_ok, lon).alias("longitud"),
    coord_ok.alias("coord_valida"),
    *[txt(f"sucursales_{d}_horario_atencion").alias(f"horario_{d}") for d in DIAS],
    F.col("_ingestado_en").alias("_ing"),
)
ok_s, dup_s = dedup(limpio_s, ["fecha_datos", "id_comercio", "id_bandera", "id_sucursal"], [F.col("_ing").desc()])

rej_s = rech(b.where(~valida), F.col("_fecha_datos"), "sucursal", F.lit("clave_invalida"),
             F.concat_ws("|", "id_comercio", "id_bandera", "id_sucursal"), F.to_json(F.struct(*cols_b))).unionByName(
    rech(dup_s, F.col("fecha_datos"), "sucursal", F.lit("clave_duplicada"),
         F.concat_ws("|", "id_comercio", "id_bandera", "id_sucursal"), F.to_json(F.struct(*dup_s.columns))))

escribir(ok_s.drop("_ing").withColumn("procesado_en", F.current_timestamp()), "sucursal", PRED_S)
escribir(rej_s, "rechazados", f"{PRED_S} AND tabla_origen = 'sucursal'")
print("sucursal lista")

# COMMAND ----------

# 6) PRECIO
# Reglas: se rechaza clave inválida o precio_lista no numérico / <= 0; los campos secundarios inválidos
# (precio_referencia, cantidades) pasan a NULL con un flag. Unidades normalizadas con ref_unidad_medida.
# precio_por_unidad_base = precio_lista / (cantidad_presentacion x factor_a_base): comparable entre cadenas,
# a diferencia de precio_referencia, cuya unidad cambia según la cadena (p. ej. kg vs. 'EA').
b = spark.table(f"{BRONZE}.producto").where(PRED_B)
cols_b = [c for c in b.columns if not c.startswith("_")]

clave_ok = (solo_digitos("id_comercio") & solo_digitos("id_bandera") & no_vacio("id_sucursal") & no_vacio("id_producto"))
precio_lista = num("productos_precio_lista", "DECIMAL(12,2)", positivo=True)
con_motivo = b.withColumn(
    "_motivo",
    F.when(~clave_ok, F.lit("clave_invalida")).when(precio_lista.isNull(), F.lit("precio_lista_invalido")),
)

rej_p = rech(con_motivo.where(F.col("_motivo").isNotNull()), F.col("_fecha_datos"), "precio", F.col("_motivo"),
             F.concat_ws("|", "id_comercio", "id_bandera", "id_sucursal", "id_producto"), F.to_json(F.struct(*cols_b)))

ref = spark.table(f"{SILVER}.ref_unidad_medida")
ref_pres = F.broadcast(ref.select(
    F.col("valor_norm").alias("_kp"), F.col("unidad_std").alias("unidad_presentacion_std"),
    F.col("familia").alias("familia_presentacion"), F.col("factor_a_base").alias("_factor"), F.col("unidad_base")))
ref_ref = F.broadcast(ref.select(F.col("valor_norm").alias("_kr"), F.col("unidad_std").alias("unidad_referencia_std")))

base = (con_motivo.where(F.col("_motivo").isNull())
        .withColumn("_kp", norm_unidad("productos_unidad_medida_presentacion"))
        .withColumn("_kr", norm_unidad("productos_unidad_medida_referencia"))
        .join(ref_pres, "_kp", "left").join(ref_ref, "_kr", "left"))

pid = F.trim(F.col("id_producto"))
id_producto = F.when((F.length(pid) == 14) & pid.startswith("0"), F.substring(pid, 2, 13)).otherwise(pid)
cantidad = num("productos_cantidad_presentacion", "DECIMAL(14,3)", positivo=True)
precio_ref = num("productos_precio_referencia", "DECIMAL(14,2)", positivo=True)

limpio_p = base.select(
    F.col("_fecha_datos").alias("fecha_datos"),
    F.expr("try_cast(trim(id_comercio) AS INT)").alias("id_comercio"),
    F.expr("try_cast(trim(id_bandera) AS INT)").alias("id_bandera"),
    F.trim(F.col("id_sucursal")).alias("id_sucursal"),
    id_producto.alias("id_producto"),
    F.trim(F.col("productos_ean")).isin("1", "true", "TRUE", "True").alias("es_ean"),
    txt("productos_descripcion").alias("descripcion"),
    txt("productos_marca").alias("marca"),
    cantidad.alias("cantidad_presentacion"),
    F.col("unidad_presentacion_std"), F.col("familia_presentacion"),
    precio_lista.alias("precio_lista"),
    num("productos_precio_unitario_promo1", "DECIMAL(12,2)", positivo=True).alias("precio_promo1"),
    txt("productos_leyenda_promo1").alias("leyenda_promo1"),
    num("productos_precio_unitario_promo2", "DECIMAL(12,2)", positivo=True).alias("precio_promo2"),
    txt("productos_leyenda_promo2").alias("leyenda_promo2"),
    precio_ref.alias("precio_referencia"),
    num("productos_cantidad_referencia", "DECIMAL(14,3)", positivo=True).alias("cantidad_referencia"),
    F.col("unidad_referencia_std"),
    F.col("unidad_base"),
    F.when(F.col("familia_presentacion").isin("masa", "volumen", "unidad") & cantidad.isNotNull(),
           F.round(precio_lista.cast("double") / (cantidad.cast("double") * F.col("_factor")), 4)
           ).alias("precio_por_unidad_base"),
    F.coalesce(no_vacio("productos_cantidad_presentacion") & cantidad.isNull(), F.lit(False)).alias("flag_cantidad_presentacion_invalida"),
    F.coalesce(no_vacio("productos_precio_referencia") & precio_ref.isNull(), F.lit(False)).alias("flag_precio_referencia_invalido"),
    F.coalesce(no_vacio("productos_unidad_medida_presentacion") & F.col("unidad_presentacion_std").isNull(), F.lit(False)).alias("flag_unidad_sin_mapeo"),
    F.col("_ingestado_en").alias("_ing"),
)
ok_p, dup_p = dedup(limpio_p, ["fecha_datos", "id_comercio", "id_bandera", "id_sucursal", "id_producto"], [F.col("_ing").desc()])

# Integridad: el precio debe pertenecer a una sucursal de Silver (misma fecha)
K_SUC = ["fecha_datos", "id_comercio", "id_bandera", "id_sucursal"]
suc_s = spark.table(f"{SILVER}.sucursal").where(PRED_S).select(*K_SUC).distinct()
huerfanos = ok_p.join(suc_s, K_SUC, "left_anti")
ok_p = ok_p.join(suc_s, K_SUC, "left_semi")

# Frescura del comercio (para excluir comercios congelados de las comparaciones en Gold)
com_s = (spark.table(f"{SILVER}.comercio").where(PRED_S)
         .select("fecha_datos", "id_comercio", "id_bandera", F.col("dato_desactualizado").alias("comercio_desactualizado")))
ok_p = ok_p.join(com_s, ["fecha_datos", "id_comercio", "id_bandera"], "left")

clave_p = F.concat_ws("|", "id_comercio", "id_bandera", "id_sucursal", "id_producto")
rej_p = (rej_p
         .unionByName(rech(dup_p, F.col("fecha_datos"), "precio", F.lit("clave_duplicada"), clave_p, F.to_json(F.struct(*dup_p.columns))))
         .unionByName(rech(huerfanos, F.col("fecha_datos"), "precio", F.lit("sucursal_inexistente"), clave_p, F.to_json(F.struct(*huerfanos.columns)))))

escribir(ok_p.drop("_ing").withColumn("procesado_en", F.current_timestamp()), "precio", PRED_S)
escribir(rej_p, "rechazados", f"{PRED_S} AND tabla_origen = 'precio'")
print("precio listo")

# COMMAND ----------

# 7) CONCILIACION: filas de Bronze = filas de Silver + filas rechazadas (por tabla y fecha)
rechazados = spark.table(f"{SILVER}.rechazados").where(PRED_S)
mapa = {"comercio": "comercio", "sucursal": "sucursal", "producto": "precio"}
partes = []
for t_bronze, t_silver in mapa.items():
    fb = (spark.table(f"{BRONZE}.{t_bronze}").where(PRED_B)
          .groupBy(F.col("_fecha_datos").alias("fecha_datos")).agg(F.count("*").alias("filas_bronze")))
    fs = spark.table(f"{SILVER}.{t_silver}").where(PRED_S).groupBy("fecha_datos").agg(F.count("*").alias("filas_silver"))
    fr = (rechazados.where(F.col("tabla_origen") == t_silver)
          .groupBy("fecha_datos").agg(F.count("*").alias("filas_rechazadas")))
    partes.append(fb.join(fs, "fecha_datos", "left").join(fr, "fecha_datos", "left")
                  .na.fill(0, ["filas_silver", "filas_rechazadas"]).withColumn("tabla", F.lit(t_silver)))

control = (reduce(lambda a, c: a.unionByName(c), partes)
           .withColumn("ok", F.col("filas_bronze") == F.col("filas_silver") + F.col("filas_rechazadas"))
           .withColumn("procesado_en", F.current_timestamp())
           .select("fecha_datos", "tabla", "filas_bronze", "filas_silver", "filas_rechazadas", "ok", "procesado_en"))
escribir(control, "control_silver", PRED_S)
display(spark.table(f"{SILVER}.control_silver").where(PRED_S).orderBy("tabla", "fecha_datos"))

fallos = spark.table(f"{SILVER}.control_silver").where(PRED_S).where(~F.col("ok")).count()
if fallos:
    raise AssertionError(f"Conciliación Bronze → Silver fallida en {fallos} combinaciones tabla/fecha")
print("Conciliación OK: Bronze = Silver + rechazados")

# COMMAND ----------

# 8) EVIDENCIA PARA LA PRESENTACION
print("Registros rechazados por tabla y motivo:")
display(spark.table(f"{SILVER}.rechazados").where(PRED_S).groupBy("tabla_origen", "motivo").count().orderBy("tabla_origen", "motivo"))

print("Ejemplos de registros rechazados:")
display(spark.table(f"{SILVER}.rechazados").where(PRED_S).select("fecha_datos", "tabla_origen", "motivo", "clave").limit(10))

print("Flags de calidad en precio:")
display(spark.table(f"{SILVER}.precio").where(PRED_S).agg(
    F.count("*").alias("filas"),
    F.sum(F.col("flag_precio_referencia_invalido").cast("int")).alias("precio_referencia_invalido"),
    F.sum(F.col("flag_cantidad_presentacion_invalida").cast("int")).alias("cantidad_presentacion_invalida"),
    F.sum(F.col("flag_unidad_sin_mapeo").cast("int")).alias("unidad_sin_mapeo"),
    F.sum(F.col("comercio_desactualizado").cast("int")).alias("de_comercios_desactualizados"),
    F.sum(F.when(F.col("precio_por_unidad_base").isNull(), 1).otherwise(0)).alias("sin_precio_por_unidad_base"),
))

print("¿El precio por unidad base coincide con el precio de referencia informado por la cadena? (tolerancia 1 %)")
display(
    spark.table(f"{SILVER}.precio").where(PRED_S)
    .where("precio_referencia IS NOT NULL AND precio_por_unidad_base IS NOT NULL")
    .select(F.when(F.abs(F.col("precio_por_unidad_base") / F.col("precio_referencia").cast("double") - 1) <= 0.01,
                   "coincide").otherwise("difiere").alias("vs_precio_referencia"))
    .groupBy("vs_precio_referencia").count()
)

print("Muestras:")
display(spark.table(f"{SILVER}.sucursal").where(PRED_S).limit(10))
display(spark.table(f"{SILVER}.precio").where(PRED_S).limit(10))