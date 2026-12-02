# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Verificar que llegó la ingesta del día
# MAGIC
# MAGIC Primera tarea del Job. Comprueba que la ingesta local subió el archivo de control del día (`_control/fecha=AAAA-MM-DD/ingesta.json`) y que terminó en estado `OK`.
# MAGIC
# MAGIC **Si no llegó, el notebook falla** y el Job se detiene en rojo: sin esta tarea, un día sin ingesta pasaría como "exitoso" porque Bronze no tendría nada nuevo que cargar.

# COMMAND ----------

import datetime as dt

dbutils.widgets.text("raw_path", "/Volumes/precios_sepa/sepa/raw", "Ruta del Volume (landing)")
dbutils.widgets.text("fecha", "", "Fecha de datos esperada (vacío = hoy, hora de Argentina)")

RAW = dbutils.widgets.get("raw_path").rstrip("/")
ART = dt.timezone(dt.timedelta(hours=-3))
fecha = dbutils.widgets.get("fecha").strip() or dt.datetime.now(ART).date().isoformat()
ruta = f"{RAW}/_control/fecha={fecha}/ingesta.json"
print("Se espera:", ruta)

# COMMAND ----------

try:
    dbutils.fs.ls(ruta)
except Exception:
    raise Exception(
        f"No llegó la ingesta del {fecha}: no existe {ruta}. "
        "Revisar la tarea programada en la PC (¿encendida? ¿el archivo del día ya se publicó?)."
    ) from None

ctrl = spark.read.option("multiLine", True).json(ruta).collect()[0]
print(f"Fecha de datos : {ctrl['fecha_datos']}")
print(f"Zips de comercios: {ctrl['zips_total']} (OK: {ctrl['zips_ok']}, omitidos: {ctrl['zips_omitidos']}, con error: {ctrl['zips_error']})")
print(f"Filas de precios conservadas: {ctrl['producto_filas_conservadas']:,}")
print(f"Estado final de la ingesta: {ctrl['estado_final']}")

if ctrl["estado_final"] != "OK":
    raise Exception(f"La ingesta del {fecha} terminó con estado {ctrl['estado_final']}: revisar ingesta.log en la PC.")
print("Ingesta del día verificada")
