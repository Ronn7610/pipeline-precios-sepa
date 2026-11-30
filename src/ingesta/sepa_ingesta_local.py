"""
Ingesta diaria de SEPA -> Volume de Databricks (se ejecuta en TU PC).

Para cada dia pedido:
  1. Consulta los encabezados del zip del dia (sin descargarlo) y verifica que ya se actualizo.
  2. Descarga el zip a una carpeta temporal.
  3. Recorre los zips de cada comercio; omite los vacios/corruptos y los registra.
  4. Conserva solo: sucursales de las provincias objetivo y precios de la canasta fija
     en esas sucursales. Las filas se escriben SIN modificar valores ni columnas
     (CSV con separador '|', UTF-8, comprimido con gzip).
  5. Sube al Volume:
       <VOLUME>/landing/<tipo>/fecha=YYYY-MM-DD/<zip_de_origen>.csv.gz   (tipo: comercio|sucursal|producto)
       <VOLUME>/_control/fecha=YYYY-MM-DD/ingesta.json                   (auditoria de la corrida)
       <VOLUME>/_config/canasta.csv                                      (canasta usada)

Uso:
    python sepa_ingesta_local.py --dia hoy --sin-subir   # prueba local: deja todo en ./salida_local
    python sepa_ingesta_local.py --dia hoy               # corrida real (sube al Volume)
    python sepa_ingesta_local.py --dia viernes           # un dia puntual de la semana
    python sepa_ingesta_local.py --dia todos             # carga inicial: los 7 archivos vigentes

Variables de entorno (para subir):
    DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_VOLUME_PATH (ej: /Volumes/precios_sepa/sepa/raw)
Opcionales:
    SEPA_PROVINCIAS (default AR-C,AR-B), SEPA_CANASTA (default canasta.csv), SEPA_CANASTA_N (default 500)

Codigos de salida: 0 = OK | 1 = error | 2 = el archivo del dia aun no se actualizo.
Requisitos: pip install requests pandas
"""
import argparse
import codecs
import datetime as dt
import email.utils
import io
import json
import logging
import os
import re
import shutil
import sys
import tempfile
import time
import zipfile
from pathlib import Path

import pandas as pd
import requests

# --- CONFIGURACION -----------------------------------------------------------
HOST = os.environ.get("DATABRICKS_HOST", "").rstrip("/")
TOKEN = os.environ.get("DATABRICKS_TOKEN", "")
VOLUME = os.environ.get("DATABRICKS_VOLUME_PATH", "/Volumes/precios_sepa/sepa/raw").rstrip("/")
PROVINCIAS = [p.strip() for p in os.environ.get("SEPA_PROVINCIAS", "AR-C,AR-B").split(",")]
CANASTA_PATH = os.environ.get("SEPA_CANASTA", "canasta.csv")
CANASTA_N = int(os.environ.get("SEPA_CANASTA_N", "500"))
CHUNKSIZE = 500_000
# -----------------------------------------------------------------------------

BASE_URL = ("https://datos.produccion.gob.ar/dataset/6f47ec76-d1ce-4e34-a7e1-621fe9b1d0b5/"
            "resource/{rid}/download/sepa_{dia}.zip")
DIAS = ["lunes", "martes", "miercoles", "jueves", "viernes", "sabado", "domingo"]  # weekday(): 0..6
RESOURCES = {
    "lunes": "0a9069a9-06e8-4f98-874d-da5578693290",
    "martes": "9dc06241-cc83-44f4-8e25-c9b1636b8bc8",
    "miercoles": "1e92cd42-4f94-4071-a165-62c4cb2ce23c",
    "jueves": "d076720f-a7f0-4af8-b1d6-1b99d5a90c14",
    "viernes": "91bc072a-4726-44a1-85ec-4a8467aad27e",
    "sabado": "b3c3da5d-213d-41e7-8d74-f23fda0a3c30",
    "domingo": "f8e75128-515a-436e-bf8d-5c63a62f2005",
}
KEY = ["id_comercio", "id_bandera", "id_sucursal"]
VALORES_FLAG_EAN = {"1", "true", "TRUE", "True"}
ART = dt.timezone(dt.timedelta(hours=-3))          # hora de Argentina
UA = {"User-Agent": "Mozilla/5.0"}
log = logging.getLogger("sepa")


# ------------------------------ utilidades -----------------------------------
def configurar_log() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.StreamHandler(sys.stdout),
                  logging.FileHandler("ingesta.log", encoding="utf-8")],
    )


def url_de(dia: str) -> str:
    return BASE_URL.format(rid=RESOURCES[dia], dia=dia)


def fecha_esperada(dia: str, hoy: dt.date) -> dt.date:
    """Fecha mas reciente (<= hoy) cuyo dia de la semana es `dia`."""
    return hoy - dt.timedelta(days=(hoy.weekday() - DIAS.index(dia)) % 7)


def tipo_csv(nombre: str) -> str:
    n = nombre.lower()
    for t in ("comercio", "producto", "sucursal"):
        if t in n:
            return t
    return "otro"


def detectar_fecha(entradas) -> str | None:
    for e in entradas:
        m = re.search(r"(\d{4}-\d{2}-\d{2})", e.filename)
        if m:
            return m.group(1)
    return None


def consultar_headers(url: str):
    r = requests.head(url, headers=UA, allow_redirects=True, timeout=60)
    if r.status_code in (403, 405, 501):
        r = requests.get(url, headers=UA, stream=True, allow_redirects=True, timeout=60)
        r.close()
    r.raise_for_status()
    return r.headers


def descargar(url: str, destino: Path) -> int:
    t0, total = time.time(), 0
    with requests.get(url, headers=UA, stream=True, timeout=120) as r:
        r.raise_for_status()
        with open(destino, "wb") as f:
            for chunk in r.iter_content(8 * 1024 * 1024):
                f.write(chunk)
                total += len(chunk)
    secs = max(time.time() - t0, 0.001)
    log.info("Descargado %.1f MB en %.0f s (%.1f MB/s)", total / 1e6, secs, total / 1e6 / secs)
    return total


def subir(ruta_local: Path, ruta_volume: str) -> None:
    url = f"{HOST}/api/2.0/fs/files{ruta_volume}"
    ultimo = None
    for intento in range(1, 4):
        try:
            with open(ruta_local, "rb") as f:
                r = requests.put(url, headers={"Authorization": f"Bearer {TOKEN}"},
                                 params={"overwrite": "true"}, data=f, timeout=600)
            r.raise_for_status()
            return
        except Exception as e:  # noqa: BLE001
            ultimo = e
            log.warning("Fallo la subida de %s (intento %d/3): %s", ruta_volume, intento, e)
            time.sleep(5 * intento)
    raise RuntimeError(f"No se pudo subir {ruta_volume}: {ultimo}")


# ----------------------------- lectura de CSV --------------------------------
def detectar_encoding(zf: zipfile.ZipFile, nombre: str) -> str:
    """utf-8 si todo el archivo decodifica bien; si no, latin-1."""
    dec = codecs.getincrementaldecoder("utf-8")()
    try:
        with zf.open(nombre) as f:
            while bloque := f.read(8 * 1024 * 1024):
                dec.decode(bloque)
        dec.decode(b"", final=True)
        return "utf-8-sig"
    except UnicodeDecodeError:
        return "latin-1"


def leer_chunks(zf: zipfile.ZipFile, nombre: str, encoding: str):
    """CSV '|' como texto puro (sin convertir vacios a NaN) para no alterar los valores."""
    with zf.open(nombre) as f:
        yield from pd.read_csv(f, sep="|", dtype=str, keep_default_na=False,
                               encoding=encoding, on_bad_lines="skip", chunksize=CHUNKSIZE)


def leer_completo(zf: zipfile.ZipFile, nombre: str) -> pd.DataFrame:
    partes = list(leer_chunks(zf, nombre, detectar_encoding(zf, nombre)))
    return pd.concat(partes, ignore_index=True) if partes else pd.DataFrame()


def clave(df: pd.DataFrame) -> pd.Series:
    return df["id_comercio"] + "|" + df["id_bandera"] + "|" + df["id_sucursal"]


# ----------------------------- procesamiento ---------------------------------
def procesar_zip_comercio(nombre_zip: str, contenido: bytes, fecha: str, base: Path,
                          canasta: set, subir_ok: bool) -> dict:
    stem = Path(nombre_zip).stem
    inner = zipfile.ZipFile(io.BytesIO(contenido))
    csvs = {tipo_csv(n): n for n in inner.namelist() if n.lower().endswith(".csv")}
    faltan = sorted({"comercio", "sucursal", "producto"} - set(csvs))
    if faltan:
        raise ValueError(f"faltan CSV: {faltan}")

    stats = {"zip": nombre_zip, "estado": "OK"}
    archivos = []

    def escribir(df: pd.DataFrame, tipo: str) -> None:
        local = base / tipo / f"fecha={fecha}" / f"{stem}.csv.gz"
        local.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(local, sep="|", index=False, compression="gzip",
                  encoding="utf-8", lineterminator="\n")
        archivos.append((local, f"{VOLUME}/landing/{tipo}/fecha={fecha}/{stem}.csv.gz"))

    # comercio: chico, se conserva completo
    com = leer_completo(inner, csvs["comercio"])
    stats["comercio_filas"] = len(com)
    if not com.empty:
        escribir(com, "comercio")

    # sucursal: solo provincias objetivo
    suc = leer_completo(inner, csvs["sucursal"])
    claves = set()
    stats["sucursal_filas"] = len(suc)
    stats["sucursal_conservadas"] = 0
    if not suc.empty:
        prov = suc["sucursales_provincia"].str.strip().replace({"Buenos Aires": "AR-B"})
        suc_ok = suc[prov.isin(PROVINCIAS)]
        stats["sucursal_conservadas"] = len(suc_ok)
        if not suc_ok.empty:
            escribir(suc_ok, "sucursal")
            claves = set(clave(suc_ok))

    # producto: sucursales objetivo + codigo marcado como EAN + pertenece a la canasta
    leidas = conservadas = 0
    if claves:
        partes = []
        for chunk in leer_chunks(inner, csvs["producto"],
                                 detectar_encoding(inner, csvs["producto"])):
            leidas += len(chunk)
            mask = clave(chunk).isin(claves)
            mask &= chunk["productos_ean"].str.strip().isin(VALORES_FLAG_EAN)
            pid = chunk["id_producto"].str.strip()
            pid = pid.where(~(pid.str.len().eq(14) & pid.str.startswith("0")), pid.str[1:])
            mask &= pid.isin(canasta)
            if mask.any():
                partes.append(chunk[mask])
                conservadas += int(mask.sum())
        if partes:
            escribir(pd.concat(partes, ignore_index=True), "producto")
    else:
        stats["estado"] = "OK_SIN_SUCURSALES_OBJETIVO"
    stats["producto_filas_leidas"] = leidas
    stats["producto_filas_conservadas"] = conservadas

    for local, destino in archivos:
        if subir_ok:
            subir(local, destino)
            local.unlink()
    return stats


def ingestar_dia(dia: str, args, canasta: set) -> int:
    hoy = dt.date.today()
    esperada = fecha_esperada(dia, hoy)
    url = url_de(dia)
    inicio = dt.datetime.now(ART)
    log.info("=== Dia: %s | fecha de datos esperada: %s ===", dia, esperada)

    headers = consultar_headers(url)
    lm_txt = headers.get("Last-Modified")
    lm_dt = email.utils.parsedate_to_datetime(lm_txt).astimezone(ART) if lm_txt else None
    if lm_dt:
        log.info("Last-Modified (hora Argentina): %s", lm_dt.strftime("%Y-%m-%d %H:%M:%S"))
        if lm_dt.date() < esperada and not args.sin_chequeo_fecha:
            log.error("El archivo de %s todavia no se actualizo (ultima modificacion %s, se esperaba %s).",
                      dia, lm_dt.date(), esperada)
            return 2

    trabajo = Path(tempfile.mkdtemp(prefix="sepa_"))
    base = Path("salida_local") if args.sin_subir else trabajo / "landing"
    subir_ok = not args.sin_subir
    codigo = 0
    try:
        zip_local = trabajo / "sepa.zip"
        tam = descargar(url, zip_local)

        with zipfile.ZipFile(zip_local) as z:
            entradas = z.infolist()
            fecha = detectar_fecha(entradas) or (lm_dt.date().isoformat() if lm_dt else esperada.isoformat())
            log.info("Fecha de los datos (carpeta del zip): %s", fecha)
            if dt.date.fromisoformat(fecha) < esperada and not args.sin_chequeo_fecha:
                log.error("El zip trae datos del %s pero se esperaba %s: aun no se actualizo.",
                          fecha, esperada)
                return 2

            anidados = [e for e in entradas if e.filename.lower().endswith(".zip")]
            log.info("Zips de comercios: %d", len(anidados))
            detalle = []
            for i, e in enumerate(anidados, 1):
                if e.file_size == 0:
                    detalle.append({"zip": e.filename, "estado": "OMITIDO", "motivo": "archivo vacio (0 bytes)"})
                    log.warning("[%d/%d] OMITIDO (vacio): %s", i, len(anidados), e.filename)
                    continue
                try:
                    st = procesar_zip_comercio(e.filename, z.read(e.filename), fecha, base, canasta, subir_ok)
                    detalle.append(st)
                    log.info("[%d/%d] %s -> %s filas de precios conservadas", i, len(anidados),
                             Path(e.filename).name, f"{st['producto_filas_conservadas']:,}")
                except Exception as ex:  # noqa: BLE001
                    codigo = 1
                    detalle.append({"zip": e.filename, "estado": "ERROR", "motivo": f"{type(ex).__name__}: {ex}"})
                    log.error("[%d/%d] ERROR en %s: %s", i, len(anidados), e.filename, ex)

        total_cons = sum(d.get("producto_filas_conservadas", 0) for d in detalle)
        if total_cons == 0:
            codigo = 1
            log.error("No se conservo ninguna fila de precios: se considera un fallo.")

        control = {
            "dia": dia, "fecha_datos": fecha, "url": url,
            "last_modified_utc": lm_txt, "zip_mb": round(tam / 1e6, 1),
            "inicio_corrida": inicio.isoformat(), "fin_corrida": dt.datetime.now(ART).isoformat(),
            "provincias": PROVINCIAS, "canasta_n": len(canasta),
            "zips_total": len(anidados),
            "zips_ok": sum(1 for d in detalle if d["estado"].startswith("OK")),
            "zips_omitidos": sum(1 for d in detalle if d["estado"] == "OMITIDO"),
            "zips_error": sum(1 for d in detalle if d["estado"] == "ERROR"),
            "producto_filas_conservadas": total_cons,
            "estado_final": "OK" if codigo == 0 else "ERROR",
            "detalle": detalle,
        }
        ctrl_local = base / "_control" / f"fecha={fecha}" / "ingesta.json"
        ctrl_local.parent.mkdir(parents=True, exist_ok=True)
        ctrl_local.write_text(json.dumps(control, ensure_ascii=False, indent=2), encoding="utf-8")
        if subir_ok:
            subir(ctrl_local, f"{VOLUME}/_control/fecha={fecha}/ingesta.json")
        log.info("Resumen: %d zips OK, %d omitidos, %d con error | %s filas de precios conservadas",
                 control["zips_ok"], control["zips_omitidos"], control["zips_error"], f"{total_cons:,}")
        return codigo
    finally:
        shutil.rmtree(trabajo, ignore_errors=True)


def main() -> int:
    ap = argparse.ArgumentParser(description="Ingesta diaria de SEPA hacia un Volume de Databricks")
    ap.add_argument("--dia", default="hoy", help="hoy | lunes..domingo | todos")
    ap.add_argument("--sin-subir", action="store_true", help="no sube nada; deja los archivos en ./salida_local")
    ap.add_argument("--sin-chequeo-fecha", action="store_true", help="procesa aunque el archivo parezca desactualizado")
    args = ap.parse_args()
    configurar_log()

    if not args.sin_subir and not (HOST and TOKEN):
        log.error("Faltan las variables de entorno DATABRICKS_HOST y/o DATABRICKS_TOKEN.")
        return 1
    if not Path(CANASTA_PATH).exists():
        log.error("No se encontro la canasta (%s). Copiá canasta_candidata.csv como canasta.csv.", CANASTA_PATH)
        return 1

    canasta_df = pd.read_csv(CANASTA_PATH, dtype=str).head(CANASTA_N)
    canasta = set(canasta_df["ean"])
    log.info("Destino: %s | provincias: %s | canasta: %d EAN", VOLUME if not args.sin_subir else "(local)",
             PROVINCIAS, len(canasta))

    if args.dia == "hoy":
        dias = [DIAS[dt.date.today().weekday()]]
    elif args.dia == "todos":
        dias = list(DIAS)
    elif args.dia in DIAS:
        dias = [args.dia]
    else:
        log.error("--dia debe ser hoy, todos o uno de: %s", ", ".join(DIAS))
        return 1

    if not args.sin_subir:
        tmp = Path(tempfile.mkdtemp(prefix="sepa_cfg_"))
        try:
            p = tmp / "canasta.csv"
            canasta_df.to_csv(p, index=False, encoding="utf-8", lineterminator="\n")
            subir(p, f"{VOLUME}/_config/canasta.csv")
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    codigos = []
    for d in dias:
        try:
            codigos.append(ingestar_dia(d, args, canasta))
        except Exception:  # noqa: BLE001
            log.exception("Fallo inesperado procesando %s", d)
            codigos.append(1)
    log.info("Codigos por dia: %s", dict(zip(dias, codigos)))
    return max(codigos)


if __name__ == "__main__":
    sys.exit(main())
