"""
Explora localmente el zip diario de SEPA: estructura, columnas, filas, tamaños y provincias.
Uso:
    python sepa_explorar_local.py
Requisitos: pip install requests pandas
"""
import io
import os
import time
import zipfile
from collections import Counter, defaultdict

import pandas as pd
import requests

# --- CONFIGURACION -----------------------------------------------------------
URL = os.environ.get("https://datos.produccion.gob.ar/", "https://datos.produccion.gob.ar/dataset/6f47ec76-d1ce-4e34-a7e1-621fe9b1d0b5/resource/91bc072a-4726-44a1-85ec-4a8467aad27e/download/sepa_viernes.zip")
LOCAL_ZIP = "sepa_dia.zip"          # se guarda junto al script (no lo subas a GitHub)
CHUNK = 8 * 1024 * 1024
# -----------------------------------------------------------------------------


def descargar(url: str, destino: str) -> None:
    if os.path.exists(destino):
        print(f"Ya existe {destino}; no se vuelve a descargar.")
        return
    t0, total = time.time(), 0
    with requests.get(url, stream=True, timeout=120,
                      headers={"User-Agent": "Mozilla/5.0"}) as r:
        r.raise_for_status()
        with open(destino, "wb") as f:
            for chunk in r.iter_content(CHUNK):
                f.write(chunk)
                total += len(chunk)
    secs = time.time() - t0
    print(f"Descargado {total/1e6:.1f} MB en {secs:.0f} s ({total/1e6/secs:.1f} MB/s)")


def tipo_csv(nombre: str) -> str:
    n = nombre.lower()
    for t in ("comercio", "producto", "sucursal"):
        if t in n:
            return t
    return "otro"


def contar_lineas(zf: zipfile.ZipFile, nombre: str) -> int:
    n = 0
    with zf.open(nombre) as f:
        while chunk := f.read(CHUNK):
            n += chunk.count(b"\n")
    return n


def leer_df(zf: zipfile.ZipFile, nombre: str, **kw) -> pd.DataFrame:
    """Lee un CSV con separador '|' probando utf-8 y luego latin-1."""
    for enc in ("utf-8", "latin-1"):
        try:
            with zf.open(nombre) as f:
                return pd.read_csv(f, sep="|", dtype=str, encoding=enc,
                                   on_bad_lines="skip", **kw)
        except UnicodeDecodeError:
            continue
    raise ValueError(f"No se pudo decodificar {nombre}")


def main() -> None:
    descargar(URL, LOCAL_ZIP)

    filas = defaultdict(int)
    mb = defaultdict(float)
    columnas = {}
    archivos = defaultdict(int)
    provincias = Counter()
    cols_provincia = set()
    invalidos = []   # zips anidados vacios o corruptos

    with zipfile.ZipFile(LOCAL_ZIP) as z:
        entradas = z.infolist()
        anidados = [e for e in entradas if e.filename.lower().endswith(".zip")]
        print(f"\nEntradas en el zip principal: {len(entradas)}")
        print(f"Zips anidados (comercios): {len(anidados)}")
        print("Primeras entradas:")
        for e in entradas[:5]:
            print(f"  {e.filename}  ({e.file_size/1e6:.2f} MB)")

        for i, e in enumerate(anidados, 1):
            if e.file_size == 0:
                invalidos.append((e.filename, e.file_size, "archivo vacío (0 bytes)"))
                print(f"  [{i}/{len(anidados)}] OMITIDO (vacío): {e.filename}")
                continue
            try:
                inner = zipfile.ZipFile(io.BytesIO(z.read(e.filename)))
            except zipfile.BadZipFile:
                invalidos.append((e.filename, e.file_size, "no es un zip válido o está corrupto"))
                print(f"  [{i}/{len(anidados)}] OMITIDO (zip inválido): {e.filename}")
                continue
            for info in inner.infolist():
                if not info.filename.lower().endswith(".csv"):
                    continue
                t = tipo_csv(info.filename)
                archivos[t] += 1
                mb[t] += info.file_size / 1e6
                filas[t] += max(contar_lineas(inner, info.filename) - 1, 0)
                if t not in columnas:
                    columnas[t] = list(leer_df(inner, info.filename, nrows=0).columns)
                if t == "sucursal":
                    df = leer_df(inner, info.filename)
                    for c in df.columns:
                        if "provincia" in c.lower():
                            cols_provincia.add(c)
                            provincias.update(df[c].fillna("(nulo)"))
            print(f"  [{i}/{len(anidados)}] OK: {e.filename}")

    print("\n================ RESUMEN ================")
    for t in sorted(filas):
        print(f"\n[{t}] archivos: {archivos[t]} | filas aprox.: {filas[t]:,} | "
              f"tamaño descomprimido: {mb[t]:.0f} MB")
        print("  columnas:", columnas.get(t))

    print(f"\nZips anidados omitidos (vacíos o inválidos): {len(invalidos)}")
    for nombre, tam, motivo in invalidos:
        print(f"  {nombre} ({tam} bytes) -> {motivo}")

    if provincias:
        print(f"\nSucursales por provincia (columna(s): {sorted(cols_provincia)}):")
        for prov, n in provincias.most_common():
            print(f"  {prov}: {n}")


if __name__ == "__main__":
    main()
