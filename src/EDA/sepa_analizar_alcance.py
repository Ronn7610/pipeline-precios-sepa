"""
Analiza el zip de SEPA ya descargado (sepa_dia.zip) para decidir el alcance del proyecto:
  1) Cuantas filas de precios hay por provincia.
  2) Que productos (codigo de barras) estan en mas cadenas -> candidatos a "canasta fija".
  3) Cuantas filas/MB por dia implicaria cada tamaño de canasta.

NOTA: en SEPA, el codigo del producto esta en `id_producto`; la columna `productos_ean`
es un indicador (1 = el codigo es un EAN, 0 = es un codigo interno del comercio).

Uso:
    python sepa_analizar_alcance.py
Opcional (otras provincias, codigos ISO separados por coma):
    $env:SEPA_PROVINCIAS="AR-C,AR-B"     (PowerShell)
    set SEPA_PROVINCIAS=AR-C,AR-B        (cmd)
Requisitos: pip install pandas
Salida: canasta_candidata.csv (junto al script)
"""
import io
import os
import zipfile
from collections import Counter, defaultdict

import pandas as pd

# --- CONFIGURACION -----------------------------------------------------------
LOCAL_ZIP = "sepa_dia.zip"
PROVINCIAS_OBJETIVO = os.environ.get("SEPA_PROVINCIAS", "AR-C,AR-B").split(",")
TOP_N = 1000                      # tamaño de la canasta candidata exportada
SALIDA = r"C:\Users\ronni\OneDrive\Escritorio\Cursos\Proyectos\datadventure-sepa\src\EDA\canasta_candidata.csv"
CHUNKSIZE = 500_000
BYTES_POR_FILA_CSV = 112          # aprox. medido: 1495 MB / 13.39 M de filas
VALORES_FLAG_EAN = {"1", "true", "TRUE", "True"}   # valores que significan "es un EAN"
# -----------------------------------------------------------------------------

KEY = ["id_comercio", "id_bandera", "id_sucursal"]
COLS_PROD = KEY + ["id_producto", "productos_ean", "productos_descripcion", "productos_marca"]

PROV_NOMBRES = {
    "AR-C": "CABA", "AR-B": "Buenos Aires", "AR-X": "Córdoba", "AR-S": "Santa Fe",
    "AR-E": "Entre Ríos", "AR-R": "Río Negro", "AR-Q": "Neuquén", "AR-U": "Chubut",
    "AR-A": "Salta", "AR-M": "Mendoza", "AR-Z": "Santa Cruz", "AR-W": "Corrientes",
    "AR-L": "La Pampa", "AR-V": "Tierra del Fuego", "AR-T": "Tucumán",
    "AR-J": "San Juan", "AR-N": "Misiones", "AR-P": "Formosa", "AR-K": "Catamarca",
    "AR-D": "San Luis", "AR-H": "Chaco", "AR-G": "Santiago del Estero",
    "AR-Y": "Jujuy", "AR-F": "La Rioja", "SIN_DATO": "(provincia nula)",
}


def tipo_csv(nombre: str) -> str:
    n = nombre.lower()
    for t in ("comercio", "producto", "sucursal"):
        if t in n:
            return t
    return "otro"


def leer_chunks(zf: zipfile.ZipFile, nombre: str, usecols=None, chunksize=CHUNKSIZE):
    """Genera DataFrames (todo string) de un CSV con separador '|' dentro de un zip."""
    with zf.open(nombre) as f:
        for chunk in pd.read_csv(
            f, sep="|", dtype=str, encoding="utf-8", encoding_errors="replace",
            on_bad_lines="skip", usecols=usecols, chunksize=chunksize,
        ):
            yield chunk


def main() -> None:
    filas_prov = Counter()
    flag_ean = Counter()
    ean_filas = Counter()
    ean_cadenas = defaultdict(set)
    ean_desc, ean_marca = {}, {}
    omitidos = []
    filas_objetivo = 0
    filas_con_ean = 0

    with zipfile.ZipFile(LOCAL_ZIP) as z:
        anidados = [e for e in z.infolist() if e.filename.lower().endswith(".zip")]
        for i, e in enumerate(anidados, 1):
            if e.file_size == 0:
                omitidos.append(e.filename)
                continue
            try:
                inner = zipfile.ZipFile(io.BytesIO(z.read(e.filename)))
            except zipfile.BadZipFile:
                omitidos.append(e.filename)
                continue

            csvs = {tipo_csv(n): n for n in inner.namelist() if n.lower().endswith(".csv")}
            if "sucursal" not in csvs or "producto" not in csvs:
                omitidos.append(e.filename)
                continue

            # Mapa sucursal -> provincia (normalizada)
            suc = pd.concat(leer_chunks(inner, csvs["sucursal"],
                                        usecols=KEY + ["sucursales_provincia"]))
            suc["provincia"] = (suc["sucursales_provincia"].str.strip()
                                .replace({"Buenos Aires": "AR-B"}))
            suc = suc[KEY + ["provincia"]].drop_duplicates(KEY)

            for chunk in leer_chunks(inner, csvs["producto"], usecols=COLS_PROD):
                m = chunk.merge(suc, on=KEY, how="left")
                m["provincia"] = m["provincia"].fillna("SIN_DATO")
                filas_prov.update(m["provincia"].value_counts().to_dict())
                flag_ean.update(m["productos_ean"].fillna("(nulo)").str.strip()
                                .value_counts().to_dict())

                t = m[m["provincia"].isin(PROVINCIAS_OBJETIVO)]
                filas_objetivo += len(t)
                t = t[t["productos_ean"].str.strip().isin(VALORES_FLAG_EAN)].copy()
                filas_con_ean += len(t)
                if t.empty:
                    continue

                # Codigo de barras normalizado: se quita el 0 inicial de los GTIN-14 con relleno
                pid = t["id_producto"].str.strip()
                gtin14_con_cero = pid.str.len().eq(14) & pid.str.startswith("0")
                t["ean"] = pid.where(~gtin14_con_cero, pid.str[1:])

                ean_filas.update(t["ean"].value_counts().to_dict())
                for ean, idc, idb in (t[["ean", "id_comercio", "id_bandera"]]
                                      .drop_duplicates().itertuples(index=False)):
                    ean_cadenas[ean].add((idc, idb))
                for r in t.drop_duplicates("ean").itertuples(index=False):
                    ean_desc.setdefault(r.ean, r.productos_descripcion)
                    ean_marca.setdefault(r.ean, r.productos_marca)
            print(f"  [{i}/{len(anidados)}] procesado: {e.filename}")

    # ---- 1) filas por provincia ---------------------------------------------
    total = sum(filas_prov.values())
    print("\n=========== FILAS DE PRECIOS POR PROVINCIA ===========")
    for prov, n in filas_prov.most_common():
        print(f"  {prov:9s} {PROV_NOMBRES.get(prov, ''):22s} {n:>12,}  ({n/total:5.1%})")
    print(f"\nProvincias objetivo {PROVINCIAS_OBJETIVO}: {filas_objetivo:,} filas "
          f"(~{filas_objetivo*BYTES_POR_FILA_CSV/1e6:,.0f} MB de CSV por día sin canasta)")

    # ---- verificacion de la columna productos_ean ---------------------------
    print("\n=========== VALORES DE LA COLUMNA productos_ean (todas las provincias) ===========")
    for valor, n in flag_ean.most_common(10):
        print(f"  {valor!r:10} {n:>12,}")
    print(f"Filas en provincias objetivo marcadas como EAN: {filas_con_ean:,} "
          f"({filas_con_ean/max(filas_objetivo, 1):.1%})")

    # ---- 2) canasta candidata -----------------------------------------------
    df = pd.DataFrame({"ean": list(ean_filas.keys()), "filas": list(ean_filas.values())})
    if df.empty:
        print("\nNo se encontraron EAN. Revisá la tabla de valores de productos_ean "
              "y ajustá VALORES_FLAG_EAN.")
        return
    df["cadenas"] = df["ean"].map(lambda e: len(ean_cadenas[e]))
    df["descripcion"] = df["ean"].map(ean_desc)
    df["marca"] = df["ean"].map(ean_marca)

    # Heuristica extra: 8, 13 o 14 digitos; se descartan los que empiezan con "2"
    # (codigos de uso interno / peso variable, no identifican un producto de forma global).
    valido = df["ean"].str.fullmatch(r"\d{8}|\d{13}|\d{14}") & ~df["ean"].str.startswith("2")
    print(f"\nEAN distintos en provincias objetivo: {len(df):,} "
          f"(válidos según heurística: {int(valido.sum()):,})")
    df = df[valido].sort_values(["cadenas", "filas"], ascending=False).reset_index(drop=True)
    df.head(TOP_N).to_csv(SALIDA, index=False, encoding="utf-8")
    print(f"Guardado: {SALIDA} (top {min(TOP_N, len(df))} por cantidad de cadenas)")

    print("\nPrimeros 15 de la canasta candidata:")
    print(df.head(15)[["ean", "descripcion", "marca", "cadenas", "filas"]].to_string(index=False))

    # ---- 3) impacto del tamaño de canasta -----------------------------------
    print("\n=========== ¿CUÁNTO PESARÍA POR DÍA SEGÚN EL TAMAÑO DE CANASTA? ===========")
    for n in (100, 300, 500, 1000, 2000):
        filas = int(df.head(n)["filas"].sum())
        print(f"  Canasta de {n:>5} EAN -> {filas:>10,} filas/día "
              f"(~{filas*BYTES_POR_FILA_CSV/1e6:,.0f} MB CSV)")

    if omitidos:
        print(f"\nZips omitidos (vacíos/inválidos/sin los CSV esperados): {len(omitidos)}")
        for o in omitidos:
            print("  ", o)


if __name__ == "__main__":
    main()
