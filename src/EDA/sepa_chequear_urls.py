"""
Consulta los 7 archivos diarios de SEPA SIN descargarlos (solo encabezados HTTP) y
registra tamaño, fecha de modificación y ETag en sepa_urls_log.csv.
Corrélo varias veces (por ejemplo a la mañana y a la noche) para ver cuándo se actualiza
cada archivo.

Uso:  python sepa_chequear_urls.py
Requisitos: pip install requests
"""
import csv
import datetime as dt
import os

import requests

BASE = ("https://datos.produccion.gob.ar/dataset/6f47ec76-d1ce-4e34-a7e1-621fe9b1d0b5/"
        "resource/{rid}/download/sepa_{dia}.zip")

# weekday() de Python: 0 = lunes ... 6 = domingo
ARCHIVOS = {
    0: ("lunes",     "0a9069a9-06e8-4f98-874d-da5578693290"),
    1: ("martes",    "9dc06241-cc83-44f4-8e25-c9b1636b8bc8"),
    2: ("miercoles", "1e92cd42-4f94-4071-a165-62c4cb2ce23c"),
    3: ("jueves",    "d076720f-a7f0-4af8-b1d6-1b99d5a90c14"),
    4: ("viernes",   "91bc072a-4726-44a1-85ec-4a8467aad27e"),
    5: ("sabado",    "b3c3da5d-213d-41e7-8d74-f23fda0a3c30"),
    6: ("domingo",   "f8e75128-515a-436e-bf8d-5c63a62f2005"),
}
LOG = r"C:\Users\ronni\OneDrive\Escritorio\Cursos\Proyectos\datadventure-sepa\docs\evidencias\sepa_urls_log.csv"
HEADERS = {"User-Agent": "Mozilla/5.0"}


def consultar(url: str) -> requests.Response:
    """HEAD; si el servidor no lo acepta, GET en streaming que se cierra sin descargar el cuerpo."""
    r = requests.head(url, headers=HEADERS, allow_redirects=True, timeout=60)
    if r.status_code in (403, 405, 501):
        r = requests.get(url, headers=HEADERS, stream=True, allow_redirects=True, timeout=60)
        r.close()
    return r


def main() -> None:
    ahora = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    nuevo = not os.path.exists(LOG)
    with open(LOG, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if nuevo:
            w.writerow(["consulta", "dia", "status", "mb", "last_modified", "etag"])
        for _, (dia, rid) in sorted(ARCHIVOS.items()):
            url = BASE.format(rid=rid, dia=dia)
            try:
                r = consultar(url)
                tam = r.headers.get("Content-Length")
                mb = f"{int(tam)/1e6:.1f}" if tam else ""
                fila = [ahora, dia, r.status_code, mb,
                        r.headers.get("Last-Modified", ""), r.headers.get("ETag", "")]
            except Exception as e:  # noqa: BLE001
                fila = [ahora, dia, f"ERROR {type(e).__name__}", "", "", ""]
            w.writerow(fila)
            print(f"{dia:10s} status={fila[2]}  MB={fila[3] or '?':>7}  "
                  f"last-modified={fila[4] or '(no informado)'}")
    print(f"\nRegistrado en {LOG}")


if __name__ == "__main__":
    main()
