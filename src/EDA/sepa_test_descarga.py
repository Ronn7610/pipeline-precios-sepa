import requests
url = "https://datos.produccion.gob.ar/dataset/6f47ec76-d1ce-4e34-a7e1-621fe9b1d0b5/resource/91bc072a-4726-44a1-85ec-4a8467aad27e/download/sepa_viernes.zip"
r = requests.get(url, headers={"Range": "bytes=0-1023", "User-Agent": "Mozilla/5.0"}, timeout=60)
print(r.status_code, r.headers.get("Content-Type"), len(r.content))