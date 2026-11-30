# Pipeline de precios SEPA

Proyecto final · Data Engineering · Databricks (Free Edition)

> **Estado:** en construcción. Las secciones marcadas como *(pendiente)* se completan a medida que avanza el proyecto.

## 1. Objetivo

Construir un pipeline de datos completo (Bronze → Silver → Gold) que ingiere **todos los días** los precios publicados por el sistema SEPA (Sistema Electrónico de Publicidad de Precios Argentinos), los limpia, los modela dimensionalmente y los expone en un dashboard para comparar precios de una canasta fija de productos entre cadenas y en el tiempo.

### Preguntas de negocio *(borrador, a confirmar)*

- ¿Cómo evoluciona día a día el precio de la canasta en CABA y Buenos Aires?
- ¿Qué cadena ofrece el menor precio para la misma canasta?
- ¿Qué productos tuvieron la mayor variación de precio y cuánto difieren entre cadenas?

## 2. Fuente de datos

| Aspecto | Detalle |
|---|---|
| Origen | Portal de datos abiertos del Estado: `datos.produccion.gob.ar`, dataset SEPA |
| Formato | 7 archivos `.zip` (uno por día de la semana, reemplazados cada semana) |
| Estructura | zip → carpeta con la fecha → un zip por comercio → 3 CSV (`comercio`, `sucursal`, `producto`) con separador `\|` |
| Tamaño | ~322 MB por zip; ~13,4 millones de filas de precios y ~1,5 GB descomprimidos por día (medido el 27/11/2026) |
| Actualización | Diaria. En la semana observada, cada archivo se modificó cerca de las 13:19 hora de Argentina |

## 3. Arquitectura

*(diagrama pendiente: `docs/arquitectura.png`)*

```
PC local (programada a diario)
   └─ ingesta: descarga el zip, filtra, comprime y sube
        └─ Volume de Unity Catalog  (landing: CSV .gz + control JSON)
             └─ Job de Databricks
                  Bronze → Silver → Gold (+ SCD2 + calidad)
                       └─ Dashboard
```

### Por qué la ingesta corre en una PC local

- Databricks Free Edition restringe el acceso a internet saliente a dominios permitidos: el dominio de SEPA no resuelve desde el workspace.
- GitHub Actions recibe un `403` del portal (bloqueo del lado del servidor).
- Desde una conexión local sí se descarga, y el workspace acepta archivos por la API de Volumes con un token personal.

## 4. Decisiones técnicas

| Decisión | Motivo / evidencia |
|---|---|
| Recorte por provincias (CABA y Buenos Aires) | Concentran el 65,6 % de las filas de precios del 27/11/2026 |
| Canasta fija de 500 EAN (`src/ingesta/canasta.csv`) | Los productos de mayor presencia en cadenas; permite comparar el mismo producto entre cadenas y entre días. Reduce ~13,4 M de filas a ~783 mil por día |
| Landing en CSV comprimido (`.csv.gz`) | Ahorra espacio en el Volume (límite de 5 GB). Medido: la carpeta de un día pesa ~16 MB *(completar con el valor definitivo)* |
| Bronze con todas las columnas en STRING | Conserva la estructura original; las conversiones de tipos se hacen en Silver |
| `COPY INTO` para cargar Bronze | Idempotente: no vuelve a cargar archivos ya cargados |
| Conciliación Bronze vs. control de ingesta | Detecta cargas incompletas o duplicadas; si no coincide, el notebook falla |
| Zips vacíos o corruptos | La ingesta los omite y los registra en el JSON de control; no tumban el pipeline |

## 5. Estado del proyecto

- [x] Fuente elegida y viabilidad verificada
- [x] Ingesta local con subida al Volume
- [ ] 1. Bronze *(notebook escrito, en validación)*
- [ ] 2. Silver
- [ ] 3. Gold (modelo dimensional y métricas)
- [ ] 4. SCD tipo 2
- [ ] 5. Calidad de datos
- [ ] 6. Orquestación
- [ ] 7. Optimización
- [ ] 8. Dashboard
- [ ] 9. Documentación final (diagrama, modelo de datos)

## 6. Requisitos

- Cuenta de Databricks Free Edition (cómputo serverless).
- Catálogo `precios_sepa` con un Volume en `/Volumes/precios_sepa/sepa/raw`.
- Python 3.10 o superior en la PC local, con las librerías de `requirements.txt`.
- Un token personal de Databricks, **siempre como variable de entorno** (nunca dentro del código ni del repositorio).

## 7. Cómo ejecutarlo

### 7.1 Preparar Databricks (una sola vez)

```sql
CREATE SCHEMA IF NOT EXISTS precios_sepa.sepa;
CREATE VOLUME IF NOT EXISTS precios_sepa.sepa.raw;
```

### 7.2 Ingesta (en la PC local)

```powershell
pip install -r requirements.txt
$env:DATABRICKS_HOST="https://<tu-workspace>.cloud.databricks.com"
$env:DATABRICKS_TOKEN="<tu-token>"
$env:DATABRICKS_VOLUME_PATH="/Volumes/precios_sepa/sepa/raw"

cd src/ingesta
python sepa_ingesta_local.py --dia hoy            # corrida diaria
python sepa_ingesta_local.py --dia viernes        # un día puntual
python sepa_ingesta_local.py --sin-subir --dia hoy  # prueba local, sin subir
```

Códigos de salida: `0` OK, `1` error, `2` el archivo del día todavía no se actualizó.

### 7.3 Procesamiento en Databricks

1. Importar los notebooks de `src/ETL/` al workspace.
2. Ejecutar `01_bronze` (carga el landing a Bronze y concilia).
3. Silver, Gold, SCD2 y calidad: *(pendiente)*
4. Orquestación con un Job programado: *(pendiente)*

## 8. Estructura del repositorio

```
pipeline-precios-sepa/
├── src/
│   ├── ingesta/   # script que corre en la PC local (descarga, filtra, sube)
│   ├── DDL/       # creación de schemas y tablas
│   ├── EDA/       # exploración de la fuente y análisis de alcance
│   └── ETL/       # notebooks Bronze, Silver, Gold, SCD2, calidad
├── docs/          # arquitectura, modelo de datos y evidencias
├── requirements.txt
└── README.md
```

## 9. Modelo de datos

*(pendiente: se completa con el diseño de Gold)*

## 10. Calidad de datos: hallazgos hasta ahora

- Archivos de comercio vacíos (0 bytes) dentro del zip diario.
- Sucursales sin provincia (6,4 % de las sucursales del 27/11/2026) y un caso con la provincia escrita como texto en lugar del código ISO.
- `productos_ean` es un indicador (1 = el código es un EAN, 0 = código interno); el código del producto está en `id_producto`.
- Los datos están muy concentrados: dos comercios aportan el 84,6 % de las filas de la canasta del 27/11/2026.

## 11. Limitaciones y posibles mejoras

- La ingesta depende de que la PC local esté encendida y con internet. Mejora: moverla a una máquina o servicio siempre activo.
- Las cuotas de cómputo de Free Edition limitan el volumen y la frecuencia.
- La canasta se definió por presencia en cadenas, no es una canasta básica oficial. Mejora: sumar productos de almacén por palabras clave.
- Cada archivo diario se reemplaza a la semana siguiente: un día que falle solo puede recuperarse durante ~7 días.
