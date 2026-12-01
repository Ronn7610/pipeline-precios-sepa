# Pipeline de precios SEPA

Proyecto final · Data Engineering · Databricks (Free Edition)

> **Estado:** en construcción. Bronze y Silver están validados con 7 días de datos (23 al 29/11/2026); Gold y el SCD2 se ejecutaron con 9 días (23/11 al 01/12/2026). Las secciones marcadas como *(pendiente)* se completan a medida que avanza el proyecto.

## 1. Objetivo

Construir un pipeline de datos completo (Bronze → Silver → Gold) que ingiere **todos los días** los precios publicados por el sistema SEPA (Sistema Electrónico de Publicidad de Precios Argentinos), los limpia, los modela dimensionalmente y los expone en un dashboard para comparar los precios de una canasta fija de productos entre cadenas y a lo largo del tiempo.

### Preguntas de negocio *(borrador, a confirmar)*

- ¿Cómo evoluciona día a día el precio de la canasta en CABA y Buenos Aires?
- ¿Qué cadena ofrece el menor precio para el mismo producto (mismo código de barras)?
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
PC local (tarea programada a diario)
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
| Landing en CSV comprimido (`.csv.gz`) | Ahorra espacio en el Volume (límite de 5 GB). Medido: la carpeta de un día pesa ~16 MB, unas 5 veces menos que el CSV |
| Ingesta programada con el Programador de tareas de Windows | Cada archivo diario se reemplaza a la semana siguiente; la tarea corre después de la publicación (~13:19) |
| Bronze con todas las columnas en STRING | Conserva la estructura original; las conversiones de tipos se hacen en Silver |
| `COPY INTO` para cargar Bronze | Idempotente: no vuelve a cargar archivos ya cargados |
| Conciliación en cada capa | Bronze vs. control de la ingesta, y Silver: filas de Bronze = filas de Silver + filas rechazadas. Si no coincide, el notebook falla |
| Tabla `rechazados` en Silver | Los registros que incumplen reglas no se pierden: se guardan con su motivo y el registro original |
| Comparar el precio de lista del mismo código de barras (no el precio por kg o litro) | Las cadenas informan cantidad y unidad de forma inconsistente: por ejemplo, 3 banderas informan `2.2` con unidad `ml` para una botella de 2,2 litros (el precio por litro sale 1000 veces más alto) y otras informan `1 unidad` para una botella de 2,25 litros. Un código de barras identifica un envase concreto, así que se compara directamente el precio de lista. El precio por unidad base se conserva en Silver solo como dato informativo |
| Zips vacíos o corruptos | La ingesta los omite y los registra en el JSON de control; no tumban el pipeline |

## 5. Estado del proyecto

- [x] Fuente elegida y viabilidad verificada
- [x] Ingesta local con subida al Volume y ejecución programada
- [x] 1. Bronze (validado con 7 días)
- [x] 2. Silver (validado con 7 días)
- [ ] 3. Gold (modelo dimensional hecho; métricas en revisión)
- [x] 4. SCD tipo 2 (`dim_sucursal`): 65 sucursales con 2 versiones en 9 días
- [ ] 5. Calidad de datos (validaciones y tabla de resultados)
- [ ] 6. Orquestación (Job de Databricks)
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
python sepa_ingesta_local.py --dia hoy               # corrida diaria
python sepa_ingesta_local.py --dia viernes           # un día puntual
python sepa_ingesta_local.py --dia hoy --sin-subir   # prueba local, sin subir
```

Códigos de salida: `0` OK, `1` error, `2` el archivo del día todavía no se actualizó.

Para la ejecución diaria se usa el Programador de tareas de Windows (variables de entorno definidas a nivel de usuario, carpeta de inicio `src/ingesta`, hora posterior a las 13:30).

### 7.3 Procesamiento en Databricks

1. Importar los notebooks de `src/ETL/` al workspace.
2. Ejecutar `01_bronze` (carga el landing a Bronze y concilia).
3. Ejecutar `03_silver` (por defecto procesa solo las fechas pendientes).
4. Gold, SCD2 y calidad: *(pendiente)*
5. Orquestación con un Job programado: *(pendiente)*

## 8. Estructura del repositorio

```
pipeline-precios-sepa/
├── src/
│   ├── ingesta/   # script que corre en la PC local (descarga, filtra, sube) y canasta.csv
│   ├── DDL/       # creación de schemas y tablas
│   ├── EDA/       # exploración de la fuente y de Bronze (hallazgos y reglas)
│   └── ETL/       # notebooks: 01_bronze, 03_silver, (Gold, SCD2, calidad pendientes)
├── docs/          # arquitectura, modelo de datos y evidencias
├── requirements.txt
└── README.md
```

## 9. Flujo de datos por capa

| Capa | Tablas | Qué hace |
|---|---|---|
| Landing (Volume) | `landing/<tipo>/fecha=AAAA-MM-DD/*.csv.gz`, `_control/`, `_config/` | Archivos filtrados tal como vienen, más un JSON de auditoría por corrida |
| Bronze | `bronze.comercio`, `bronze.sucursal`, `bronze.producto`, `bronze.control_ingesta` | Datos originales (todo STRING) + fecha de los datos, archivo de origen y momento de carga |
| Silver | `silver.comercio`, `silver.sucursal`, `silver.precio`, `silver.ref_unidad_medida`, `silver.ref_provincia`, `silver.rechazados`, `silver.control_silver` | Tipos correctos, normalización, reglas de negocio, rechazados y conciliación |
| Gold | *(pendiente)* | Modelo dimensional y métricas |

## 10. Modelo de datos

*(pendiente: se completa con el diseño de Gold)*

## 11. Calidad de datos: hallazgos y reglas aplicadas en Silver

Resultados sobre 7 días (23 al 29/11/2026): 5.654.642 filas de precios, 14.014 sucursales-día y 317 filas de comercio. La conciliación Bronze = Silver + rechazados cierra para las tres tablas y las 7 fechas.

| Hallazgo | Regla en Silver | Qué pasa con el registro |
|---|---|---|
| 119 de 317 filas de `comercio` (37,5 %) no son comercios: líneas "Última actualización…" y filas vacías | Solo se conservan filas con `id_comercio` e `id_bandera` numéricos | Rechazado (`no_es_comercio`); quedan 198 filas |
| `comercio_version_sepa` en 3 formatos (`1.0`, `1`, `1.00`) | Se convierte a número | Normalizado |
| Textos con espacios sobrantes y vacíos | `trim`; vacío → NULL | Normalizado |
| Provincia escrita como "Buenos Aires" (7 filas) en vez de `AR-B` | Se unifica al código ISO | Normalizado |
| Código postal con 8 dígitos y ceros de relleno en 6.006 filas (42,9 %) | Se conservan los 4 dígitos; el formato CPA también se reduce a 4 | Normalizado (flag `cp_valido`) |
| 1 sucursal por día con coordenadas fuera de Argentina | Coordenadas → NULL | Se conserva con `coord_valida = false` |
| `precio_referencia` ≤ 0 en 5.936 filas (0,10 %) y `cantidad_presentacion` ≤ 0 en 6.083 (0,11 %) | Campo → NULL | Se conserva con flag (el precio de lista es válido) |
| `precio_lista` vacío, no numérico o ≤ 0 (hoy 0 casos) | Regla activa | Rechazado (`precio_lista_invalido`) |
| 71 variantes de unidades de medida (`gr`, `GRM`, `ml.`, `cmq`, `cc`…) | Tabla `ref_unidad_medida` (unidad estándar y factor a kg, l o unidad) | Normalizado; 0 sin mapeo |
| El precio de referencia de la cadena difiere del precio por unidad calculado en el 32,9 % de las filas; además cantidad y unidad vienen mal informadas en varias cadenas (cantidad en litros con unidad `ml`, "1 unidad" para envases de 2,25 L) | Se calcula `precio_por_unidad_base` solo como dato informativo | Se conservan ambos; Gold compara el precio de lista del mismo código de barras |
| Comercios con datos congelados (comercio 11 desde 2017/2021 y comercio 47 desde 2025): 126.665 filas, 2,2 % | `dato_desactualizado` si pasan más de 7 días sin actualizar | Se conserva con flag; Gold lo excluye de las comparaciones |
| Duplicados: 0 en sucursal y precio | Regla de unicidad activa | Rechazado (`clave_duplicada`) si aparecen |
| Precios cuya sucursal no existe: 0 | Regla de integridad activa | Rechazado (`sucursal_inexistente`) |
| Cobertura diaria irregular: hay cadenas que no publican algunos días (comercio 24: 3 de 7 días sin datos; comercio 9: falta el 27/11; comercio 13: la mitad de sus sucursales el 29/11) | No es una regla de limpieza: se mide como cobertura en Gold | El SCD2 no cierra una versión de sucursal solo porque falte un día |

## 12. Limitaciones y posibles mejoras

- La ingesta depende de que la PC local esté encendida y con internet. Mejora: moverla a una máquina o servicio siempre activo.
- Las cuotas de cómputo de Free Edition limitan el volumen y la frecuencia.
- Dos comercios aportan el 84,6 % de las filas de la canasta (27/11/2026): los precios deben compararse por cadena, no por cantidad de filas.
- La canasta se definió por presencia en cadenas, no es una canasta básica oficial. Mejora: sumar productos de almacén por palabras clave.
- Algunos códigos de producto vienen con ceros a la izquierda (por ejemplo, un EAN de 8 dígitos rellenado a 13). Si otra cadena informa el mismo producto con otro relleno, no se reconoce como el mismo. No se midió el alcance de este caso.
- Las cantidades y unidades de medida no son confiables entre cadenas (se verificó con Coca-Cola 2,25 L, Cepita 1 L y Cindor 1 L). Por eso las métricas comparan el precio de lista del mismo código de barras y no el precio por kg o litro. Mejora: corregir la cantidad y la unidad de cada cadena con reglas específicas.
- Cada archivo diario se reemplaza a la semana siguiente: un día que falle solo puede recuperarse durante ~7 días.
