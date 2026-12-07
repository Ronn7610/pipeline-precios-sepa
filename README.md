# Pipeline de precios SEPA

Proyecto final · Data Engineering · Databricks (Free Edition)

> **Estado:** en construcción. Bronze y Silver están validados con 7 días de datos (23 al 29/11/2026); Gold, el SCD2, la calidad y la optimización se ejecutaron con 9 días (23/11 al 01/12/2026). Las secciones marcadas como *(pendiente)* se completan a medida que avanza el proyecto.
>
> Las cifras de este documento corresponden a la ejecución del 01/12/2026 (9 días de datos). El pipeline suma un día por día, por lo que el dashboard puede mostrar valores levemente mayores.

## 1. Objetivo

Construir un pipeline de datos completo (Bronze → Silver → Gold) que ingiere **todos los días** los precios publicados por el sistema SEPA (Sistema Electrónico de Publicidad de Precios Argentinos), los limpia, los modela dimensionalmente y los expone en un dashboard para comparar los precios de una canasta fija de productos entre cadenas y a lo largo del tiempo.

### Preguntas de negocio y dónde se responden

| Pregunta | Dónde se responde en el dashboard |
|---|---|
| ¿Cómo evoluciona día a día el precio de la canasta en CABA y Buenos Aires? | Página «Evolución de la canasta»: índice con base 100 en el primer día, por provincia y por cadena |
| ¿Qué cadena ofrece el menor precio para el mismo producto? | Página «¿Qué cadena es más barata?» (todas las cadenas) y, para un producto puntual, la tabla de dispersión de «Evolución de un producto» (columna `cadena_mas_barata`) |
| ¿Qué productos tuvieron la mayor variación de precio y cuánto difieren entre cadenas? | Páginas «Variación de precios» (mayores subas y bajas) y «Evolución de un producto» (brecha entre cadenas) |

## 2. Fuente de datos

| Aspecto | Detalle |
|---|---|
| Origen | Portal de datos abiertos del Estado: `datos.produccion.gob.ar`, dataset SEPA |
| Formato | 7 archivos `.zip` (uno por día de la semana, reemplazados cada semana) |
| Estructura | zip → carpeta con la fecha → un zip por comercio → 3 CSV (`comercio`, `sucursal`, `producto`) con separador `\|` |
| Tamaño | ~322 MB por zip; ~13,4 millones de filas de precios y ~1,5 GB descomprimidos por día (medido el 27/11/2026) |
| Actualización | Diaria. En la semana observada, cada archivo se modificó cerca de las 13:19 hora de Argentina |

## 3. Arquitectura

![Arquitectura del pipeline](docs/arquitectura.png)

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
- [x] 3. Gold (esquema en estrella, 5 vistas de métricas; 7,2 millones de filas de hechos)
- [x] 4. SCD tipo 2 (`dim_sucursal`): 65 sucursales con 2 versiones en 9 días
- [x] 5. Calidad de datos: 29 reglas, 0 fallas bloqueantes y 6 alertas (`gold.calidad_resultados`)
- [x] 6. Orquestación: Job de 5 tareas con ejecución diaria automática (15:30, hora de Buenos Aires) y notificaciones por mail; probado con una corrida exitosa, un fallo de ingesta (las tareas siguientes quedan sin ejecutar) y un fallo de calidad
- [x] 7. Optimización: 9 archivos → 1 con `OPTIMIZE ZORDER` (ver sección 13)
- [x] 8. Dashboard: Databricks AI/BI sobre las vistas de Gold, 4 páginas (ver sección 14)
- [x] 9. Documentación: README, diagrama de arquitectura (`docs/arquitectura.png`) y modelo de datos (sección 10)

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

Para la ejecución diaria se usa el Programador de tareas de Windows (variables de entorno definidas a nivel de usuario, carpeta de inicio `src/ingesta`, programada a las 14:30, hora de Buenos Aires, es decir, después de la publicación de las ~13:19).

### 7.3 Procesamiento en Databricks

1. Importar los notebooks de `src/ETL/` al workspace.
2. Ejecutar en orden: `00_verificar_landing` (comprueba que llegó la ingesta del día), `01_bronze` (carga el landing y concilia), `03_silver` (procesa las fechas pendientes), `04_gold` (dimensiones, SCD2, hechos y vistas de métricas) y `05_calidad` (validaciones; falla si se rompe una regla bloqueante).
3. `06_optimizacion` se ejecuta una sola vez (mide y aplica `OPTIMIZE`).
4. Orquestación: un Job con 5 tareas en serie (`00_verificar_landing` → `01_bronze` → `03_silver` → `04_gold` → `05_calidad`), serverless, con horario diario a las 15:30 (America/Argentina/Buenos_Aires), una hora después de la ingesta local, y notificaciones por mail al iniciar, al terminar bien y al fallar. Si una tarea falla, las siguientes no se ejecutan. Para mostrar un fallo se lanza con `simular_fallo = si` en la tarea de calidad.

## 8. Estructura del repositorio

```
pipeline-precios-sepa/
├── src/
│   ├── ingesta/   # script que corre en la PC local (descarga, filtra, sube) y canasta.csv
│   ├── DDL/       # creación de schemas y tablas
│   ├── EDA/       # exploración de la fuente y de Bronze (hallazgos y reglas)
│   └── ETL/       # notebooks: 00_verificar_landing, 01_bronze, 03_silver, 04_gold, 05_calidad, 06_optimizacion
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
| Gold | `gold.dim_fecha`, `dim_provincia`, `dim_comercio`, `dim_producto`, `dim_sucursal` (SCD2), `fact_precio`, vistas `vw_*`, `calidad_resultados`, `evidencia_optimizacion` | Modelo en estrella y métricas del negocio |

## 10. Modelo de datos

Esquema en estrella. **Granularidad de `fact_precio`:** una fila por producto, sucursal y fecha (el precio que una sucursal informó para un producto ese día).

| Tabla | Clave natural | Notas |
|---|---|---|
| `fact_precio` | fecha + sucursal + producto | Medidas: `precio_lista`, `precio_promo1`, `precio_promo2`, `tiene_promo`, `comercio_desactualizado` |
| `dim_fecha` | fecha | Calendario con día de la semana y fin de semana |
| `dim_comercio` | `id_comercio` + `id_bandera` | La cadena; último valor conocido (tipo 1) |
| `dim_producto` | código de barras sin ceros a la izquierda | 500 productos de la canasta (tipo 1) |
| `dim_provincia` | código ISO | Referencia de las 24 jurisdicciones |
| `dim_sucursal` | `id_comercio` + `id_bandera` + `id_sucursal` | **SCD tipo 2** |

**Claves sustituta:** número calculado con `xxhash64` a partir de la clave natural (en `dim_sucursal`, también de la fecha de inicio de la versión). Es determinístico, por lo que una dimensión se puede reconstruir sin romper las claves de la tabla de hechos.

**SCD tipo 2 en `dim_sucursal`:** cada versión tiene `sk_sucursal`, `fecha_inicio`, `fecha_fin` y `es_vigente`. Cuando cambia un atributo versionado (horarios, dirección, nombre, tipo, barrio, localidad, provincia o código postal) se cierra la versión anterior y se crea una nueva. Una sucursal que no aparece un día no se cierra. Ejemplo real: la sucursal 13/1/1 cambió su horario de lunes de `08:30 a 20:30` a `08:30 a 21:00`; la versión vieja rige del 23 al 24/11/2026 y la nueva desde el 25/11. Hay 65 sucursales con 2 versiones en 9 días.

**Métricas** (vistas de `gold`, comparan el precio de lista del mismo código de barras y excluyen comercios con datos desactualizados):

| Vista | Pregunta | Cómo se calcula |
|---|---|---|
| `vw_indice_precio_cadena` | ¿Qué cadena es más barata? | Precio de la cadena ÷ precio promedio del mercado para cada producto (con 3 o más cadenas); se promedia por cadena. 1,00 = promedio |
| `vw_precio_cadena_producto_dia` | ¿Cómo evoluciona el precio? | Precio de lista promedio de la cadena entre sus sucursales, por día |
| `vw_variacion_producto` | ¿Qué productos variaron más? | Precio del último día ÷ precio del primer día − 1, por cadena, promediado entre cadenas |
| `vw_dispersion_producto` | ¿Cuánto difieren entre cadenas? | Precio máximo ÷ precio mínimo − 1 |
| `vw_cobertura_diaria` | ¿Qué cadenas publicaron cada día? | Sucursales y precios por cadena y fecha, con ceros en las ausencias |
| `vw_indice_canasta_cadena` y `vw_indice_canasta` | ¿Cómo evoluciona el precio de la canasta? | Cada combinación cadena-producto se divide por su precio del primer día; se promedia por cadena (índice con base 100) y luego entre cadenas. Solo entran las combinaciones con precio todos los días y las cadenas con 100 productos o más |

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

## 12. Validaciones de calidad (`05_calidad`)

29 reglas sobre Bronze, Silver y Gold: nulos, unicidad, tipos, rangos, integridad entre tablas, validez del SCD2, frescura y cobertura. Cada ejecución se guarda en `gold.calidad_resultados` (la última se ve en `gold.vw_calidad_ultima_ejecucion`).

- **Bloqueantes:** si se incumplen, el resultado es `FALLA` y el notebook se corta (dentro del Job, la tarea queda en rojo).
- **Advertencias:** el resultado es `ALERTA`; se informa y el pipeline sigue.
- Resultado del 02/12/2026: 23 reglas OK, 6 alertas y ninguna falla. Las alertas son esperadas: precios de referencia (0,11 %) y cantidades (0,11 %) inválidos, comercios con datos congelados (162.855 filas, 2,25 %), 9 coordenadas fuera de Argentina, 90 códigos postales no normalizables (0,5 %) y 10 ausencias de cadenas sobre 189 combinaciones cadena/día.
- Registros rechazados en Silver: 153 filas de `comercio` (`no_es_comercio`). Se guardan en `silver.rechazados` con su motivo y el registro original.
- Con el parámetro `simular_fallo = si` se fuerza una falla para mostrar cómo se ve en el Job.

## 13. Optimización

La tabla real `fact_precio` ocupa un solo archivo de ~30 MB porque la primera carga escribió los 9 días juntos, así que `OPTIMIZE` no encontró nada que compactar. Para mostrar el caso de producción (una carga por día) se midió una copia cargada día por día:

| Etapa | Archivos | Tamaño | Evolución de un producto | Precios de un producto en un día |
|---|---|---|---|---|
| Antes de `OPTIMIZE` | 9 | 32,3 MB | 916 ms | 643 ms |
| Después de `OPTIMIZE ZORDER BY (sk_producto, fecha_datos)` | 1 | 31,8 MB | 719 ms | 583 ms |

La compactación (9 → 1 archivo) es el efecto claro. La consulta de evolución de un producto mejora un 22 %, por encima del ruido medido en una corrida sin cambios (entre -3,5 % y +1,7 %); la de precios de un producto en un día mejora un 9 %, apenas por encima de ese ruido. Con ~30 MB el tiempo está dominado por costos fijos, así que el efecto debería crecer con el historial. Decisiones: no particionar (pocos MB por día), activar `optimizeWrite` y `autoCompact` en la tabla real y ejecutar `VACUUM`.

## 14. Dashboard

Dashboard de Databricks AI/BI («Precios SEPA · CABA y Buenos Aires») conectado a las vistas de `precios_sepa.gold`. Cada visual lee una vista: no hay joins ni relaciones entre tablas. Los filtros globales (provincia, fecha, producto y cadena) se aplican a las vistas que tienen esa columna. Todos los indicadores comparan el precio de lista del mismo código de barras y excluyen los comercios con datos desactualizados.

| Página | Visuales | Vistas | Cómo se calcula |
|---|---|---|---|
| ¿Qué cadena es más barata? | Barras por cadena, última fecha de datos, cantidad de cadenas comparadas | `vw_indice_precio_cadena` | Para cada producto, precio de la cadena ÷ precio promedio del mercado (productos con 3 o más cadenas); se promedia por cadena. 1,00 = promedio. Solo cadenas con 100 productos o más |
| Evolución de la canasta | Líneas del índice por provincia y por cadena, variación acumulada | `vw_indice_canasta`, `vw_indice_canasta_cadena` | Índice con base 100 en el primer día: promedio de (precio de hoy ÷ precio del primer día) de cada cadena-producto con precio todos los días; luego promedio entre cadenas con 100 productos o más |
| Evolución de un producto | Líneas por cadena y tabla de dispersión | `vw_precio_cadena_producto_dia`, `vw_dispersion_producto` | Precio de lista promedio de la cadena entre sus sucursales, por día. Brecha = precio máximo ÷ precio mínimo − 1 entre cadenas |
| Variación de precios | Top 10 y tabla por producto | `vw_variacion_producto` | Precio del último día ÷ precio del primer día − 1, por cadena (con datos); promedio entre cadenas. Solo productos con 3 o más cadenas |
| Cobertura y calidad | Matriz cadena × día, contadores y tabla de reglas | `vw_cobertura_diaria`, `vw_calidad_ultima_ejecucion` | Sucursales con precios por cadena y día (en rojo, cero). Resultado de las 29 reglas de la última ejecución |

**Cómo leerlo**
- En la página de evolución hay que elegir un producto: sin selección, las curvas promedian productos distintos.
- El período es corto (del 23/11 al 02/12/2026): las variaciones son de corto plazo, no una inflación.
- Las cadenas con menos de 100 productos de la canasta (estaciones de servicio, farmacias) no se comparan.
- Hay descripciones de producto repetidas para códigos de barras distintos (por ejemplo «GASEO COLA» corresponde a más de un envase): el filtro por producto usa la descripción y puede mezclar envases. Mejora: filtrar por descripción más código de barras.
- Un cero en la matriz de cobertura significa que la cadena no publicó ese día, no que haya cerrado.

## 15. Limitaciones y posibles mejoras

- La ingesta depende de que la PC local esté encendida y con internet. Mejora: moverla a una máquina o servicio siempre activo.
- Las cuotas de cómputo de Free Edition limitan el volumen y la frecuencia.
- Dos comercios aportan el 84,6 % de las filas de la canasta (27/11/2026): los precios deben compararse por cadena, no por cantidad de filas.
- La canasta se definió por presencia en cadenas, no es una canasta básica oficial. Mejora: sumar productos de almacén por palabras clave.
- Algunos códigos de producto vienen con ceros a la izquierda (por ejemplo, un EAN de 8 dígitos rellenado a 13). Si otra cadena informa el mismo producto con otro relleno, no se reconoce como el mismo. No se midió el alcance de este caso.
- Las cantidades y unidades de medida no son confiables entre cadenas (se verificó con Coca-Cola 2,25 L, Cepita 1 L y Cindor 1 L). Por eso las métricas comparan el precio de lista del mismo código de barras y no el precio por kg o litro. Mejora: corregir la cantidad y la unidad de cada cadena con reglas específicas.
- El índice de la canasta usa solo combinaciones cadena-producto con precio todos los días del período y cadenas con 100 productos o más. Con períodos largos conviene un índice encadenado (día contra día) para no ir perdiendo series.
- Hay pocos días de historia: las variaciones son de corto plazo.
- Cada archivo diario se reemplaza a la semana siguiente: un día que falle solo puede recuperarse durante ~7 días.
