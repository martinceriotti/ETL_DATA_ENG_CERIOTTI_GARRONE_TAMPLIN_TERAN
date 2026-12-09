# Runbook · Puesta en marcha del pipeline de punta a punta

Este documento cuenta qué hicimos y por qué. Va desde configurar Databricks con Git hasta el tablero de
Power BI e incluye los pasos manuales en la interfaz, que no quedan registrados en el código. Las
decisiones de diseño de cada capa se explican en detalle en el [README](../README.md#decisiones).

| | |
|---|---|
| Workspace | Azure Databricks · catálogo `grupo_3_flights` (entorno `dev`) |
| Repositorio | este repo, conectado como Git folder |
| Datos | Kaggle *2015 Flight Delays* (CSV) · Open-Meteo (clima horario) · Nager.Date (feriados) |

---

## 1. Databricks conectado a Git

**Qué hicimos**
1. En el workspace: *Workspace → Create → Git folder* con la URL del repo de GitHub, rama `main`.
2. El código va en `src/vuelos/` como paquete Python, separado por capa (`common`, `bronze`, `silver`,
   `gold`). Los notebooks de `notebooks/` solo leen parámetros y llaman a ese paquete.
3. La configuración por entorno está en `conf/settings.toml` (`[default]`, `[dev]`, `[prod]`): catálogo,
   rango de fechas, top N aeropuertos, límites de la API y tolerancias de calidad.

**Por qué**
- La consigna pide buenas prácticas de repo: historia de commits, revisión de código y nada de lógica
  escondida en notebooks.
- Con la lógica en un paquete se puede testear con `pytest`, tanto en la máquina local como en Databricks.
- Para cambiar de entorno o de rango de fechas se cambian parámetros, no código.
- En el repo no hay secretos: `.env`, `kaggle.json` y `.databrickscfg` están en `.gitignore`.

**Rutina de trabajo**
1. Cada cambio se commitea y se sube a `main`.
2. En Databricks: *Pull* en el Git folder.
3. En el notebook, correr `dbutils.library.restartPython()` para que Python lea el código nuevo.
4. Validar con `notebooks/00_smoke_test.py` y `notebooks/run_tests.py`. Este último corre también los
   tests de Spark.

---

## 2. Catálogo, esquemas y archivos crudos

**Qué hicimos (en la interfaz)**
1. *Catalog → Create catalog* `grupo_3_flights`.
2. Esquemas `bronze`, `silver` y `gold`.
3. *Create volume* `bronze.rawdata` y carga manual de los CSV de Kaggle: `airlines.csv`,
   `airports.csv` y `flights.csv`. Quedan en `/Volumes/grupo_3_flights/bronze/rawdata/`.

**Por qué**
- Usamos un esquema por capa de la arquitectura Medallion. Así podemos dar permisos por capa: el lector
  externo ve solo gold.
- Unity Catalog nos da comentarios y linaje, y el Volume guarda los crudos dentro del catálogo sin montar
  storage externo.
- Los CSV no se suben al repo (`*.csv` en `.gitignore`).

---

## 3. Bronze: copia fiel de cada fuente

Bronze tiene tres notebooks, que se corren en este orden: `notebooks/bronze/01_ingest_files.py`,
`02_ingest_weather.py` y `03_ingest_holidays.py`.

### 3.1 CSV de Kaggle → `bronze.airlines`, `bronze.airports`, `bronze.flights`

| Qué | Por qué |
|---|---|
| Todas las columnas como texto, con esquema explícito y header validado | Bronze es la copia fiel de la fuente. Así se conservan rarezas, como los ids numéricos de aeropuerto de octubre, y no recorremos 565 MB para inferir el esquema. |
| Full load con *overwrite* | La fuente es estática. Reemplazar todo hace que una nueva corrida no duplique filas, y el *repair run* queda simple. |
| Filas mal formadas → `bronze.ingest_rejects`; una fila por archivo y lote → `bronze.ingest_log` | Auditoría: cada rechazo queda trazado con la línea cruda y el motivo. |
| Columnas de linaje en cada fila: `_source_file`, `_file_modified_at`, `_ingested_at`, `_batch_id` | Saber de qué archivo y de qué corrida sale cada dato. |

**Resultado:** 14 aerolíneas, 322 aeropuertos, 5.819.079 vuelos y 0 rechazos.

### 3.2 Clima (Open-Meteo) → `bronze.weather_hourly_raw`

| Qué | Por qué |
|---|---|
| Solo los 50 orígenes con más vuelos | Cubren la mayoría de los vuelos y mantienen el uso de la API dentro del cupo gratuito. |
| Estimación del costo antes de llamar (unas 780 de las 10.000 unidades diarias) y corte si se pasa | Respetar los límites de la API: la consigna lo pide. |
| Ventana deslizante de 60 s (600 por minuto) y reintentos con espera ante 429 y 5xx | Evitar bloqueos y tolerar fallos transitorios. |
| Lo que ya se descargó no se vuelve a pedir | Volver a correr es seguro y barato: en la segunda corrida se cargaron 0 filas. Un *repair run* solo pide lo que falta. |
| Se guarda el JSON tal como llega | El parseo es una transformación, así que va en silver. |

### 3.3 Feriados (Nager.Date, opcional) → `bronze.holidays_raw`

Hace una llamada por año del rango y guarda el JSON tal como llega. Sumamos esta fuente para tener
variables de calendario (feriado y distancia al feriado) para el modelo.

---

## 4. Silver: tipado, limpieza y calidad

Silver se construye con `notebooks/silver/build_silver.py`, que tiene un parámetro `unit` en la barra de
widgets. Se corre primero con `unit=flights` y después con `weather` y `holidays`.

| Qué | Por qué |
|---|---|
| Horarios `HHMM` → `TIMESTAMP_NTZ` en hora local; `2400` es las 00:00 del día siguiente | La fuente y el clima vienen en hora local: se unen por aeropuerto y hora sin convertir zonas horarias. |
| `flight_id` estable, calculado con hash | Clave única para controlar duplicados y para gold. |
| Ids numéricos de octubre mapeados a IATA, por votación de firma de vuelo (aerolínea, número, distancia) | Sin el mapeo, octubre quedaría sin aeropuertos. Se resolvieron 300 de 307 ids; quedan 519 vuelos sin resolver, marcados como `UNRESOLVED`. |
| El JSON de clima pasa a una fila por aeropuerto y hora (438.000 filas) | Formato listo para unir con los vuelos. |
| Nueva corrida con `replaceWhere` sobre el rango de fechas | Procesar un mes no borra el resto del año ni duplica filas. |
| Controles de calidad registrados en `silver.dq_results` | Los de severidad `error` (claves únicas, conciliación con bronze, aeropuertos resueltos con 1 % de tolerancia) frenan el pipeline. Los de severidad `warn` solo se registran. |

> Al leer `dq_results`: `severity=error` indica que el control es **bloqueante**, no que falló. El
> resultado está en `passed`.

---

## 5. Gold: dos productos de datos

Gold se construye con `notebooks/gold/build_gold.py`. Se corre primero con `unit=star` y después con
`unit=ml`. Las tres consultas de la consigna están en `notebooks/gold/analytics_queries.py`.

### 5.1 Modelo estrella

- `fact_flights`: un vuelo programado por fila, incluidos cancelados y desviados.
- Dimensiones: `dim_date`, `dim_airline`, `dim_airport` (como origen y como destino) y `dim_weather`
  (categorías de precipitación, viento y nieve).
- Claves sustitutas estables y miembro desconocido `-1`. **Por qué:** integridad referencial total, que
  se controla en cada corrida. Los vuelos sin clima o con aeropuerto sin resolver se vinculan igual.
- Comentarios de tabla y columna en Unity Catalog.

### 5.2 Tabla de entrenamiento ML (`ml_flight_delay_training`)

- Objetivo: llegada con 15 minutos o más de retraso.
- Predictoras: calendario, ruta, clima en el origen e historial de los **28 días anteriores** al vuelo.
- Particiones temporales: train hasta agosto, validation de septiembre a octubre, test noviembre y diciembre.
- **Sin fuga de información:** una especificación estática más un control de calidad impiden usar como
  predictora una columna que se conoce recién después del vuelo.
- `ml_row_accounting` explica cuántas filas entran y por qué motivo se excluye cada una.

---

## 6. Service principal y acceso externo a gold

**Objetivo:** que la cátedra y los integrantes del grupo lean gold desde fuera de Databricks, con una
identidad de máquina y con el mínimo privilegio.

**Qué hicimos (en la interfaz, como admin del workspace)**
1. *Settings → Identity and access → Service principals → Add new*: `sp-vuelos-lectura`, administrado
   por Databricks. Copiamos su **Application ID** (`ecf3f638-498a-46e1-aef9-3513488ca469`).
2. En el service principal, *Configurations*: **Databricks SQL access** activado y el resto de los
   permisos (Workspace, Consumer, Admin) desactivados.
3. *Secrets → Generate secret*, uno por integrante, con vencimiento acotado al cuatrimestre:
   - Para el script de Python alcanza con el alcance `sql:read:restricted-query`.
   - **Power BI necesita el alcance `sql` completo.** La pestaña *BI Tools* ofrece por defecto
     "Read + Restricted query", que no alcanza.
   - El secreto se ve una sola vez. Se comparte por un canal seguro, nunca por el repo ni por chat.
4. *SQL Warehouses → Create*: `wh-vuelos-lectura`, serverless, 2X-Small, con auto-stop a los 10 minutos.
   En *Permissions*, el service principal con **Can use**. Hostname y HTTP path se copian de
   *Connection details*.
5. Permisos de Unity Catalog: al correr `build_gold` con `unit=star` y el parámetro
   `gold_readers = <Application ID>` se ejecutan los grants. El valor está en `[dev]` de
   `conf/settings.toml`.
   ```sql
   GRANT USE CATALOG ON CATALOG grupo_3_flights TO `<Application ID>`;
   GRANT USE SCHEMA, SELECT ON SCHEMA grupo_3_flights.gold TO `<Application ID>`;
   ```

**Por qué**
- Un service principal no depende de la cuenta de una persona y no vence cuando alguien deja el proyecto.
- Usa OAuth máquina a máquina (M2M) con secretos individuales: si se filtra uno, se revoca sin afectar al resto.
- El warehouse chico con auto-stop mantiene el costo casi en cero cuando no se usa.

### 6.1 Qué es el SQL Warehouse (y qué no es)

El SQL Warehouse **no es un agrupador de tablas ni guarda réplicas**: es **solo cómputo**, un motor de
SQL que se enciende, ejecuta consultas y se apaga. El nombre confunde porque en el mundo clásico un *data
warehouse* es una base de datos con sus datos adentro. En Databricks, almacenamiento, catálogo y cómputo
son tres capas separadas:

| Capa | Qué es en este TP | Qué hace |
|---|---|---|
| **Almacenamiento** | Archivos Delta (Parquet + log de transacciones) en el storage de Azure del catálogo | Ahí están los datos, **una sola copia** |
| **Unity Catalog** | `grupo_3_flights` → `bronze` / `silver` / `gold` → tablas | Indica dónde está cada tabla, su esquema y comentarios, y **quién puede leerla** (los `GRANT`) |
| **Cómputo** | El SQL Warehouse `wh-vuelos-lectura`, el serverless de los notebooks y el del Job | Lee y escribe esos archivos cuando alguien ejecuta algo |

**Qué pasa cuando Power BI o `query_gold.py` consultan `gold.fact_flights`:**
1. El cliente se conecta al **warehouse** con el service principal (OAuth M2M).
2. El warehouse le pregunta a **Unity Catalog** si ese service principal puede leer `gold.fact_flights`.
   Unity Catalog responde que sí, por el `GRANT SELECT` sobre gold.
3. El warehouse lee los **archivos Delta** del storage, calcula y devuelve el resultado.
4. Tras 10 minutos sin consultas se apaga. Los datos quedan intactos en el storage.

```
Power BI / query_gold.py ──► SQL Warehouse (cómputo) ──► Unity Catalog (¿tiene permiso?) ──► archivos Delta
Lakeflow Job ──────────────► serverless de jobs (cómputo) ──┘                               (una sola copia)
```

**Consecuencias:**
- **Dos permisos distintos:** *Can use* sobre el warehouse da permiso para usar la máquina. `SELECT` sobre
  gold da permiso para leer los datos. El service principal necesita los dos. Por eso, aunque use el mismo
  warehouse, no puede leer silver.
- **Siempre se ven los datos actuales:** cuando el Job reescribe gold, la próxima consulta ya ve los datos
  nuevos. No hay copias que sincronizar.
- **El costo es por tiempo encendido:** el warehouse cobra mientras está prendido. Las tablas cuestan solo
  el almacenamiento, que es mínimo. Por eso usamos el tamaño más chico (2X-Small) con auto-stop a los 10 minutos.
- **El Job no usa el warehouse:** corre en su propio cómputo serverless y escribe las mismas tablas que
  después lee el warehouse.

**Cliente Python** (`scripts/query_gold.py`)
```bash
pip install -e ".[client]"
cp .env.example .env          # hostname, HTTP path, client id y el secreto propio
python scripts/query_gold.py                    # las 3 consultas de la consigna
python scripts/query_gold.py --query 3 --csv-dir out
```

**Evidencia de mínimo privilegio:** la consulta
`--sql "SELECT * FROM grupo_3_flights.silver.flights LIMIT 1"` falla con `INSUFFICIENT_PERMISSIONS`.

---

## 7. Tablero de Power BI

**Dónde está:** `tableros/tablero_powerbi_grupo3.pbip`, en formato PBIP: modelo semántico en TMDL y
reporte en PBIR, todo como texto versionable.

**Qué hicimos**
1. *Obtener datos → Azure Databricks*, con el hostname y el HTTP path del warehouse y modo **DirectQuery**.
   Credenciales: *Service principal*, con el Application ID y un secreto con alcance `sql` completo.
2. Modelo estrella en Power BI:
   - La tabla de hechos `Vuelos` se relaciona con `Fecha`, `Aerolínea`, `Aeropuerto origen`,
     `Aeropuerto destino` y `Clima`.
   - Columnas renombradas al español, claves técnicas ocultas y meses y días ordenados.
   - Medidas en carpetas: Volumen, Puntualidad, Causas de demora, Clima, Rutas, Calidad y ML.
3. Cuatro páginas:

   | Página | Contenido |
   |---|---|
   | **Resumen** | Indicadores de vuelos, demoras, cancelaciones y desvíos. Evolución mensual y ranking de aerolíneas. |
   | **Clima** | Retraso según precipitación y viento en los 10 orígenes con más vuelos. Cancelaciones por clima. |
   | **Rutas y horarios** | Rutas con más retraso (con al menos 1.000 vuelos), demora según la hora y aeropuertos con más vuelos. |
   | **Causas y calidad** | Minutos de demora por causa, cancelaciones por causa, aeropuertos sin resolver y composición de la tabla de ML. |

**Por qué**
- Muestra el acceso externo funcionando de punta a punta con el mismo service principal.
- Con DirectQuery los datos no se copian fuera de Databricks.
- El formato PBIP permite revisar los cambios en Git.

**Ajustes necesarios para DirectQuery sobre Databricks**
- `Vuelos programados` usa `COUNT(flight_id)` en lugar de `COUNTROWS`. Usada sola, sin agrupar,
  `COUNTROWS` no se traduce a SQL ("No se ha podido plegar la expresión").
- Las dos tablas de aeropuerto leen la misma `dim_airport`. En su consulta se renombran las columnas con
  prefijo `orig_` y `dest_` para que no choquen ("El campo 'airport_iata' ya existe en el registro").
- `TIMESTAMP_NTZ` llega a Power BI como texto. Para los análisis por hora se usa
  `scheduled_departure_hour`.

---

## 8. Orquestación con Lakeflow Job

**Qué hicimos**
1. Definimos el Job como código en `src/vuelos/jobs/definition.py`: tareas, dependencias, parámetros,
   reintentos, timeouts, tags y trigger. `tests/test_job_definition.py` verifica que el DAG no tenga ciclos,
   que cada notebook exista y que se respete el orden de las capas.
2. Corrimos `notebooks/jobs/create_job.py` (widgets: `env`, `source`, `trigger`, `notify_emails`, `run_now`).
   Crea el Job `tpi-vuelos-pipeline-<env>` o lo actualiza si ya existe.
3. Corrida completa desde la UI del Job (*Run now*).
4. Demo de repair run:
   - *Run now with different parameters* con `fail_at=silver_flights`: falla esa tarea y se saltean las
     que dependen de ella.
   - *Repair run* con `fail_at` vacío: re-ejecuta solo lo que faltó, con el mismo `batch_id`.

**Por qué**
- La definición en el repo es la única fuente de verdad: versionada, revisada en commits y testeada.
  Volver a correr el notebook deja el Job igual a la definición.
- Las tareas de capas distintas dependen entre sí, pero las independientes corren en paralelo
  (feriados en paralelo con los CSV y el clima).
- Los reintentos son más largos en las APIs externas. Como el clima tiene caché, reintentar solo pide lo
  que falta.
- `max_concurrent_runs = 1`: dos corridas a la vez escribirían las mismas tablas.
- El trigger se crea pausado para no generar costo sin querer.

**Paso manual previo (solo para `source=git`):** vincular la cuenta de GitHub en *Settings → Linked accounts*.
Sin esa vinculación, usar `source=workspace`, que toma el Git folder tal como está.


### 8.1 Parámetros: para qué sirve cada uno

Los parámetros del Job llegan a todas las tareas. Si un parámetro queda vacío, se usa el valor de
`conf/settings.toml` para el entorno elegido.

| Parámetro | Default | Qué hace | Por qué |
|---|---|---|---|
| `env` | `dev` | Elige la sección `[dev]` o `[prod]` de `settings.toml`: catálogo, umbrales de calidad, lectores de gold. | El mismo código corre en otro entorno sin modificarlo. |
| `catalog` | el del `env` | Cambia el catálogo para una sola corrida. | Probar en un catálogo de pruebas sin tocar el bueno. |
| `start_date` / `end_date` | todo 2015 | Rango de fechas que **se procesa y se reemplaza** (ver abajo). | Reprocesar un tramo sin duplicar filas ni tocar el resto. |
| `batch_id` | `{{job.run_id}}` (parámetro de cada tarea) | Identificador de la corrida. Se guarda en `silver.dq_results`, `bronze.ingest_log` y el linaje de bronze. | Saber qué corrida cargó cada dato y qué controles pasó. Un *repair run* conserva el mismo id. Una corrida manual genera `manual-xxxx`. |
| `unit` | fijo por tarea | Qué parte construye el notebook. Silver: `flights`, `weather`, `holidays`. Gold: `star`, `ml`. | Un notebook por capa y una tarea por parte: si falla una, se reintenta o se repara solo esa. |
| `gold_readers` | el de `settings.toml` | A quién se le da lectura sobre gold, separado por comas. Lo usa `gold_star`. | Hoy es el service principal; se puede sumar a la cátedra. |
| `top_n_airports` / `force_refresh` | 50 / `false` | Cuántos aeropuertos se piden a Open-Meteo y si se ignora la caché. | Solo para el clima en bronze; no afectan silver ni gold. |
| `fail_at` / `task_name` | vacío / `{{task.name}}` | La tarea cuyo nombre coincide con `fail_at` falla antes de escribir. | Demo del *repair run*. |

**Cómo usa el rango cada tabla**

| Tablas | Con `start_date` / `end_date` |
|---|---|
| `silver.flights`, `silver.weather_hourly`, `gold.fact_flights`, `gold.ml_flight_delay_training` | Se leen solo esas fechas y se reemplaza solo ese tramo (`replaceWhere`). |
| Tablas chicas: aerolíneas, aeropuertos, mapa de códigos, feriados, dimensiones, contabilidad de ML | Se reconstruyen completas siempre: son baratas y así quedan coherentes. |
| Controles de calidad | Se calculan sobre el rango. Por ejemplo, el control de horas de clima espera días × 24. |
| Historial de ML (28 días) | Se calcula con todo silver aunque el rango sea corto. Así el 1 de marzo tiene el historial de febrero. |

Ejemplo: si llega una corrección de marzo, se corre el Job con `start_date=2015-03-01` y
`end_date=2015-03-31`. Se reprocesa solo marzo, sin duplicar filas y sin tocar el resto del año.

---

## 9. Orden de ejecución manual (sin Job)

Sirve para depurar una tarea suelta.

| # | Notebook | Parámetros | Resultado |
|---|---|---|---|
| 1 | `notebooks/run_tests.py` | `env=dev` | tests de lógica y de Spark en verde |
| 2 | `notebooks/bronze/01_ingest_files.py` | — | `bronze.airlines`, `airports`, `flights` y tablas de auditoría |
| 3 | `notebooks/bronze/03_ingest_holidays.py` | — | `bronze.holidays_raw` |
| 4 | `notebooks/bronze/02_ingest_weather.py` | — | `bronze.weather_hourly_raw` (necesita el paso 2) |
| 5 | `notebooks/silver/build_silver.py` | `unit=flights` | `silver.airlines`, `airports`, `airport_code_map`, `flights` |
| 6 | `notebooks/silver/build_silver.py` | `unit=weather` y `unit=holidays` | `silver.weather_hourly` y `silver.holidays` |
| 7 | `notebooks/gold/build_gold.py` | `unit=star` | modelo estrella y grants a `gold_readers` |
| 8 | `notebooks/gold/build_gold.py` | `unit=ml` | `gold.ml_flight_delay_training`, `ml_row_accounting` y diccionario |
| 9 | `notebooks/gold/analytics_queries.py` | — | las tres consultas de la consigna |
