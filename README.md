# TPI Data Engineering – Vuelos domésticos EE.UU. 2015

Pipeline Medallion en **Azure Databricks** que integra vuelos (Kaggle) y clima horario (Open-Meteo)
y publica dos productos Gold: un **modelo estrella** para analítica de puntualidad y una
**tabla de entrenamiento ML** (`ml_flight_delay_training`) para predecir retrasos ≥ 15 min.

Integrantes: Ceriotti · Garrone · Tamplin · Terán

> Consigna completa: [`docs/TPI - Consigna - Vuelos.pdf`](docs/TPI%20-%20Consigna%20-%20Vuelos.pdf) ·
> Paso a paso de la puesta en marcha (qué hicimos y por qué): [`docs/runbook.md`](docs/runbook.md)

## Arquitectura

```
Kaggle CSV ──► Volume rawdata ─┐
Open-Meteo API ────────────────┼─► bronze ──► silver ──► gold
Nager.Date API (opcional) ─────┘   (raw +      (tipado,    ├─ fact_flights + dims
                                    linaje)     DQ)        └─ ml_flight_delay_training
```

Un catálogo de Unity Catalog por entorno, con un esquema por capa: `bronze`, `silver`, `gold`.
Orquestado con un Lakeflow Job que ejecuta el código de este repositorio (Git folder).

## Estructura

| Carpeta | Contenido |
|---|---|
| `src/vuelos/` | Paquete Python con toda la lógica (por capa: `common`, `bronze`, `silver`, `gold`) |
| `notebooks/` | Puntos de entrada delgados que usan las tareas del Job |
| `conf/settings.toml` | Configuración por entorno (catálogo, rango de fechas, top N aeropuertos…) |
| `tests/` | Pruebas `pytest` de la lógica de transformación |
| `docs/` | Consigna, runbook, decisiones y notas |
| `scripts/` | Cliente externo de gold (`query_gold.py`) |
| `tableros/` | Tablero Power BI (PBIP) sobre gold en DirectQuery |

## Configuración

Los valores por defecto están en `conf/settings.toml` (`[default]` + `[dev]`/`[prod]`).
Los parámetros del Job (`env`, `catalog`, `start_date`, `end_date`, …) los pisan en cada corrida.
**No hay secretos en el repo**: credenciales en Databricks Secrets.

## Desarrollo

```bash
pip install -e ".[dev]"
pytest
```

Localmente sólo corren los tests sin Spark. Los tests marcados `spark` se ejecutan en Databricks
con `notebooks/run_tests.py`.

## Despliegue y ejecución

1. Git folder del repo en el workspace (ya creado).
2. Subir los CSV de Kaggle al Volume `/Volumes/<catalog>/bronze/rawdata/` (`airlines.csv`, `airports.csv`, `flights.csv`).
3. Correr `notebooks/00_smoke_test.py` para validar import del paquete y acceso al catálogo.
4. Correr `notebooks/run_tests.py` (incluye los tests de Spark).
5. Correr `notebooks/bronze/01_ingest_files.py` → `bronze.airlines`, `bronze.airports`, `bronze.flights`,
   `bronze.ingest_rejects`, `bronze.ingest_log`.
6. Correr `notebooks/bronze/02_ingest_weather.py` → `bronze.weather_hourly_raw` (requiere el paso 5).
7. (Opcional) Correr `notebooks/bronze/03_ingest_holidays.py` → `bronze.holidays_raw`.
8. Correr `notebooks/silver/build_silver.py` con `unit` = `flights`, luego `weather` y `holidays`
   (estas dos pueden ir en paralelo). Controles en `silver.dq_results`.
9. Correr `notebooks/gold/build_gold.py` con `unit=star` y luego `unit=ml`.
10. Correr `notebooks/gold/analytics_queries.py` → las tres consultas de la consigna.
11. Crear el Job con `notebooks/jobs/create_job.py` y ejecutarlo (ver [Orquestación](#orquestación-lakeflow-job)).

## Orquestación (Lakeflow Job)

El Job está definido como código en `src/vuelos/jobs/definition.py` (testeado en `tests/test_job_definition.py`)
y se crea o actualiza corriendo `notebooks/jobs/create_job.py`: si ya existe un Job con el mismo nombre lo
reemplaza, así la definición del repo es la única fuente de verdad.

```
tests ─┬─ bronze_files ─┬─ bronze_weather ──┐
       │                └─ silver_flights ──┼─ silver_weather ─┐
       └─ bronze_holidays ─ silver_holidays ─────────────────┴─ gold_star ─┬─ gold_ml
                                                                            └─ analytics_queries
```

| Requisito | Cómo |
|---|---|
| Parametrizado | Parámetros del Job `env`, `catalog`, `start_date`, `end_date`, `top_n_airports`, `force_refresh`, `gold_readers`, `fail_at` (vacío = valor de `conf/settings.toml`). `batch_id = {{job.run_id}}` en todas las tareas. |
| Re-ejecutable sin duplicar | Overwrite / `replaceWhere` por rango en cada capa; caché del clima por aeropuerto y rango. |
| Reintentos | Por tarea, con espera; más reintentos y espera más larga en las APIs (clima 3 × 5 min). Los tests no se reintentan. |
| Repair run | Correr con `fail_at=silver_flights` (o cualquier tarea): falla antes de escribir. *Repair run* con `fail_at` vacío re-ejecuta sólo esa tarea y las siguientes, con el mismo `batch_id`. |
| Tags | `proyecto`, `grupo`, `entorno`, `arquitectura`. |
| Trigger | Programado todos los días 6:00 (Buenos Aires) o *file arrival* sobre el Volume `rawdata`; se crea **pausado** para no gastar. En producción usaríamos *file arrival*: el pipeline procesa archivos que llegan al Volume, y un horario fijo correría sin datos nuevos o haría esperar a los que llegan después. |
| Cómputo | Serverless de jobs (sin bloque de cluster): arranca en segundos, se cobra sólo mientras corre y no queda nada encendido. |
| Otros | `max_concurrent_runs = 1` con cola, timeouts por tarea, alerta por duración y mail ante fallas (no ante corridas canceladas a mano). |

Fuente del código: `source=git` hace checkout de `main` en cada corrida (requiere la cuenta de GitHub vinculada
en *Settings → Linked accounts*); `source=workspace` usa el Git folder tal como está.

## Acceso externo a gold (service principal)

Gold se lee desde fuera de Databricks a través de un **SQL Warehouse** con un **service principal**
(OAuth máquina a máquina) que sólo tiene lectura sobre `gold`: no puede ver bronze ni silver, ni
modificar nada. Cada integrante usa su propio secreto OAuth del mismo service principal, así un secreto
filtrado se revoca sin afectar al resto.

**Configuración en Databricks (una vez, la hace un admin del workspace):**

1. *Settings → Workspace admin → Identity and access → Service principals → Add → Add new*:
   `sp-vuelos-lectura`. Copiar su **Application ID**.
2. En el service principal, *Configurations*: habilitar **Databricks SQL access**.
3. *Secrets → Generate secret*, con scope **`sql:read:restricted-query`** (sólo consultas SQL de lectura; no
   todas las APIs; **para Power BI hace falta el scope `sql` completo**) y vencimiento acotado al cuatrimestre: uno por integrante (se ve una sola vez; pasarlo por un canal seguro,
   nunca por el repo ni por chat).
4. *SQL Warehouses → (warehouse serverless 2X-Small, auto-stop 10 min) → Permissions*: el service
   principal con **Can use**. En *Connection details* están el hostname y el HTTP path.
5. Permisos de Unity Catalog: correr `notebooks/gold/build_gold.py` (`unit=star`) con
   `gold_readers = <Application ID>` (admite varios separados por coma, p. ej. también la cátedra), o a mano:
   ```sql
   GRANT USE CATALOG ON CATALOG grupo_3_flights TO `<Application ID>`;
   GRANT USE SCHEMA, SELECT ON SCHEMA grupo_3_flights.gold TO `<Application ID>`;
   ```

**Uso (cada integrante):**

```bash
pip install -e ".[client]"
cp .env.example .env        # completar hostname, HTTP path, client id y su secreto
python scripts/query_gold.py                      # las 3 consultas de la consigna
python scripts/query_gold.py --query 3 --csv-dir out
python scripts/query_gold.py --sql "SELECT * FROM grupo_3_flights.gold.dim_airline"
```

Para comprobar el mínimo privilegio: `--sql "SELECT * FROM grupo_3_flights.silver.flights LIMIT 1"`
debe fallar por permisos. El mismo hostname/HTTP path y credenciales sirven para Power BI o DBeaver
(JDBC/ODBC con OAuth M2M).

## Decisiones

### Bronze · CSV de Kaggle

- **Full load con overwrite.** La fuente es estática (3 archivos de 2015): reemplazar las tablas en cada
  corrida es idempotente por construcción y simplifica el repair run. En producción, con archivos que
  llegan periódicamente, usaríamos Auto Loader (incremental con checkpoint).
- **Todas las columnas como STRING**, con esquema explícito (sin `inferSchema`, que recorrería 565 MB).
  Bronze es la copia fiel; los tipos se aplican en silver. Así se preservan rarezas de la fuente, como
  los códigos numéricos de aeropuerto de octubre en `flights.csv`.
- **Linaje** en cada fila: `_source_file`, `_file_modified_at`, `_ingested_at`, `_batch_id` (run id del Job).
- **Rechazos:** las filas con una cantidad de campos distinta a la esperada van a `bronze.ingest_rejects`
  (línea cruda + motivo); se reemplazan por fuente en cada carga.
- **Log:** `bronze.ingest_log` acumula una fila por archivo y lote, con estado y conteos.
- **Controles que detienen la carga:** archivo ausente o header distinto al esperado → no se escribe la
  tabla (conserva la versión anterior), se registra `FAILED` y la tarea falla al terminar los tres archivos.

### Bronze · Clima (Open-Meteo)

- **Universo:** los `top_n_airports` (50) orígenes con más vuelos en `bronze.flights`. Sólo cuentan
  códigos IATA de 3 letras: los ids numéricos de octubre no se pueden cruzar con `airports.csv` en bronze,
  lo que subcuenta octubre por igual para todos los aeropuertos.
- **Copia fiel:** una fila por aeropuerto y rango pedido con la respuesta JSON tal como llega, la URL del
  request y el linaje. El parseo a filas horarias se hace en silver.
- **Costo:** se estima con la fórmula de la consigna antes de llamar (50 aeropuertos, 2015, 6 variables
  ≈ 780 de 10.000 diarias) y la tarea se corta si supera `max_daily_api_weight`.
- **Ritmo y reintentos:** coordenadas agrupadas de a `weather_batch_size` por llamada; ventana deslizante
  de 60 s para no pasar `max_minute_api_weight` (600); reintentos con espera exponencial (o `Retry-After`)
  ante 429/5xx y errores de red. No se reintenta un 400 ni el 429 por límite diario.
- **Re-ejecución segura y barata:** los aeropuertos ya cargados para el mismo rango no se vuelven a pedir;
  cada grupo se escribe apenas llega. Si una corrida falla a mitad, el repair run sólo pide lo que falta.
  `force_refresh=true` vuelve a descargar.
- **Fallos:** errores de la API → aeropuerto a `ingest_rejects` y la tarea falla. Un aeropuerto sin
  coordenadas queda registrado pero no hace fallar la tarea (es un dato de la fuente, se trata en gold).

### Bronze · Feriados (Nager.Date, bonus)

- Una llamada por año del rango; la respuesta JSON se guarda tal como llega (una fila por año).
  Re-ejecutar reemplaza los años pedidos.
- Se guardan los 16 feriados que devuelve la API para 2015, incluidos los no nacionales
  (`global = false`, p. ej. Lincoln's Birthday o Columbus Day, que no se observan en todos los estados).
  Qué cuenta como feriado para el análisis se decide en silver.
- Mismo cliente HTTP con reintentos que el clima (`vuelos.common.http`) y misma auditoría.

### Silver

- **Tres unidades** (una tarea del Job cada una, mismo notebook con parámetro `unit`): `flights`
  (airlines, airports, airport_code_map, flights), `weather` (weather_hourly) y `holidays`.
- **Re-ejecución:** `flights` y `weather_hourly` reemplazan sólo `[start_date, end_date]` (`replaceWhere`);
  procesar marzo no borra el resto del año. Las tablas chicas se reconstruyen completas.
- **Octubre:** los ids numéricos de 5 dígitos se mapean a IATA en `silver.airport_code_map`. Cada firma de
  vuelo (aerolínea, número, distancia) de octubre que coincide con una de otro mes vota id → IATA por
  origen y destino; gana el más votado si tiene más de la mitad de los votos y ningún otro id reclama ese
  IATA con más votos. `origin_code_status` / `destination_code_status` indican `IATA`, `MAPPED` o
  `UNRESOLVED`, y se conservan los códigos originales.
- **Horarios:** la fuente da horas locales `HHMM`; `scheduled_departure_ts` es `TIMESTAMP_NTZ` (hora local,
  sin zona) y `2400` es 00:00 del día siguiente. El clima también está en hora local, así se unen por
  aeropuerto + hora sin convertir zonas.
- **Clima:** una fila por aeropuerto y hora; si una hora llegó en varias cargas, gana la más reciente.
  `precipitation` y `snowfall` son el acumulado de la hora anterior a `obs_time` (se resuelve en gold).
- **Feriados:** una fila por fecha y nombre (la API repite algunos por condado); `is_nationwide` viene del
  campo `global` de la API.
- **Calidad:** cada control queda en `silver.dq_results` (lote, regla, filas que fallan, tolerancia).
  `error` hace fallar la tarea y frena gold; `warn` sólo se registra. Bloqueantes: claves únicas,
  conciliación de filas con bronze, horario programado válido, aerolínea existente, y aeropuertos
  resueltos y existentes con tolerancia `dq_max_unresolved_ratio` (1 %).

### Gold A · Modelo estrella

- **Grano:** `fact_flights` = un vuelo programado (`flight_id`), incluidos cancelados y desviados.
- **Dimensiones:** `dim_date` (clave natural `yyyymmdd`, feriados nacionales y distancia al feriado),
  `dim_airline`, `dim_airport` (rol origen y destino) y `dim_weather` (combinaciones de categorías).
- **Claves:** sustitutas estables (hash del IATA, misma clave en cada corrida); `date_key` natural.
  Cada dimensión tiene miembro desconocido `-1`: los 519 vuelos con id de octubre sin resolver y los
  vuelos sin clima se vinculan igual (integridad referencial total, controlada en cada corrida).
- **Medidas:** retrasos de salida/llegada, `is_dep_delayed_15` / `is_arr_delayed_15` (nulos si el vuelo no
  salió / no llegó, para que `AVG()` dé la tasa correcta), cancelado, desviado, minutos por causa.
- **Clima:** precipitación por intensidad AMS (sin < 0,1 mm/h; leve < 2,5; moderada ≤ 7,6; fuerte > 7,6),
  viento a 10 m (calmo < 20 km/h; moderado < 40; fuerte ≥ 40) y nieve sí/no. Temperatura y viento de la
  hora de salida; precipitación y nieve de `obs_time` = hora de salida + 1 (acumulado de la hora que
  contiene la salida). Vuelos de orígenes fuera del top 50 → `weather_key = -1` ("Sin dato"): siguen en el
  hecho y cuentan en las consultas 1 y 3; la 2 los excluye.
- **Documentación y acceso:** comentarios de tabla y columna en Unity Catalog; `gold_readers` (parámetro)
  recibe `USE CATALOG`, `USE SCHEMA` y `SELECT` sobre gold.

### Gold B · Tabla de ML

- **Población:** vuelos completados (ni cancelados ni desviados, con llegada informada) con clima en el origen.
  `gold.ml_row_accounting` registra cuántos entran y cuántos se excluyen por cada motivo.
- **Objetivo:** `label_arr_delay_15` = llegada con 15+ min de retraso.
- **Predictoras:** calendario (mes, día, día de semana, fin de semana, feriado, distancia a feriados, horas
  programadas), ruta y programación (aerolínea, origen, destino, distancia, duración programada), clima en
  el origen (valores y categorías) e historial: vuelos y tasa de demora de aerolínea, origen y ruta en los
  `ml_history_days` (28) días **anteriores**, sin incluir el día del vuelo.
- **Sin fuga:** ninguna columna de operación real, estado final o causas es predictora; un control estático
  (`ml_spec.leakage_problems`) corta antes de escribir y se repite como control de calidad.
- **Particiones temporales:** train < `ml_validation_start` (1/9), validation hasta `ml_test_start` (1/11),
  test desde ahí.
- **Nulos y desbalance:** las tasas históricas quedan nulas cuando no hay historia (`has_full_history`
  marca los primeros días del período); no se imputa ni se rebalancea en la tabla: se decide al entrenar
  (la proporción de positivos queda registrada en `dq_results`).
- **Diccionario de datos:** comentario por columna en Unity Catalog (descripción, origen, disponibilidad) y
  la tabla `gold.ml_data_dictionary`, generados desde `vuelos.gold.ml_spec`.

## Atribución

- Zippenfenig, P. (2023). *Open-Meteo.com Weather API*. Datos ERA5 del Copernicus Climate Change Service.
- 2015 Flight Delays and Cancellations (Kaggle, CC0).
