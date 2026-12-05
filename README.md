# TPI Data Engineering – Vuelos domésticos EE.UU. 2015

Pipeline Medallion en **Azure Databricks** que integra vuelos (Kaggle) y clima horario (Open-Meteo)
y publica dos productos Gold: un **modelo estrella** para analítica de puntualidad y una
**tabla de entrenamiento ML** (`ml_flight_delay_training`) para predecir retrasos ≥ 15 min.

Integrantes: Ceriotti · Garrone · Tamplin · Terán

> Consigna completa: [`docs/TPI - Consigna - Vuelos.pdf`](docs/TPI%20-%20Consigna%20-%20Vuelos.pdf)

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
| `docs/` | Consigna, diagramas, decisiones y notas |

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
8. Ejecutar el Job (pendiente de definir).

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

_Resto a documentar a medida que avanzamos (grano, claves, categorización de clima, particiones ML, cómputo, trigger…)._

## Atribución

- Zippenfenig, P. (2023). *Open-Meteo.com Weather API*. Datos ERA5 del Copernicus Climate Change Service.
- 2015 Flight Delays and Cancellations (Kaggle, CC0).
