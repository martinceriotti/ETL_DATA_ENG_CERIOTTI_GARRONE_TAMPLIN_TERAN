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
6. Ejecutar el Job (pendiente de definir).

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

_Resto a documentar a medida que avanzamos (grano, claves, categorización de clima, particiones ML, cómputo, trigger…)._

## Atribución

- Zippenfenig, P. (2023). *Open-Meteo.com Weather API*. Datos ERA5 del Copernicus Climate Change Service.
- 2015 Flight Delays and Cancellations (Kaggle, CC0).
