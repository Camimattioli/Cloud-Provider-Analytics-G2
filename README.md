# Cloud Provider Analytics G2

Pipeline de datos end-to-end para un proveedor cloud a partir de siete fuentes CSV (`customers_orgs`, `billing_monthly`, `resources`, `users`, `support_tickets`, `marketing_touches`, `nps_surveys`) y 120 archivos JSONL de eventos de uso (`43.200` eventos).

El flujo implementado conecta `Landing (data/raw/)` → `Structured Streaming y Batch en PySpark` → `Bronze Parquet (+ Quarantine)` → `Silver Parquet` → `Gold Parquet (+ CSV)` → `Serving en Apache Cassandra / DataStax AstraDB`.

## Estructura del repositorio

| Carpeta / archivo | Propósito |
| --- | --- |
| `README.md` | Quickstart, requisitos, estructura, ejecución completa, reinicio y pruebas. |
| `DECISIONS.md` | Decisiones técnicas de las entregas 1, 2 y cierre del MVP final (con alternativas descartadas). |
| `config/pipeline_config.json` | Rutas relativas, parámetros de Spark, reglas de calidad, perfiles de watermark y tablas de AstraDB. Sin credenciales. |
| `docs/` | Diseño arquitectónico, diccionario de datos (`DICCIONARIO_DE_DATOS.md`), perfilado JSONL, limpieza de recursos, matriz requisito-componente, gobierno y riesgos. |
| `data/raw/` | Capa Landing inmutable (7 CSV y 120 JSONL). No se modifica. |
| `data/clean/` | Salida de los notebooks de limpieza de los 7 CSV, conservando `org_` y `res_`. |
| `data/datalake/` | Capas físicas en Parquet (`bronze/`, `silver/`, `gold/` y `checkpoints/`) generadas por `src/pyspark_etl.py`. |
| `data/gold/` | Exportación CSV ordenada de los marts Gold generados por PySpark (`finops_org_service_daily`, `top_services_14d_by_org`, `tickets_by_org_date`, `revenue_by_org_month`, `product_genai_adoption_daily`, `cost_anomalies_by_org`). |
| `data/quarantine/` | Registros rechazados con motivo (216 costos negativos, encuesta NPS vacía) y auditorías de CSAT, logins y NPS. |
| `notebooks/` | Notebooks ejecutables de limpieza, perfilado de eventos y ejecución real en PySpark (`pipeline_streaming_pyspark.ipynb` y `pipeline_batch_pyspark.ipynb`). |
| `src/` | Pipeline real en PySpark (`pyspark_etl.py`, `schemas.py`, `spark_session.py`), carga y consultas reales en AstraDB (`serving_cassandra.py`), reglas de calidad (`quality_rules.py`) y utilidades determinísticas de verificación sin JVM (`batch_pipeline.py`, `streaming_pipeline.py`). |
| `infra/cassandra_schema.cql` | Creación del keyspace `cloud_analytics` y las 6 tablas query-first para Q1–Q5 obligatorias y alertas Q6. |
| `tests/` | Suite de pruebas automáticas de reglas de calidad, esquemas, Parquet reales en PySpark e integridad de Cassandra/AstraDB. |
| `evidence/` | Salidas reales de ejecución en JSON (`spark_execution_resumen.json`, `spark_streaming_resumen.json`, `serving_cassandra_resumen.json`, perfilado, integridad referencial y MapReduce). |

El detalle de fuentes, granos y columnas por capa está en [docs/DICCIONARIO_DE_DATOS.md](docs/DICCIONARIO_DE_DATOS.md) y [data/README.md](data/README.md).

## Requisitos y versiones probadas

- **Python:** 3.10+ (probado en Python `3.12.10`)
- **Java (para PySpark):** OpenJDK 17 (`JAVA_HOME` configurado; en Windows también `HADOOP_HOME` con `winutils.exe` y `hadoop.dll`)
- **Librerías Python:**

```bash
python -m pip install pyspark==3.5.5 pandas pyarrow cassandra-driver pyasyncore jupyter
```

> Nota: `pyasyncore` es necesario únicamente en Python 3.12+ para `cassandra-driver`. En Google Colab Java viene preinstalado y alcanza con instalar `pyspark` y `cassandra-driver`.

## Quickstart (ejecución completa desde un entorno limpio)

Todos los comandos se corren desde la raíz del repositorio:

```bash
cd Cloud-Provider-Analytics-G2
```

### 1. Ejecutar el pipeline real en PySpark (Batch + Structured Streaming)

Este comando limpia `data/datalake/` (sin tocar `data/raw/`), corre Structured Streaming real sobre los 120 JSONL hacia `bronze/usage_events` + `quarantine/` (comparando watermarks de `1 hour`, `1368 hours` y `1440 hours` y probando idempotencia por checkpoint), ingesta los 7 CSV a `bronze/` en Parquet, construye `silver/` con MAD temporal sin fuga al futuro y escribe los 6 marts de `gold/`:

```bash
python -m src.pyspark_etl --reset
```

Salidas generadas:
- Parquet en `data/datalake/bronze/`, `data/datalake/silver/`, `data/datalake/gold/` y checkpoints en `data/datalake/checkpoints/`.
- CSV de referencia en `data/gold/`.
- Evidencias reales de Spark en `evidence/spark_streaming_resumen.json` y `evidence/spark_execution_resumen.json` (incluye planes físicos `explain(mode="formatted")`, conteos, archivos y tamaños Parquet).

### 2. Cargar las 6 tablas y ejecutar Q1–Q6 en vivo sobre DataStax AstraDB

Definir las credenciales por variables de entorno (nunca guardar el token ni el `.zip` dentro del repositorio):

**PowerShell (Windows):**
```powershell
$env:ASTRA_TOKEN = "AstraCS:TU_TOKEN"
$env:ASTRA_SCB_PATH = "C:\ruta\fuera\del\repo\secure-connect-cloud-provider-analytics.zip"
python -m src.serving_cassandra
```

**Bash (Linux / Mac / Colab):**
```bash
export ASTRA_TOKEN="AstraCS:TU_TOKEN"
export ASTRA_SCB_PATH="/ruta/fuera/del/repo/secure-connect-cloud-provider-analytics.zip"
python -m src.serving_cassandra
```

El script aplica `infra/cassandra_schema.cql`, ejecuta **dos cargas completas consecutivas** contando las filas reales en el cluster para demostrar idempotencia (`cluster_rows_after_pass1 == cluster_rows_after_pass2`), corre las 5 consultas obligatorias (`Q1`–`Q5`) más alertas (`Q6`) directo sobre AstraDB y guarda los resultados reales en `evidence/serving_cassandra_resumen.json`.

### 3. Mecanismo de limpieza y reinicio

Para borrar todas las capas derivadas (`data/datalake/` y carpetas `*_parquet` de `data/quarantine/`) y volver a correr desde cero sobre `data/raw/` inmutable:

```bash
python -m src.pyspark_etl --reset
```

### 4. Pruebas automáticas

```bash
python -m unittest discover -s tests -v
```

Si `JAVA_HOME` está configurado, la suite además abre una sesión real de Spark y verifica conteos y totales directamente leyendo los Parquet de Bronze y Gold. Si `ASTRA_TOKEN` y `ASTRA_SCB_PATH` están definidos, valida también la idempotencia real en el cluster y que `Q1`–`Q6` devuelvan filas desde AstraDB.

## Notebooks (`notebooks/`)

| Notebook | Qué ejecuta | Salida principal |
| --- | --- | --- |
| `notebooks/pipeline_streaming_pyspark.ipynb` | `src.pyspark_etl.run_pyspark_streaming_comparison` (Spark Structured Streaming real) | `data/datalake/bronze/usage_events/`, `evidence/spark_streaming_resumen.json` |
| `notebooks/pipeline_batch_pyspark.ipynb` | `run_pyspark_bronze_batch`, `run_pyspark_silver`, `run_pyspark_gold` (PySpark real) | `data/datalake/{bronze,silver,gold}/`, `data/gold/*.csv` |
| `notebooks/perfilado_usage_events_jsonl.ipynb` | Perfilado de los 120 JSONL (`v1/v2`, tipos ambiguos, nulos, desorden de 60 días) | `evidence/perfilado_usage_events_resumen.json` |
| `notebooks/limpieza_billing_monthly.ipynb` | Limpieza y normalización a USD de facturas | `data/clean/billing_monthly_limpio.csv` |
| `notebooks/limpieza_customers_orgs.ipynb` | Limpieza de organizaciones y control de NPS | `data/clean/customers_orgs_limpio.csv` |
| `notebooks/LimpiezaResources.ipynb` | Limpieza de recursos conservando `res_` y `org_` | `data/clean/resources_limpio.csv`, `evidence/integridad_referencial_resumen.json` |
| `notebooks/limpieza_support_ticketsCSV_TP.ipynb` | Limpieza de tickets y depuración de CSAT | `data/clean/support_tickets_clean.csv` |
| `notebooks/user_limpieza.ipynb` | Limpieza de usuarios y auditoría de logins | `data/clean/users_limpio.csv` |
| `notebooks/Limpieza_análisis_Marketing_touches_csv_y_nps_surveys_csv.ipynb` | Limpieza de marketing y encuestas NPS | `data/clean/marketing_touches_limpio.csv`, `data/clean/nps_surveys_clean.csv` |

## Solución de problemas y notas

- **Hostname de Windows con tildes o espacios:** `src/spark_session.py` fija `spark.driver.host = 127.0.0.1` y `spark.driver.bindAddress = 127.0.0.1` para evitar errores de URI al iniciar `SparkContext`.
- **AstraDB en plan gratuito pausada (HTTP 401):** si la base pasa varios días sin uso entra en modo *Hibernated*; desde la consola web de AstraDB hay que pulsar **Resume** antes de correr `python -m src.serving_cassandra`.
- **Diferencia entre `src/pyspark_etl.py` y `src/streaming_pipeline.py`:** `src/pyspark_etl.py` es el pipeline productivo real en Apache Spark (Batch y Structured Streaming). Los módulos `src/streaming_pipeline.py` y `src/batch_pipeline.py` son utilidades determinísticas en Python estándar usadas para pruebas rápidas sin JVM y contraste de métricas.
