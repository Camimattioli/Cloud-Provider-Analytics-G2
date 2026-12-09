**INSTITUTO SUPERIOR TECNOLÓGICO EMPRESARIAL ARGENTINO (ISTEA)**
MINERÍA DE DATOS II - 2C 2026
Proyecto Integrador Obligatorio: Cloud Provider Analytics

# Gobierno del dato, linaje, seguridad y controles de calidad

Este documento reúne la matriz de gobierno (responsables, clasificación, acceso, retención y monitoreo), el linaje de las ocho fuentes a través de las capas del Data Lake hasta Cassandra, el criterio sobre datos personales (PII) y los controles de calidad aplicados en el código.

## 1. Matriz de gobierno por activo de datos

| Activo | Ubicación en el repo | Propietario (Data Owner) | Responsable técnico (Data Steward) | Sensibilidad | Acceso | Retención | Control y evidencia |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `usage_events_stream` (120 JSONL, 43.200 eventos) | `data/raw/usage_events_stream/` → `data/datalake/bronze/usage_events` → `data/datalake/silver/usage_events` (`year=YYYY/month=MM`) | FinOps y Plataforma | Rol de ingesta streaming | Interno operativo (sin PII) | Lectura por Spark Structured Streaming; `raw/` inmutable | Landing: permanente; Bronze: 1 año; Silver: 2 años | 1.309 `value` en texto casteados con fallback; 216 costos < 0,0 USD (incluidos 5 entre −0,01 y 0,0 USD por política FinOps estricta) a `data/quarantine/usage_events_stream_parquet`; 2.069 `unit` imputados según `metric` (`evidence/spark_streaming_resumen.json`) |
| `customers_orgs` (80 clientes) | `data/raw/customers_orgs.csv` → `data/clean/customers_orgs_limpio.csv` | Comercial / Customer Success | Rol de ingesta batch | Confidencial comercial (plan y estado del cliente) | FinOps, Soporte y Producto | Mientras la cuenta esté activa + 5 años | 0 `org_id` repetidos; el único `nps_score` de 101 pasa a nulo y se anota en `data/quarantine/customers_orgs_nps_audit.csv` |
| `resources` (400 recursos) | `data/raw/resources.csv` → `data/clean/resources_limpio.csv` | Infraestructura Cloud | Rol de ingesta batch | Interno (incluye etiqueta `pii` del recurso) | FinOps e Ingeniería | Snapshot activo + histórico por 2 años | Conserva prefijos `res_` y `org_`; 0 nulos tras abrir `tags_json`; 100 % de cruce con eventos (`evidence/integridad_referencial_resumen.json`) |
| `billing_monthly` (240 facturas) | `data/raw/billing_monthly.csv` → `data/clean/billing_monthly_limpio.csv` | Finanzas / FinOps | Rol de ingesta batch | Confidencial financiero | FinOps y Finanzas | 5 a 10 años (contable) | 137 créditos vacíos en 0; conversión a USD con `exchange_rate_to_usd`; 13 subtotales negativos marcados como notas de crédito |
| `users` (800 usuarios) | `data/raw/users.csv` → `data/clean/users_limpio.csv` | Seguridad / Producto | Rol de calidad y Silver | **PII directo** (`email` del usuario) | Restringido; el `email` no pasa a Gold ni a Cassandra | Mientras el usuario esté activo (baja a los 180 días) | 0 mails repetidos; 232 casos con `last_login < created_at` anulados y anotados en `data/quarantine/users_login_audit.csv` |
| `support_tickets` (1.000 tickets) | `data/raw/support_tickets.csv` → `data/clean/support_tickets_clean.csv` | Soporte Técnico | Rol de calidad y Silver | Interno operativo | Soporte y Customer Success | 2 años en Silver, 3 años en Gold | 40 CSAT fuera de 1 a 5 y 163 CSAT de tickets abiertos pasan a nulo (203 filas en `data/quarantine/support_tickets_csat_audit.csv`) |
| `marketing_touches` (1.500) y `nps_surveys` (92) | `data/raw/` → `data/clean/` | Marketing y Producto | Rol de ingesta batch | Interno comercial | Marketing y Producto | 2 años | En NPS no se repite `(org_id, survey_date)`; la única fila vacía (`org_064` del `2025-07-09`) va a `data/quarantine/nps_surveys_quarantine.csv` |
| Marts de Gold y tablas de Cassandra | `data/datalake/gold/`, `data/gold/*.csv` y keyspace `cloud_analytics` (6 tablas) | FinOps, Soporte y Producto | Rol de Gold y Serving | Interno analítico (sin PII) | Tableros y consultas CQL Q1–Q6 por rol | Gold: 2 años; Cassandra: ventana operativa de 90 a 180 días | Idempotencia probada en 2 corridas reales de Spark y 2 cargas reales en AstraDB; particiones de Cassandra con máximo de 147 filas (`evidence/serving_cassandra_resumen.json`) |

## 2. Linaje de punta a punta

El recorrido de cada fuente desde que entra a `data/raw/` hasta los marts de `data/datalake/gold/` (`data/gold/`) y las seis tablas de Cassandra (`infra/cassandra_schema.cql`) es el siguiente:

1. **`usage_events_stream/*.jsonl` (43.200 eventos)**
   - En Bronze (`data/datalake/bronze/usage_events`) entra por **Spark Structured Streaming** (`maxFilesPerTrigger = 10`, `withWatermark("event_ts", "1440 hours")`, `dropDuplicatesWithinWatermark(["event_id"])`) usando `usage_events_raw` para castear los 1.309 `value` en texto con fallback controlado y separar los 216 costos negativos (< 0,0 USD) a `data/quarantine/usage_events_stream_parquet`.
   - En Silver (`data/datalake/silver/usage_events`) completa `unit` desde `metric` en los 2.069 vacíos, cruza por `org_id` con `customers_orgs` y por `resource_id` con `resources` con `F.broadcast()`, y calcula picos de costo con **MAD temporal sin fuga al futuro** (`hist.usage_date < curr.usage_date`, 197 spikes) comparado contra MAD global (191) y Z-Score (153).
   - En Gold alimenta `finops_org_service_daily` (11.050 filas), `top_services_14d_by_org` (262 filas), `product_genai_adoption_daily` (4.580 filas) y `cost_anomalies_by_org` (204 filas).
   - En Cassandra alimenta `finops_cost_by_org_day` (Q1), `top_services_14d_by_org` (Q2), `product_genai_tokens_by_org_day` (Q5) y `cost_anomalies_by_org` (Q6).
2. **`customers_orgs.csv` (80 organizaciones) y `resources.csv` (400 recursos)**
   - Se persisten en Bronze y Silver Parquet conservando los prefijos `org_` y `res_` y enriquecen los eventos, facturas y tickets con `org_name`, `plan`, `lifecycle_stage`, `costcenter` y `team`.
3. **`billing_monthly.csv` (240 facturas)**
   - Se persiste en Bronze y Silver Parquet convirtiendo todos los montos a USD con `exchange_rate_to_usd` y alimenta `revenue_by_org_month` (240 filas) en Gold y la tabla `revenue_by_org_month` (Q4) en Cassandra.
4. **`support_tickets.csv` (1.000 tickets)**
   - Se persiste en Bronze y Silver Parquet (particionado por `year/month`, dejando solo los 543 CSAT válidos de tickets cerrados) y alimenta `tickets_by_org_date` (984 filas) en Gold y `tickets_sla_by_org_day` (Q3) en Cassandra.
5. **`users.csv` (800 usuarios)**
   - Se persiste en Bronze y Silver Parquet. Para no exponer datos personales en las capas de consulta, a Gold y a Cassandra solo pasa la cantidad de usuarios activos por organización (`active_users_count` en `product_genai_tokens_by_org_day`).

## 3. Datos personales (PII) y manejo de credenciales

- **`users.email`:** es el único dato personal directo del dataset. Queda en `data/clean/users_limpio.csv` para validar que no haya usuarios duplicados, pero no se incluye en ningún archivo de `data/gold/` ni en las tablas de Cassandra.
- **Etiqueta `pii` en `resources`:** al abrir `tags_json` en `resources_limpio.csv` se conserva la columna booleana `pii`, que sirve para auditar qué recursos productivos guardan información sensible y verificar si tienen `backup = True`.
- **Credenciales fuera del repositorio:** no hay tokens de GitHub ni claves de AstraDB en el código ni en los notebooks. `src/serving_cassandra.py` lee `ASTRA_TOKEN` y `ASTRA_SCB_PATH` desde las variables de entorno del sistema, y `.gitignore` excluye `.env`, `*.pem` y `credentials.json`.

## 4. Reproceso e idempotencia

- **En Batch (`src/batch_pipeline.py` y `src/pyspark_etl.py`):** la escritura en Gold y en Parquet por partición (`year`, `month`) pisa el resultado del período reprocesado sin duplicar filas. El script verifica que correr dos pasadas seguidas da exactamente las mismas 11.050 filas diarias y el mismo costo total (`148.351,6009 USD`, diferencia `0.0`).
- **En Streaming (`src/streaming_pipeline.py`):** cada consulta guarda sus lotes procesados en `data/datalake/checkpoints/` (`offsets/` y `commits/`) y deduplica por `event_id` dentro del watermark. Si el proceso se vuelve a lanzar sobre el mismo checkpoint, salta los 12 lotes ya confirmados.
- **En Cassandra (`src/serving_cassandra.py`):** las tablas tienen claves primarias naturales (`((org_id, year_month), usage_date, service)`, etc.), por lo que volver a insertar el mismo lote actualiza la fila en su lugar (*upsert*) sin generar duplicados.
