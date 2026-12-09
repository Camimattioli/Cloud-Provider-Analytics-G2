**INSTITUTO SUPERIOR TECNOLÓGICO EMPRESARIAL ARGENTINO (ISTEA)**
MINERÍA DE DATOS II - 2C 2026
Proyecto Integrador Obligatorio: Cloud Provider Analytics

# Diccionario de datos

Este documento detalla las tablas, granos, columnas, tipos y reglas de transformación a lo largo de las capas Landing (`data/raw/`), Bronze (`data/datalake/bronze/`), Silver (`data/datalake/silver/`), Quarantine (`data/quarantine/`), Gold (`data/datalake/gold/` y `data/gold/`) y Serving en Apache Cassandra / DataStax AstraDB (`infra/cassandra_schema.cql`).

## 1. Capa Landing (`data/raw/`, inmutable)

| Fuente | Formato | Filas | Tamaño | Grano | Observaciones medidas |
| --- | --- | --- | --- | --- | --- |
| `usage_events_stream/*.jsonl` | 120 JSONL | 43.200 | 12,37 MB | 1 evento de consumo (`event_id`) | 60 días (`2025-07-03` a `2025-08-31`). 10.800 v1 y 32.400 v2. 1.309 filas traen `value` como texto, 877 `value` nulos, 2.075 `unit` nulos y 216 costos negativos. |
| `customers_orgs.csv` | CSV | 80 | 8,4 KB | 1 organización (`org_id`) | 11 `nps_score` nulos y 1 valor fuera de rango (`101`). |
| `resources.csv` | CSV | 400 | 49,2 KB | 1 recurso cloud (`resource_id`) | 83 filas sin `tags_json`. Conserva prefijos `res_` y `org_`. |
| `billing_monthly.csv` | CSV | 240 | 14,6 KB | 1 factura por organización y mes (`invoice_id`) | 3 meses (`2025-06` a `2025-08`), monedas USD (160), ARS (51) y EUR (29), 137 `credits` vacíos, 13 subtotales negativos. |
| `users.csv` | CSV | 800 | 76,5 KB | 1 usuario (`user_id`) | Contiene PII directo (`email`). 232 casos con `last_login < created_at`. |
| `support_tickets.csv` | CSV | 1.000 | 95,4 KB | 1 ticket (`ticket_id`) | Rango `2025-05-09` a `2025-08-31`. 40 CSAT fuera de 1..5 y 163 CSAT en tickets abiertos. |
| `marketing_touches.csv` | CSV | 1.500 | 112,3 KB | 1 interacción (`touch_id`) | Rango mayo a agosto de 2025, 0 nulos. |
| `nps_surveys.csv` | CSV | 92 | 4,7 KB | 1 respuesta por `(org_id, survey_date)` | 60 organizaciones respondieron. 1 fila completamente vacía (`org_5lxo6qji` / `2025-06-07`). |

## 2. Capa Bronze (`data/datalake/bronze/`, Parquet)

Todos los datasets se escriben físicamente en Parquet con compresión Snappy, esquema explícito (`src/schemas.py`, sin `inferSchema`) y dos columnas técnicas de auditoría: `_ingest_ts` (`timestamp`) y `_source_file` (`string`).

| Dataset Bronze | Vía de ingesta | Particionamiento | Filas | Regla clave en Bronze |
| --- | --- | --- | --- | --- |
| `bronze/usage_events` | Spark Structured Streaming (`maxFilesPerTrigger = 10`, `trigger(availableNow=True)`) | `year`, `month` | 42.984 | Lee con `usage_events_raw` para castear los 1.309 `value` en texto con fallback controlado (`is_value_cast_fallback`). Aplica `withWatermark("event_ts", "1440 hours")` y `dropDuplicatesWithinWatermark(["event_id"])`. |
| `bronze/customers_orgs` | PySpark Batch | Sin partición (1 archivo) | 80 | Deduplicado por `org_id`. |
| `bronze/resources` | PySpark Batch | Sin partición (1 archivo) | 400 | Deduplicado por `resource_id`, conservando prefijos `res_` y `org_`. |
| `bronze/billing_monthly` | PySpark Batch | Sin partición (1 archivo) | 240 | Deduplicado por `invoice_id`. |
| `bronze/users` | PySpark Batch | Sin partición (1 archivo) | 800 | Deduplicado por `user_id`. |
| `bronze/support_tickets` | PySpark Batch | `year`, `month` (4 archivos) | 1.000 | Deduplicado por `ticket_id`. |
| `bronze/marketing_touches` | PySpark Batch | `year`, `month` (4 archivos) | 1.500 | Deduplicado por `touch_id`. |
| `bronze/nps_surveys` | PySpark Batch | Sin partición (1 archivo) | 92 | Deduplicado por `(org_id, survey_date)`. |

## 3. Capa Quarantine y Auditorías (`data/quarantine/`)

| Artefacto | Filas | Motivo / regla |
| --- | --- | --- |
| `usage_events_stream_parquet` / `usage_events_quarantine.csv` | 216 | `NEGATIVE_COST_INCREMENT`: todo evento con `cost_usd_increment < 0.0 USD` (incluye los 5 casos entre −0,01 y 0,0 USD por política FinOps estricta). 0 registros corruptos. |
| `nps_surveys_parquet` / `nps_surveys_quarantine.csv` | 1 | `EMPTY_SURVEY_SCORE_AND_COMMENT`: encuesta sin puntaje ni comentario. |
| `support_tickets_csat_audit_parquet` / `support_tickets_csat_audit.csv` | 203 | 40 `CSAT_OUT_OF_RANGE` (fuera de 1..5) + 163 `CSAT_ON_UNRESOLVED_TICKET` (ticket abierto). |
| `users_login_audit_parquet` / `users_login_audit.csv` | 232 | `LAST_LOGIN_BEFORE_CREATED_AT`: `last_login` anterior a `created_at` anulado en Silver. |
| `customers_orgs_nps_audit_parquet` / `customers_orgs_nps_audit.csv` | 1 | `NPS_OUT_OF_RANGE_100`: único `nps_score = 101` anulado en Silver. |

## 4. Capa Silver (`data/datalake/silver/`, Parquet)

`silver/usage_events` (42.984 filas en 2 archivos Parquet, `year=2025/month=7` y `month=8`, ordenados internamente por `service, org_id`) une los eventos válidos con `customers_orgs` y `resources` mediante `F.broadcast()` (100 % de cruce). Columnas principales agregadas en Silver:

| Columna | Tipo | Descripción |
| --- | --- | --- |
| `usage_date` / `year_month` | `date` / `string` | Fecha del evento en UTC (`YYYY-MM-DD`) y período (`YYYY-MM`). |
| `unit` / `is_unit_imputed` | `string` / `boolean` | Imputa los 2.069 vacíos en eventos válidos según `metric` (`cpu_hours` → `hours`, `requests` → `count`, `storage_gb_hours` → `gb_hours`). |
| `value` / `is_value_null` / `is_value_cast_fallback` | `double` / `boolean` / `boolean` | Conserva los 873 vacíos en `NULL` sin inventar consumo y registra si el casteo desde texto falló. |
| `carbon_kg` / `genai_tokens` | `double` / `long` | Nulos en `schema_version = 1`; completos en `v2` (`genai_tokens` solo en `service = 'genai'`). |
| `temporal_mad_zscore` / `is_temporal_mad_spike` / `is_temporal_warmup` | `double` / `boolean` / `boolean` | Modified Z-Score por `(service, metric)` calculado solo con historia de días anteriores (`hist.usage_date < curr.usage_date`, mínimo 30 eventos previos; umbral > 3,5 → 197 spikes, 904 eventos en warm-up). |
| `mad_modified_zscore` / `is_mad_spike` / `classic_zscore` / `is_zscore_spike` | `double` / `boolean` | Métricas de comparación global (MAD global > 3,5 → 191 spikes; Z-Score > 3,0 → 153 spikes). |
| `org_name`, `plan`, `industry`, `lifecycle_stage`, `env`, `costcenter`, `team`, `pii`, `backup` | `string` / `boolean` | Atributos de enriquecimiento desde `customers_orgs` y `resources`. No se incorpora `users.email`. |

## 5. Capa Gold (`data/datalake/gold/` y `data/gold/`) y correspondencia con la consigna

| Mart de referencia (Consigna 7.3) | Nombre en el repositorio | Grano | Filas | Columnas principales |
| --- | --- | --- | --- | --- |
| `org_daily_usage_by_service` | `finops_org_service_daily` | `(org_id, usage_date, service)` | 11.050 | `org_name`, `plan`, `year_month`, `events_count`, `requests_total`, `cpu_hours_total`, `storage_gb_hours_total`, `total_usage_value`, `total_cost_usd`, `total_carbon_kg`, `total_genai_tokens`, `mad_spike_count`, `temporal_mad_spike_count`, `zscore_spike_count` |
| *(Soporte a Q2 Top-N 14 días)* | `top_services_14d_by_org` | `(org_id, window_end_date, service)` | 262 | `window_start_date` (`2025-08-18`), `window_end_date` (`2025-08-31`), `events_14d_count`, `requests_14d_total`, `total_cost_14d_usd`, `total_carbon_14d_kg`, `cost_share_pct`, `service_rank` |
| `tickets_by_org_date` | `tickets_by_org_date` | `(org_id, ticket_date, severity)` | 984 | `year_month`, `org_name`, `plan`, `total_tickets`, `critical_tickets`, `open_tickets`, `resolved_tickets`, `sla_breached_count`, `sla_breach_rate_pct`, `avg_resolution_hours`, `avg_valid_csat`, `valid_csat_count` |
| `revenue_by_org_month` | `revenue_by_org_month` | `(org_id, year_month)` | 240 | `billing_month_date`, `invoice_id`, `currency`, `exchange_rate_to_usd`, `subtotal_usd`, `credits_usd`, `taxes_usd`, `net_billed_usd`, `is_credits_imputed`, `is_credit_note`, `usage_events_count`, `usage_events_cost_usd` |
| `genai_tokens_by_org_date` | `product_genai_adoption_daily` | `(org_id, usage_date)` | 4.580 | `org_name`, `plan`, `lifecycle_stage`, `total_events`, `genai_events`, `genai_tokens_total`, `genai_cost_usd`, `total_org_cost_usd`, `genai_cost_share_pct`, `active_users_count`, `org_header_nps` |
| `cost_anomaly_mart` | `cost_anomalies_by_org` | `(org_id, timestamp, event_id)` | 204 | `resource_id`, `service`, `region`, `metric`, `value`, `unit`, `cost_usd_increment`, `temporal_mad_zscore`, `is_temporal_mad_spike`, `mad_modified_zscore`, `is_mad_spike`, `classic_zscore`, `costcenter`, `team` |

También se conservan en Gold los marts auxiliares `finops_org_service_monthly` (524 filas) y `support_org_sla_severity` (709 filas) para vistas resumidas de FinOps y Soporte.

## 6. Capa Serving en Apache Cassandra / AstraDB (`cloud_analytics`)

| Tabla CQL (`infra/cassandra_schema.cql`) | Partition Key | Clustering Key y orden | Consulta que responde |
| --- | --- | --- | --- |
| `finops_cost_by_org_day` | `(org_id, year_month)` | `usage_date DESC, service ASC` | **Q1:** Costos y requests diarios por organización y servicio en un rango de fechas. |
| `top_services_14d_by_org` | `(org_id, window_end_date)` | `total_cost_14d_usd DESC, service ASC` | **Q2:** Top-N servicios por costo acumulado en los últimos 14 días para una organización. |
| `tickets_sla_by_org_day` | `(org_id)` | `ticket_date DESC, severity ASC` | **Q3:** Evolución diaria de tickets críticos y tasa de SLA breach durante los últimos 30 días. |
| `revenue_by_org_month` | `(org_id)` | `year_month DESC` | **Q4:** Revenue mensual con créditos e impuestos aplicados, normalizado a USD. |
| `product_genai_tokens_by_org_day` | `(org_id, year_month)` | `usage_date DESC` | **Q5:** Tokens GenAI y costo estimado por día, cuando existan. |
| `cost_anomalies_by_org` | `(org_id)` | `timestamp DESC, event_id ASC` | **Q6 (Alertas FinOps):** Spikes de costo más recientes por organización (MAD temporal y global). |
