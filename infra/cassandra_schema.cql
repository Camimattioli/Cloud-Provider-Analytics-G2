-- ============================================================================
-- ISTEA - Mineria de Datos II (2C 2026)
-- Proyecto Integrador: Cloud Provider Analytics G2
-- Esquema CQL Query-First para Apache Cassandra / DataStax AstraDB
-- ============================================================================
-- Principios de modelado:
-- 1. Diseno Query-First: una tabla desnormalizada por cada consulta obligatoria
--    (Q1 a Q5 de la consigna final + Q6 de alertas de anomalias FinOps).
-- 2. Partition Key acotada: en series diarias de eventos se incluye year_month
--    junto a org_id para evitar particiones sin limite en el tiempo.
-- 3. Clustering Keys con orden explicito (CLUSTERING ORDER BY) para responder
--    rangos de fechas y Top-N sin ALLOW FILTERING.
-- 4. Idempotencia nativa: INSERT en Cassandra actua como UPSERT por clave
--    primaria natural, permitiendo reprocesar lotes sin duplicar filas.
-- ============================================================================

CREATE KEYSPACE IF NOT EXISTS cloud_analytics
WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 1
};

USE cloud_analytics;

-- ----------------------------------------------------------------------------
-- Tabla 1 (Q1 - FinOps diario): Costos, requests, uso, carbono y spikes por
-- organizacion, mes, fecha y servicio.
-- Consulta Q1:
--   SELECT usage_date, service, requests_total, total_cost_usd, events_count,
--          total_carbon_kg, temporal_mad_spike_count
--   FROM cloud_analytics.finops_cost_by_org_day
--   WHERE org_id = ? AND year_month = ? AND usage_date >= ? AND usage_date <= ?;
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cloud_analytics.finops_cost_by_org_day (
    org_id text,
    year_month text,
    usage_date date,
    service text,
    org_name text,
    plan text,
    events_count int,
    requests_total double,
    cpu_hours_total double,
    storage_gb_hours_total double,
    total_usage_value double,
    total_cost_usd double,
    total_carbon_kg double,
    total_genai_tokens bigint,
    mad_spike_count int,
    temporal_mad_spike_count int,
    zscore_spike_count int,
    PRIMARY KEY ((org_id, year_month), usage_date, service)
) WITH CLUSTERING ORDER BY (usage_date DESC, service ASC)
  AND comment = 'Q1 FinOps: Costo y requests diarios por organizacion y servicio';

-- ----------------------------------------------------------------------------
-- Tabla 2 (Q2 - Top-N servicios ultimos 14 dias): Servicios ordenados por costo
-- acumulado descendente en la ventana movil de 14 dias para una organizacion.
-- Consulta Q2:
--   SELECT service, total_cost_14d_usd, events_14d_count, requests_14d_total,
--          cost_share_pct, service_rank
--   FROM cloud_analytics.top_services_14d_by_org
--   WHERE org_id = ? AND window_end_date = ? LIMIT 3;
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cloud_analytics.top_services_14d_by_org (
    org_id text,
    window_end_date date,
    total_cost_14d_usd double,
    service text,
    window_start_date date,
    org_name text,
    plan text,
    events_14d_count int,
    requests_14d_total double,
    total_carbon_14d_kg double,
    cost_share_pct double,
    service_rank int,
    PRIMARY KEY ((org_id, window_end_date), total_cost_14d_usd, service)
) WITH CLUSTERING ORDER BY (total_cost_14d_usd DESC, service ASC)
  AND comment = 'Q2 FinOps: Top-N servicios por costo acumulado en los ultimos 14 dias';

-- ----------------------------------------------------------------------------
-- Tabla 3 (Q3 - Soporte diario): Evolucion diaria de tickets criticos, tasa de
-- SLA breach y CSAT valido por organizacion, fecha y severidad (ultimos 30 dias).
-- Consulta Q3:
--   SELECT ticket_date, severity, total_tickets, critical_tickets, open_tickets,
--          sla_breached_count, sla_breach_rate_pct, avg_resolution_hours, avg_valid_csat
--   FROM cloud_analytics.tickets_sla_by_org_day
--   WHERE org_id = ? AND ticket_date >= ? AND ticket_date <= ?;
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cloud_analytics.tickets_sla_by_org_day (
    org_id text,
    ticket_date date,
    severity text,
    year_month text,
    org_name text,
    plan text,
    total_tickets int,
    critical_tickets int,
    open_tickets int,
    resolved_tickets int,
    sla_breached_count int,
    sla_breach_rate_pct double,
    avg_resolution_hours double,
    avg_valid_csat double,
    valid_csat_count int,
    PRIMARY KEY ((org_id), ticket_date, severity)
) WITH CLUSTERING ORDER BY (ticket_date DESC, severity ASC)
  AND comment = 'Q3 Soporte: Evolucion diaria de tickets criticos y tasa de SLA breach';

-- ----------------------------------------------------------------------------
-- Tabla 4 (Q4 - Revenue mensual normalizado a USD): Facturacion mensual con
-- subtotal, creditos e impuestos en USD y contraste contra el gasto por eventos.
-- Consulta Q4:
--   SELECT year_month, invoice_id, currency, exchange_rate_to_usd, subtotal_usd,
--          credits_usd, taxes_usd, net_billed_usd, is_credit_note, usage_events_cost_usd
--   FROM cloud_analytics.revenue_by_org_month
--   WHERE org_id = ?;
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cloud_analytics.revenue_by_org_month (
    org_id text,
    year_month text,
    billing_month_date date,
    invoice_id text,
    org_name text,
    plan text,
    lifecycle_stage text,
    currency text,
    exchange_rate_to_usd double,
    subtotal_usd double,
    credits_usd double,
    taxes_usd double,
    net_billed_usd double,
    is_credits_imputed boolean,
    is_credit_note boolean,
    usage_events_count int,
    usage_events_cost_usd double,
    PRIMARY KEY ((org_id), year_month)
) WITH CLUSTERING ORDER BY (year_month DESC)
  AND comment = 'Q4 FinOps: Revenue mensual con creditos e impuestos normalizado a USD';

-- ----------------------------------------------------------------------------
-- Tabla 5 (Q5 - Producto / GenAI diario): Evolucion diaria de adopcion de GenAI
-- (tokens, eventos, costo GenAI y % sobre el costo total) por organizacion.
-- Consulta Q5:
--   SELECT usage_date, genai_events, genai_tokens_total, genai_cost_usd,
--          total_org_cost_usd, genai_cost_share_pct, active_users_count
--   FROM cloud_analytics.product_genai_tokens_by_org_day
--   WHERE org_id = ? AND year_month = ?;
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cloud_analytics.product_genai_tokens_by_org_day (
    org_id text,
    year_month text,
    usage_date date,
    org_name text,
    plan text,
    lifecycle_stage text,
    total_events int,
    genai_events int,
    genai_tokens_total bigint,
    genai_cost_usd double,
    total_org_cost_usd double,
    genai_cost_share_pct double,
    active_users_count int,
    org_header_nps double,
    PRIMARY KEY ((org_id, year_month), usage_date)
) WITH CLUSTERING ORDER BY (usage_date DESC)
  AND comment = 'Q5 Producto: Tokens GenAI y costo estimado por dia';

-- ----------------------------------------------------------------------------
-- Tabla 6 (Q6 - Alertas FinOps): Spikes de costo detectados por MAD temporal
-- (sin data leakage) y MAD global por organizacion, del mas reciente al mas viejo.
-- Consulta Q6:
--   SELECT timestamp, event_id, service, metric, resource_id, cost_usd_increment,
--          temporal_mad_zscore, is_temporal_mad_spike, mad_modified_zscore, costcenter, team
--   FROM cloud_analytics.cost_anomalies_by_org
--   WHERE org_id = ? LIMIT 10;
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cloud_analytics.cost_anomalies_by_org (
    org_id text,
    timestamp text,
    event_id text,
    org_name text,
    plan text,
    usage_date date,
    year_month text,
    resource_id text,
    service text,
    region text,
    metric text,
    value double,
    unit text,
    cost_usd_increment double,
    temporal_mad_zscore double,
    is_temporal_mad_spike boolean,
    mad_modified_zscore double,
    is_mad_spike boolean,
    classic_zscore double,
    costcenter text,
    team text,
    PRIMARY KEY ((org_id), timestamp, event_id)
) WITH CLUSTERING ORDER BY (timestamp DESC, event_id ASC)
  AND comment = 'Q6 Alertas FinOps: Spikes de costo por organizacion (MAD temporal y global)';
