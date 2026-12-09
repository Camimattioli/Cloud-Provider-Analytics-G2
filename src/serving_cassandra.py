import csv
import json
import os
import time
from collections import defaultdict

from src.config_loader import load_pipeline_config, resolve_repo_path


def _read_csv(path):
    with path.open("r", encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def _as_bool(val):
    return str(val).strip().lower() in ("true", "1", "yes")


def _as_float_or_none(val):
    if val is None or str(val).strip() == "":
        return None
    return float(val)


def _serialize_cql_row(row):
    out = {}
    for k, v in row._asdict().items():
        if v is None:
            out[k] = None
        elif isinstance(v, (int, float, bool, str)):
            out[k] = v
        else:
            out[k] = str(v)
    return out


def _group_by_cql_keys(rows, partition_cols, clustering_cols):
    """Mide el tamano de particiones de los marts Gold antes de subirlos a Cassandra."""
    partitions = defaultdict(dict)
    for r in rows:
        pk = tuple(r[c] for c in partition_cols)
        ck = tuple(r[c] for c in clustering_cols)
        partitions[pk][ck] = dict(r)
    return partitions


def _partition_summary(table_name, partitions, partition_cols, clustering_cols):
    sizes = [len(ck_map) for ck_map in partitions.values()]
    return {
        "table_name": table_name,
        "partition_key": partition_cols,
        "clustering_key": clustering_cols,
        "total_partitions": len(sizes),
        "total_rows": sum(sizes),
        "min_rows_per_partition": min(sizes) if sizes else 0,
        "max_rows_per_partition": max(sizes) if sizes else 0,
        "avg_rows_per_partition": round(sum(sizes) / len(sizes), 2) if sizes else 0.0,
    }


def _count_table_rows_live(session, keyspace, table_name):
    """Cuenta filas reales en el cluster iterando las paginas de la tabla en Cassandra/AstraDB."""
    from cassandra.query import SimpleStatement

    stmt = SimpleStatement(f"SELECT org_id FROM {keyspace}.{table_name}", fetch_size=2000)
    total = 0
    for _ in session.execute(stmt, timeout=60.0):
        total += 1
    return total


def _execute_live_cql_query(session, query_str):
    t0 = time.perf_counter()
    rows = [_serialize_cql_row(r) for r in session.execute(query_str, timeout=30.0)]
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return {
        "cql": " ".join(query_str.split()),
        "query_execution_source": "astradb_live_cql",
        "elapsed_ms": elapsed_ms,
        "rows_returned": len(rows),
        "results": rows,
    }


def _ensure_schema_columns(session, keyspace, cql_text):
    """Aplica infra/cassandra_schema.cql y recrea las tablas que cambiaron de esquema (ej. columnas nuevas de E3)."""
    desired_cols = {
        "finops_cost_by_org_day": {"requests_total", "temporal_mad_spike_count"},
        "cost_anomalies_by_org": {"temporal_mad_zscore", "is_temporal_mad_spike"},
    }
    for tbl, required in desired_cols.items():
        existing = {
            r.column_name
            for r in session.execute(
                "SELECT column_name FROM system_schema.columns WHERE keyspace_name = %s AND table_name = %s",
                (keyspace, tbl),
            )
        }
        if existing and not required.issubset(existing):
            session.execute(f"DROP TABLE IF EXISTS {keyspace}.{tbl}")

    for stmt in cql_text.split(";"):
        lines = [ln for ln in stmt.splitlines() if not ln.strip().startswith("--")]
        cleaned_stmt = "\n".join(lines).strip()
        if not cleaned_stmt:
            continue
        upper_stmt = cleaned_stmt.upper()
        if upper_stmt.startswith("CREATE KEYSPACE") or upper_stmt.startswith("USE "):
            try:
                session.execute(cleaned_stmt)
            except Exception:
                pass
        else:
            session.set_keyspace(keyspace)
            session.execute(cleaned_stmt)


def _load_all_tables_once(session, datasets):
    from cassandra.concurrent import execute_concurrent_with_args

    finops_daily = datasets["finops_daily"]
    top_14d = datasets["top_14d"]
    tickets_day = datasets["tickets_day"]
    revenue_month = datasets["revenue_month"]
    product_genai = datasets["product_genai"]
    cost_anomalies = datasets["cost_anomalies"]

    prep_q1 = session.prepare(
        """
        INSERT INTO finops_cost_by_org_day (
            org_id, year_month, usage_date, service, org_name, plan,
            events_count, requests_total, cpu_hours_total, storage_gb_hours_total,
            total_usage_value, total_cost_usd, total_carbon_kg, total_genai_tokens,
            mad_spike_count, temporal_mad_spike_count, zscore_spike_count
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
    )
    args_q1 = [
        (
            r["org_id"],
            r["year_month"],
            r["usage_date"],
            r["service"],
            r["org_name"],
            r["plan"],
            int(r["events_count"]),
            float(r["requests_total"]),
            float(r["cpu_hours_total"]),
            float(r["storage_gb_hours_total"]),
            float(r["total_usage_value"]),
            float(r["total_cost_usd"]),
            float(r["total_carbon_kg"]),
            int(r["total_genai_tokens"]),
            int(r["mad_spike_count"]),
            int(r["temporal_mad_spike_count"]),
            int(r["zscore_spike_count"]),
        )
        for r in finops_daily
    ]
    execute_concurrent_with_args(session, prep_q1, args_q1, concurrency=32)

    prep_q2 = session.prepare(
        """
        INSERT INTO top_services_14d_by_org (
            org_id, window_end_date, total_cost_14d_usd, service, window_start_date,
            org_name, plan, events_14d_count, requests_14d_total,
            total_carbon_14d_kg, cost_share_pct, service_rank
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
    )
    args_q2 = [
        (
            r["org_id"],
            r["window_end_date"],
            float(r["total_cost_14d_usd"]),
            r["service"],
            r["window_start_date"],
            r["org_name"],
            r["plan"],
            int(r["events_14d_count"]),
            float(r["requests_14d_total"]),
            float(r["total_carbon_14d_kg"]),
            float(r["cost_share_pct"]),
            int(r["service_rank"]),
        )
        for r in top_14d
    ]
    execute_concurrent_with_args(session, prep_q2, args_q2, concurrency=32)

    prep_q3 = session.prepare(
        """
        INSERT INTO tickets_sla_by_org_day (
            org_id, ticket_date, severity, year_month, org_name, plan,
            total_tickets, critical_tickets, open_tickets, resolved_tickets,
            sla_breached_count, sla_breach_rate_pct, avg_resolution_hours,
            avg_valid_csat, valid_csat_count
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
    )
    args_q3 = [
        (
            r["org_id"],
            r["ticket_date"],
            r["severity"],
            r["year_month"],
            r["org_name"],
            r["plan"],
            int(r["total_tickets"]),
            int(r["critical_tickets"]),
            int(r["open_tickets"]),
            int(r["resolved_tickets"]),
            int(r["sla_breached_count"]),
            float(r["sla_breach_rate_pct"]),
            _as_float_or_none(r["avg_resolution_hours"]),
            _as_float_or_none(r["avg_valid_csat"]),
            int(r["valid_csat_count"]),
        )
        for r in tickets_day
    ]
    execute_concurrent_with_args(session, prep_q3, args_q3, concurrency=32)

    prep_q4 = session.prepare(
        """
        INSERT INTO revenue_by_org_month (
            org_id, year_month, billing_month_date, invoice_id, org_name, plan,
            lifecycle_stage, currency, exchange_rate_to_usd, subtotal_usd,
            credits_usd, taxes_usd, net_billed_usd, is_credits_imputed,
            is_credit_note, usage_events_count, usage_events_cost_usd
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
    )
    args_q4 = [
        (
            r["org_id"],
            r["year_month"],
            r["billing_month_date"],
            r["invoice_id"],
            r["org_name"],
            r["plan"],
            r["lifecycle_stage"],
            r["currency"],
            float(r["exchange_rate_to_usd"]),
            float(r["subtotal_usd"]),
            float(r["credits_usd"]),
            float(r["taxes_usd"]),
            float(r["net_billed_usd"]),
            _as_bool(r["is_credits_imputed"]),
            _as_bool(r["is_credit_note"]),
            int(r["usage_events_count"]),
            float(r["usage_events_cost_usd"]),
        )
        for r in revenue_month
    ]
    execute_concurrent_with_args(session, prep_q4, args_q4, concurrency=32)

    prep_q5 = session.prepare(
        """
        INSERT INTO product_genai_tokens_by_org_day (
            org_id, year_month, usage_date, org_name, plan, lifecycle_stage,
            total_events, genai_events, genai_tokens_total, genai_cost_usd,
            total_org_cost_usd, genai_cost_share_pct, active_users_count, org_header_nps
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
    )
    args_q5 = [
        (
            r["org_id"],
            r["year_month"],
            r["usage_date"],
            r["org_name"],
            r["plan"],
            r["lifecycle_stage"],
            int(r["total_events"]),
            int(r["genai_events"]),
            int(r["genai_tokens_total"]),
            float(r["genai_cost_usd"]),
            float(r["total_org_cost_usd"]),
            float(r["genai_cost_share_pct"]),
            int(r["active_users_count"]),
            _as_float_or_none(r["org_header_nps"]),
        )
        for r in product_genai
    ]
    execute_concurrent_with_args(session, prep_q5, args_q5, concurrency=32)

    prep_q6 = session.prepare(
        """
        INSERT INTO cost_anomalies_by_org (
            org_id, timestamp, event_id, org_name, plan, usage_date, year_month,
            resource_id, service, region, metric, value, unit, cost_usd_increment,
            temporal_mad_zscore, is_temporal_mad_spike, mad_modified_zscore,
            is_mad_spike, classic_zscore, costcenter, team
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
    )
    args_q6 = [
        (
            r["org_id"],
            r["timestamp"],
            r["event_id"],
            r["org_name"],
            r["plan"],
            r["usage_date"],
            r["year_month"],
            r["resource_id"],
            r["service"],
            r["region"],
            r["metric"],
            _as_float_or_none(r["value"]),
            r["unit"],
            float(r["cost_usd_increment"]),
            _as_float_or_none(r["temporal_mad_zscore"]),
            _as_bool(r["is_temporal_mad_spike"]),
            float(r["mad_modified_zscore"]),
            _as_bool(r["is_mad_spike"]),
            float(r["classic_zscore"]),
            r["costcenter"],
            r["team"],
        )
        for r in cost_anomalies
    ]
    execute_concurrent_with_args(session, prep_q6, args_q6, concurrency=32)

    return {
        "finops_cost_by_org_day": len(args_q1),
        "top_services_14d_by_org": len(args_q2),
        "tickets_sla_by_org_day": len(args_q3),
        "revenue_by_org_month": len(args_q4),
        "product_genai_tokens_by_org_day": len(args_q5),
        "cost_anomalies_by_org": len(args_q6),
    }


def sync_and_query_astradb(config, datasets):
    """Conecta a AstraDB/Cassandra, hace 2 cargas reales (idempotencia real) y ejecuta Q1..Q6 en vivo."""
    srv_cfg = config["serving_cassandra"]
    token = os.environ.get(srv_cfg["env_token_var"])
    scb_path = os.environ.get(srv_cfg["env_scb_var"])
    cassandra_host = os.environ.get("CASSANDRA_HOST")

    if not ((token and scb_path) or cassandra_host):
        return {
            "connected_to_remote_cluster": False,
            "note": "Variables ASTRA_TOKEN y ASTRA_SCB_PATH no definidas. Definalas para cargar tablas y ejecutar Q1..Q6 reales en AstraDB.",
            "live_idempotency_verification": None,
            "live_cql_queries_output": None,
        }

    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster

    keyspace = srv_cfg["keyspace"]
    if token and scb_path:
        cloud_config = {"secure_connect_bundle": scb_path}
        auth_provider = PlainTextAuthProvider("token", token)
        cluster = Cluster(cloud=cloud_config, auth_provider=auth_provider)
    else:
        cluster = Cluster([cassandra_host])

    session = cluster.connect()
    try:
        cql_path = resolve_repo_path("infra/cassandra_schema.cql", config)
        raw_cql = cql_path.read_text(encoding="utf-8")
        _ensure_schema_columns(session, keyspace, raw_cql)
        session.set_keyspace(keyspace)

        tables = srv_cfg["tables"]

        # Pasada 1 real en AstraDB
        sent_pass1 = _load_all_tables_once(session, datasets)
        counts_after_pass1 = {t: _count_table_rows_live(session, keyspace, t) for t in tables}

        # Pasada 2 real en AstraDB (re-ejecucion completa para probar idempotencia real en el cluster)
        sent_pass2 = _load_all_tables_once(session, datasets)
        counts_after_pass2 = {t: _count_table_rows_live(session, keyspace, t) for t in tables}

        # Ejecucion de las 5 consultas obligatorias del Final (Q1..Q5) + Q6 alertas directo sobre AstraDB
        target_org = "org_kdgigatj"
        target_ym = "2025-08"

        live_queries = {
            "Q1_finops_cost_and_requests_by_org_day": _execute_live_cql_query(
                session,
                f"""
                SELECT usage_date, service, requests_total, cpu_hours_total, total_cost_usd,
                       events_count, total_carbon_kg, temporal_mad_spike_count
                FROM {keyspace}.finops_cost_by_org_day
                WHERE org_id = '{target_org}' AND year_month = '{target_ym}'
                  AND usage_date >= '2025-08-25' AND usage_date <= '2025-08-31'
                LIMIT 10;
                """,
            ),
            "Q2_top_n_services_last_14_days": _execute_live_cql_query(
                session,
                f"""
                SELECT service, total_cost_14d_usd, events_14d_count, requests_14d_total,
                       cost_share_pct, service_rank
                FROM {keyspace}.top_services_14d_by_org
                WHERE org_id = '{target_org}' AND window_end_date = '2025-08-31'
                LIMIT 3;
                """,
            ),
            "Q3_tickets_critical_and_sla_breach_last_30_days": _execute_live_cql_query(
                session,
                f"""
                SELECT ticket_date, severity, total_tickets, critical_tickets, open_tickets,
                       sla_breached_count, sla_breach_rate_pct, avg_resolution_hours, avg_valid_csat
                FROM {keyspace}.tickets_sla_by_org_day
                WHERE org_id = '{target_org}'
                  AND ticket_date >= '2025-08-01' AND ticket_date <= '2025-08-31';
                """,
            ),
            "Q4_revenue_monthly_normalized_usd": _execute_live_cql_query(
                session,
                f"""
                SELECT year_month, invoice_id, currency, exchange_rate_to_usd, subtotal_usd,
                       credits_usd, taxes_usd, net_billed_usd, is_credit_note, usage_events_cost_usd
                FROM {keyspace}.revenue_by_org_month
                WHERE org_id = '{target_org}';
                """,
            ),
            "Q5_product_genai_tokens_by_org_day": _execute_live_cql_query(
                session,
                f"""
                SELECT usage_date, genai_events, genai_tokens_total, genai_cost_usd,
                       total_org_cost_usd, genai_cost_share_pct, active_users_count
                FROM {keyspace}.product_genai_tokens_by_org_day
                WHERE org_id = '{target_org}' AND year_month = '{target_ym}'
                LIMIT 10;
                """,
            ),
            "Q6_cost_anomalies_by_org": _execute_live_cql_query(
                session,
                f"""
                SELECT timestamp, event_id, service, metric, resource_id, cost_usd_increment,
                       temporal_mad_zscore, is_temporal_mad_spike, mad_modified_zscore, costcenter, team
                FROM {keyspace}.cost_anomalies_by_org
                WHERE org_id = '{target_org}'
                LIMIT 5;
                """,
            ),
        }

        return {
            "connected_to_remote_cluster": True,
            "keyspace": keyspace,
            "upserted_rows_per_pass": sent_pass1,
            "live_idempotency_verification": {
                "method": "Dos cargas completas consecutivas (INSERT/UPSERT) medidas con SELECT directo sobre AstraDB",
                "sent_pass1": sent_pass1,
                "sent_pass2": sent_pass2,
                "cluster_rows_after_pass1": counts_after_pass1,
                "cluster_rows_after_pass2": counts_after_pass2,
                "is_cluster_idempotent": (
                    counts_after_pass1 == counts_after_pass2 and counts_after_pass1 == sent_pass1
                ),
            },
            "live_cql_queries_output": live_queries,
        }
    finally:
        cluster.shutdown()


def run_serving_cassandra(config_path=None):
    config = load_pipeline_config(config_path)
    gold_dir = resolve_repo_path(config["paths"]["gold_dir"], config)
    evidence_dir = resolve_repo_path(config["paths"]["evidence_dir"], config)

    datasets = {
        "finops_daily": _read_csv(gold_dir / "finops_org_service_daily.csv"),
        "top_14d": _read_csv(gold_dir / "top_services_14d_by_org.csv"),
        "tickets_day": _read_csv(gold_dir / "tickets_by_org_date.csv"),
        "revenue_month": _read_csv(gold_dir / "revenue_by_org_month.csv"),
        "product_genai": _read_csv(gold_dir / "product_genai_adoption_daily.csv"),
        "cost_anomalies": _read_csv(gold_dir / "cost_anomalies_by_org.csv"),
    }

    p_finops = _group_by_cql_keys(datasets["finops_daily"], ["org_id", "year_month"], ["usage_date", "service"])
    p_top14 = _group_by_cql_keys(datasets["top_14d"], ["org_id", "window_end_date"], ["total_cost_14d_usd", "service"])
    p_tickets = _group_by_cql_keys(datasets["tickets_day"], ["org_id"], ["ticket_date", "severity"])
    p_revenue = _group_by_cql_keys(datasets["revenue_month"], ["org_id"], ["year_month"])
    p_product = _group_by_cql_keys(datasets["product_genai"], ["org_id", "year_month"], ["usage_date"])
    p_anom = _group_by_cql_keys(datasets["cost_anomalies"], ["org_id"], ["timestamp", "event_id"])

    live_res = sync_and_query_astradb(config, datasets)

    report = {
        "schema_cql_file": "infra/cassandra_schema.cql",
        "connection_info": {
            "connected_to_remote_cluster": live_res["connected_to_remote_cluster"],
            "keyspace": live_res.get("keyspace", config["serving_cassandra"]["keyspace"]),
            "upserted_rows_per_pass": live_res.get("upserted_rows_per_pass"),
            "note": live_res.get("note"),
        },
        "tables_partition_sizing": [
            _partition_summary("cloud_analytics.finops_cost_by_org_day", p_finops, ["org_id", "year_month"], ["usage_date", "service"]),
            _partition_summary("cloud_analytics.top_services_14d_by_org", p_top14, ["org_id", "window_end_date"], ["total_cost_14d_usd", "service"]),
            _partition_summary("cloud_analytics.tickets_sla_by_org_day", p_tickets, ["org_id"], ["ticket_date", "severity"]),
            _partition_summary("cloud_analytics.revenue_by_org_month", p_revenue, ["org_id"], ["year_month"]),
            _partition_summary("cloud_analytics.product_genai_tokens_by_org_day", p_product, ["org_id", "year_month"], ["usage_date"]),
            _partition_summary("cloud_analytics.cost_anomalies_by_org", p_anom, ["org_id"], ["timestamp", "event_id"]),
        ],
        "live_idempotency_verification": live_res.get("live_idempotency_verification"),
        "live_cql_queries_output": live_res.get("live_cql_queries_output"),
    }

    evidence_dir.mkdir(parents=True, exist_ok=True)
    out_file = evidence_dir / "serving_cassandra_resumen.json"
    if live_res["connected_to_remote_cluster"] or not out_file.exists():
        out_file.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    return report


if __name__ == "__main__":
    rep = run_serving_cassandra()
    print(json.dumps(rep["connection_info"], indent=2, ensure_ascii=False))
    if rep["live_idempotency_verification"]:
        print(json.dumps(rep["live_idempotency_verification"], indent=2, ensure_ascii=False))
