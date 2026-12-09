import json
import os
import unittest
from pathlib import Path

from src.config_loader import get_repo_root, load_pipeline_config, resolve_repo_path
from src.quality_rules import (
    clean_billing_record,
    clean_customer_org_record,
    clean_nps_survey_record,
    clean_resource_record,
    clean_support_ticket_record,
    clean_user_record,
    compute_cost_anomaly_stats_by_group,
    evaluate_usage_event_quality,
    impute_event_unit,
    score_event_cost_anomaly,
)
from src.schemas import SCHEMA_CONTRACTS
from src.serving_cassandra import run_serving_cassandra


class TestCloudProviderPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.repo_root = get_repo_root()
        cls.config = load_pipeline_config()

    def test_schema_v1_v2_and_ambiguous_raw_fields(self):
        events_contract = dict((col, (dtype, nullable)) for col, dtype, nullable in SCHEMA_CONTRACTS["usage_events"])
        self.assertIn("carbon_kg", events_contract)
        self.assertIn("genai_tokens", events_contract)
        self.assertTrue(events_contract["carbon_kg"][1])
        self.assertTrue(events_contract["genai_tokens"][1])

        raw_contract = dict((col, (dtype, nullable)) for col, dtype, nullable in SCHEMA_CONTRACTS["usage_events_raw"])
        self.assertEqual(raw_contract["value"][0], "string")
        self.assertEqual(raw_contract["cost_usd_increment"][0], "string")

    def test_unit_imputation_from_metric(self):
        self.assertEqual(impute_event_unit("cpu_hours", None), ("hours", True))
        self.assertEqual(impute_event_unit("requests", ""), ("count", True))
        self.assertEqual(impute_event_unit("storage_gb_hours", None), ("gb_hours", True))
        self.assertEqual(impute_event_unit("cpu_hours", "hours"), ("hours", False))

    def test_negative_cost_event_goes_to_quarantine(self):
        bad_event = {
            "event_id": "evt_test_neg",
            "timestamp": "2025-07-20T10:00:00Z",
            "org_id": "org_001",
            "resource_id": "res_0001",
            "service": "compute",
            "region": "us-east",
            "metric": "cpu_hours",
            "value": 10.5,
            "unit": None,
            "cost_usd_increment": -0.0047,
            "schema_version": 2,
            "carbon_kg": 0.02,
            "genai_tokens": None,
        }
        is_valid, reason, _ = evaluate_usage_event_quality(bad_event, min_valid_cost=0.0)
        self.assertFalse(is_valid)
        self.assertEqual(reason, "NEGATIVE_COST_INCREMENT")

        good_event = dict(bad_event, cost_usd_increment=12.50, value=None)
        is_valid_ok, reason_ok, cleaned_ok = evaluate_usage_event_quality(good_event, min_valid_cost=0.0)
        self.assertTrue(is_valid_ok)
        self.assertIsNone(reason_ok)
        self.assertEqual(cleaned_ok["unit"], "hours")
        self.assertTrue(cleaned_ok["is_unit_imputed"])
        self.assertTrue(cleaned_ok["is_value_null"])

    def test_resources_keeps_prefixes_and_unpacks_tags(self):
        raw_res = {
            "resource_id": "res_abc12345",
            "org_id": "org_xyz987",
            "service": "GenAI",
            "region": "US-EAST",
            "created_at": "2025-06-15T08:30:00Z",
            "state": "RUNNING",
            "tags_json": '{"env": "prod", "pii": true, "cost_center": "CC-10", "backup": "daily"}',
        }
        cleaned = clean_resource_record(raw_res)
        self.assertTrue(cleaned["resource_id"].startswith("res_"))
        self.assertTrue(cleaned["org_id"].startswith("org_"))
        self.assertEqual(cleaned["service"], "genai")
        self.assertEqual(cleaned["env"], "prod")
        self.assertTrue(cleaned["pii"])
        self.assertEqual(cleaned["costcenter"], "CC-10")
        self.assertEqual(cleaned["team"], "Sin Asignar")
        self.assertTrue(cleaned["backup"])

    def test_billing_usd_conversion_and_credits(self):
        raw_bill = {
            "invoice_id": "inv_01",
            "org_id": "org_001",
            "month": "2025-08-01",
            "subtotal": "-200.0",
            "credits": "",
            "taxes": "0.0",
            "currency": "EUR",
            "exchange_rate_to_usd": "1.10",
        }
        cleaned = clean_billing_record(raw_bill)
        self.assertEqual(cleaned["credits"], 0.0)
        self.assertTrue(cleaned["is_credits_imputed"])
        self.assertEqual(cleaned["subtotal_usd"], -220.0)
        self.assertTrue(cleaned["is_credit_note"])

    def test_support_tickets_csat_rules(self):
        open_ticket = {
            "ticket_id": "tkt_1",
            "org_id": "org_1",
            "category": "Billing ",
            "severity": "HIGH",
            "created_at": "2025-07-01",
            "resolved_at": "",
            "csat": "4.0",
            "sla_breached": "False",
        }
        c_open, r_open = clean_support_ticket_record(open_ticket)
        self.assertIsNone(c_open["csat"])
        self.assertEqual(r_open, "CSAT_ON_UNRESOLVED_TICKET")

        out_of_range_ticket = dict(open_ticket, resolved_at="2025-07-02", csat="7.0")
        c_oor, r_oor = clean_support_ticket_record(out_of_range_ticket)
        self.assertIsNone(c_oor["csat"])
        self.assertEqual(r_oor, "CSAT_OUT_OF_RANGE")

    def test_users_login_before_created_at(self):
        raw_user = {
            "user_id": "user_01",
            "org_id": "org_01",
            "email": "Test@Example.com ",
            "role": "Admin",
            "active": "True",
            "created_at": "2025-07-15",
            "last_login": "2025-06-10",
        }
        cleaned, inconsistent = clean_user_record(raw_user)
        self.assertTrue(inconsistent)
        self.assertIsNone(cleaned["last_login"])
        self.assertEqual(cleaned["email"], "test@example.com")

    def test_nps_empty_survey_and_org_nps_range(self):
        is_valid, reason, _ = clean_nps_survey_record(
            {"org_id": "org_064", "survey_date": "2025-07-09", "nps_score": "", "comment": ""}
        )
        self.assertFalse(is_valid)
        self.assertEqual(reason, "EMPTY_SURVEY_SCORE_AND_COMMENT")

        c_org, invalid_nps = clean_customer_org_record(
            {"org_id": "org_001", "org_name": "Acme", "plan_tier": "pro", "nps_score": "101"}
        )
        self.assertTrue(invalid_nps)
        self.assertIsNone(c_org["nps_score"])
        self.assertEqual(c_org["plan"], "pro")

    def test_mad_spike_detection(self):
        sample_events = [
            {"service": "compute", "metric": "cpu_hours", "cost_usd_increment": 1.0 + (i % 3) * 0.1}
            for i in range(30)
        ]
        sample_events.append({"service": "compute", "metric": "cpu_hours", "cost_usd_increment": 50.0})
        stats = compute_cost_anomaly_stats_by_group(sample_events)
        spike_score = score_event_cost_anomaly(50.0, stats[("compute", "cpu_hours")])
        normal_score = score_event_cost_anomaly(1.1, stats[("compute", "cpu_hours")])
        self.assertTrue(spike_score["is_mad_spike"])
        self.assertFalse(normal_score["is_mad_spike"])

    def test_referential_integrity_across_sources(self):
        ref_file = self.repo_root / "evidence" / "integridad_referencial_resumen.json"
        self.assertTrue(ref_file.exists())
        data = json.loads(ref_file.read_text(encoding="utf-8"))
        for ds_name, ds_metrics in data["org_id_integrity_by_dataset"].items():
            self.assertEqual(ds_metrics["match_pct"], 100.0, f"Fallo en {ds_name}")
            self.assertEqual(ds_metrics["orphan_org_ids"], 0, f"Huerfanos en {ds_name}")
        self.assertEqual(data["resource_id_integrity_stream_vs_resources_limpio"]["match_pct"], 100.0)

    def test_pyspark_bronze_silver_gold_evidence_and_temporal_mad(self):
        spark_exec_file = self.repo_root / "evidence" / "spark_execution_resumen.json"
        spark_stream_file = self.repo_root / "evidence" / "spark_streaming_resumen.json"
        self.assertTrue(spark_exec_file.exists())
        self.assertTrue(spark_stream_file.exists())

        exec_data = json.loads(spark_exec_file.read_text(encoding="utf-8"))
        stream_data = json.loads(spark_stream_file.read_text(encoding="utf-8"))

        # Los 7 maestros CSV y usage_events deben haberse escrito fisicamente a Bronze Parquet
        for ds in ("customers_orgs", "billing_monthly", "resources", "users", "support_tickets", "marketing_touches", "nps_surveys"):
            self.assertIn(ds, exec_data["bronze_batch_csv_parquet"])
            self.assertGreater(exec_data["bronze_batch_csv_parquet"][ds]["storage"]["parquet_files"], 0)

        self.assertEqual(exec_data["silver_summary"]["counts"]["usage_events"], 42984)
        self.assertEqual(exec_data["silver_summary"]["quarantine_parquet_counts"]["usage_events_negative_cost"], 216)
        self.assertEqual(exec_data["silver_summary"]["referential_integrity"]["org_join_match_pct"], 100.0)
        self.assertEqual(exec_data["silver_summary"]["referential_integrity"]["resource_join_match_pct"], 100.0)

        # MAD temporal (sin fuga al futuro) vs MAD global vs Z-Score
        anom = exec_data["silver_summary"]["anomaly_detection_comparison"]
        self.assertGreater(anom["temporal_mad_spikes"], 150)
        self.assertEqual(anom["global_mad_spikes"], 191)
        self.assertGreater(anom["temporal_warmup_events"], 0)

        # Streaming real: 1h pierde mas del 80% y 1440h retiene el 100% con checkpoint idempotente
        wm = stream_data["watermark_comparison_spark_real"]
        self.assertLess(wm["premature_1h"]["valid_retention_pct"], 25.0)
        self.assertEqual(wm["replay_full_1440h"]["bronze_parquet_rows"], 42984)
        self.assertEqual(wm["replay_full_1440h"]["quarantine_parquet_rows"], 216)
        self.assertTrue(stream_data["checkpoint_idempotency_spark_real"]["is_checkpoint_idempotent"])
        self.assertEqual(stream_data["checkpoint_idempotency_spark_real"]["pass2_batches_executed"], 0)

        # Idempotencia end-to-end y los 6 marts obligatorios en Gold
        self.assertTrue(exec_data["idempotency_verification_spark"]["is_end_to_end_idempotent"])
        self.assertAlmostEqual(exec_data["gold_summary"]["totals"]["total_valid_cost_usd"], 148351.6009, places=4)
        for mart in (
            "finops_org_service_daily",
            "top_services_14d_by_org",
            "tickets_by_org_date",
            "revenue_by_org_month",
            "product_genai_adoption_daily",
            "cost_anomalies_by_org",
        ):
            self.assertIn(mart, exec_data["gold_summary"]["marts_parquet"])
            self.assertGreater(exec_data["gold_summary"]["marts_parquet"][mart]["rows"], 0)

    def test_pyspark_parquet_readable_when_spark_available(self):
        bronze_dir = resolve_repo_path(self.config["paths"]["bronze_dir"], self.config)
        gold_pq_dir = resolve_repo_path(self.config["paths"]["gold_parquet_dir"], self.config)
        if not (bronze_dir / "usage_events").exists():
            self.skipTest("data/datalake/bronze/usage_events no existe en este entorno")

        try:
            from pyspark.sql import functions as F
            from src.spark_session import build_spark_session
        except ImportError:
            self.skipTest("pyspark no instalado en este entorno")

        if not os.environ.get("JAVA_HOME"):
            self.skipTest("JAVA_HOME no definido en este entorno")

        spark = build_spark_session(self.config)
        try:
            b_ev = spark.read.parquet(str(bronze_dir / "usage_events"))
            self.assertEqual(b_ev.count(), 42984)
            self.assertEqual(spark.read.parquet(str(bronze_dir / "customers_orgs")).count(), 80)
            self.assertEqual(spark.read.parquet(str(bronze_dir / "resources")).count(), 400)

            g_finops = spark.read.parquet(str(gold_pq_dir / "finops_org_service_daily"))
            self.assertEqual(g_finops.count(), 11050)
            cost_sum = g_finops.agg(F.round(F.sum("total_cost_usd"), 4).alias("s")).collect()[0]["s"]
            self.assertAlmostEqual(float(cost_sum), 148351.6009, places=4)

            g_top14 = spark.read.parquet(str(gold_pq_dir / "top_services_14d_by_org"))
            self.assertGreater(g_top14.count(), 200)
            g_tkt = spark.read.parquet(str(gold_pq_dir / "tickets_by_org_date"))
            self.assertGreater(g_tkt.count(), 900)
            g_rev = spark.read.parquet(str(gold_pq_dir / "revenue_by_org_month"))
            self.assertEqual(g_rev.count(), 240)
        finally:
            spark.stop()

    def test_cassandra_schema_and_partition_sizing(self):
        cql_text = (self.repo_root / "infra" / "cassandra_schema.cql").read_text(encoding="utf-8")
        for tbl in self.config["serving_cassandra"]["tables"]:
            self.assertIn(f"cloud_analytics.{tbl}", cql_text)
        self.assertNotIn("ALLOW FILTERING", cql_text.upper().split("--")[0])

        srv_rep = run_serving_cassandra()
        sizing = {t["table_name"]: t for t in srv_rep["tables_partition_sizing"]}
        self.assertEqual(sizing["cloud_analytics.finops_cost_by_org_day"]["total_rows"], 11050)
        self.assertLessEqual(sizing["cloud_analytics.finops_cost_by_org_day"]["max_rows_per_partition"], 200)
        self.assertEqual(sizing["cloud_analytics.revenue_by_org_month"]["total_rows"], 240)

        # Si hay credenciales reales definidas, debe validar idempotencia real en el cluster y Q1..Q6 live
        if os.environ.get("ASTRA_TOKEN") and os.environ.get("ASTRA_SCB_PATH"):
            self.assertTrue(srv_rep["connection_info"]["connected_to_remote_cluster"])
            self.assertTrue(srv_rep["live_idempotency_verification"]["is_cluster_idempotent"])
            for q_key in (
                "Q1_finops_cost_and_requests_by_org_day",
                "Q2_top_n_services_last_14_days",
                "Q3_tickets_critical_and_sla_breach_last_30_days",
                "Q4_revenue_monthly_normalized_usd",
                "Q5_product_genai_tokens_by_org_day",
                "Q6_cost_anomalies_by_org",
            ):
                self.assertGreater(srv_rep["live_cql_queries_output"][q_key]["rows_returned"], 0)
        else:
            self.assertFalse(srv_rep["connection_info"]["connected_to_remote_cluster"])
            self.assertIsNone(srv_rep["live_cql_queries_output"])

        # Verifica la evidencia persistida de la ultima corrida real contra AstraDB
        ev_file = self.repo_root / "evidence" / "serving_cassandra_resumen.json"
        self.assertTrue(ev_file.exists())
        ev_data = json.loads(ev_file.read_text(encoding="utf-8"))
        self.assertTrue(ev_data["connection_info"]["connected_to_remote_cluster"])
        self.assertTrue(ev_data["live_idempotency_verification"]["is_cluster_idempotent"])
        for q_key in (
            "Q1_finops_cost_and_requests_by_org_day",
            "Q2_top_n_services_last_14_days",
            "Q3_tickets_critical_and_sla_breach_last_30_days",
            "Q4_revenue_monthly_normalized_usd",
            "Q5_product_genai_tokens_by_org_day",
            "Q6_cost_anomalies_by_org",
        ):
            q_out = ev_data["live_cql_queries_output"][q_key]
            self.assertEqual(q_out["query_execution_source"], "astradb_live_cql")
            self.assertGreater(q_out["rows_returned"], 0)


if __name__ == "__main__":
    unittest.main()
