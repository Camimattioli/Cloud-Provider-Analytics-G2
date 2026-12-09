# Pipeline completo en PySpark (Batch + Structured Streaming) con persistencia real en Parquet:
#   Landing (7 CSV + 120 JSONL)
#     -> Structured Streaming -> Bronze Parquet (usage_events) + Quarantine Parquet
#     -> Batch               -> Bronze Parquet (7 maestros CSV)
#     -> Silver Parquet      -> Limpieza, joins con broadcast, MAD temporal (sin fuga al futuro) vs MAD global vs Z-Score
#     -> Gold Parquet (+CSV) -> 6 marts analiticos listos para Serving en Cassandra / AstraDB

import argparse
import csv
import json
import shutil
from pathlib import Path

from src.config_loader import load_pipeline_config, resolve_repo_path
from src.schemas import get_pyspark_schema
from src.spark_session import build_spark_session

CSV_SOURCES = {
    "customers_orgs": ("customers_orgs.csv", ["org_id"], None),
    "billing_monthly": ("billing_monthly.csv", ["invoice_id"], None),
    "resources": ("resources.csv", ["resource_id"], None),
    "users": ("users.csv", ["user_id"], None),
    "support_tickets": ("support_tickets.csv", ["ticket_id"], "created_at"),
    "marketing_touches": ("marketing_touches.csv", ["touch_id"], "timestamp"),
    "nps_surveys": ("nps_surveys.csv", ["org_id", "survey_date"], None),
}


def _measure_parquet_dir(path):
    p = Path(path)
    if not p.exists():
        return {"exists": False, "parquet_files": 0, "total_bytes": 0, "partitions": []}
    pq_files = list(p.rglob("*.parquet"))
    total_bytes = sum(f.stat().st_size for f in pq_files)
    part_dirs = sorted(
        {
            str(f.parent.relative_to(p)).replace("\\", "/")
            for f in pq_files
            if f.parent != p
        }
    )
    return {
        "exists": True,
        "parquet_files": len(pq_files),
        "total_bytes": total_bytes,
        "total_kb": round(total_bytes / 1024.0, 2),
        "partitions": part_dirs,
    }


def _write_df_to_csv(df, out_csv_path, order_cols=None):
    """Exporta un DataFrame Gold chico a un unico CSV ordenado para consulta rapida y consumo."""
    if order_cols:
        df = df.orderBy(*order_cols)
    rows = df.collect()
    out_csv_path = Path(out_csv_path)
    out_csv_path.parent.mkdir(parents=True, exist_ok=True)
    cols = df.columns
    with out_csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(cols)
        for r in rows:
            vals = []
            for c in cols:
                v = r[c]
                vals.append("" if v is None else str(v))
            writer.writerow(vals)
    return len(rows)


def _capture_explain_formatted(df):
    return df._jdf.queryExecution().explainString(
        df._sc._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")
    )


def reset_datalake(config):
    """Limpia Bronze, Silver, Gold Parquet y Checkpoints sin tocar data/raw/."""
    datalake_dir = resolve_repo_path(config["paths"]["datalake_dir"], config)
    quarantine_dir = resolve_repo_path(config["paths"]["quarantine_dir"], config)

    removed = []
    if datalake_dir.exists():
        shutil.rmtree(datalake_dir)
        removed.append(str(datalake_dir))

    if quarantine_dir.exists():
        for item in quarantine_dir.iterdir():
            if item.is_dir() and item.name.endswith("_parquet"):
                shutil.rmtree(item)
                removed.append(str(item))
    return removed


def run_pyspark_streaming_to_bronze(
    spark,
    config,
    watermark_profile="replay_full",
    bronze_subdir="usage_events",
    quarantine_subdir="usage_events_stream_parquet",
    checkpoint_prefix="spark_stream",
    reset_checkpoint=False,
):
    """Structured Streaming real: Landing (*.jsonl) -> Bronze Parquet particionado + Quarantine Parquet."""
    from pyspark.sql import functions as F

    events_raw_dir = resolve_repo_path(config["paths"]["usage_events_raw_dir"], config)
    bronze_dir = resolve_repo_path(config["paths"]["bronze_dir"], config)
    quarantine_dir = resolve_repo_path(config["paths"]["quarantine_dir"], config)
    checkpoints_dir = resolve_repo_path(config["paths"]["checkpoints_dir"], config)

    max_files = int(config["streaming"].get("max_files_per_trigger", 10))
    wm_cfg = config["streaming"]["watermark_profiles"][watermark_profile]
    delay_threshold = wm_cfg["delay_threshold"]
    min_valid_cost = float(config["quality_rules"]["usage_events"].get("min_valid_cost_usd_increment", 0.0))

    bronze_out = bronze_dir / bronze_subdir
    quarantine_out = quarantine_dir / quarantine_subdir
    chk_bronze = checkpoints_dir / f"{checkpoint_prefix}_bronze_{watermark_profile}"
    chk_quarantine = checkpoints_dir / f"{checkpoint_prefix}_quarantine_{watermark_profile}"

    if reset_checkpoint:
        for d in (bronze_out, quarantine_out, chk_bronze, chk_quarantine):
            if d.exists():
                shutil.rmtree(d)

    bronze_out.parent.mkdir(parents=True, exist_ok=True)
    quarantine_out.parent.mkdir(parents=True, exist_ok=True)
    checkpoints_dir.mkdir(parents=True, exist_ok=True)

    raw_stream = (
        spark.readStream.schema(get_pyspark_schema("usage_events_raw"))
        .option("maxFilesPerTrigger", max_files)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(str(events_raw_dir))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("event_ts", F.to_timestamp(F.col("timestamp")))
        .withColumn("year", F.year(F.col("event_ts")))
        .withColumn("month", F.month(F.col("event_ts")))
        # Casteo controlado con fallback para campos numericos que pueden llegar como texto
        .withColumn("_raw_value_str", F.col("value"))
        .withColumn("value", F.col("_raw_value_str").cast("double"))
        .withColumn(
            "is_value_cast_fallback",
            F.col("_raw_value_str").isNotNull() & (F.trim(F.col("_raw_value_str")) != "") & F.col("value").isNull(),
        )
        .withColumn("cost_usd_increment", F.col("cost_usd_increment").cast("double"))
        .withColumn("carbon_kg", F.col("carbon_kg").cast("double"))
        .withColumn("genai_tokens", F.col("genai_tokens").cast("long"))
        .drop("_raw_value_str")
    )

    # Stream 1: Quarantine Parquet (corruptos, costo no numerico o costo < 0.0 USD)
    quarantine_stream = (
        raw_stream.filter(
            F.col("_corrupt_record").isNotNull()
            | F.col("cost_usd_increment").isNull()
            | (F.col("cost_usd_increment") < F.lit(min_valid_cost))
        )
        .withColumn(
            "quarantine_reason",
            F.when(F.col("_corrupt_record").isNotNull(), F.lit("CORRUPT_JSON_RECORD"))
            .when(F.col("cost_usd_increment").isNull(), F.lit("INVALID_COST_NUMBER"))
            .otherwise(F.lit("NEGATIVE_COST_INCREMENT")),
        )
        .coalesce(1)
    )
    q_query = (
        quarantine_stream.writeStream.format("parquet")
        .outputMode("append")
        .partitionBy("year", "month")
        .option("path", str(quarantine_out))
        .option("checkpointLocation", str(chk_quarantine))
        .trigger(availableNow=True)
        .start()
    )
    q_query.awaitTermination()
    q_progress = [p for p in q_query.recentProgress if p.get("numInputRows", 0) > 0]

    # Stream 2: Bronze Parquet con watermark y deduplicacion por event_id
    bronze_valid_stream = (
        raw_stream.filter(
            F.col("_corrupt_record").isNull()
            & F.col("cost_usd_increment").isNotNull()
            & (F.col("cost_usd_increment") >= F.lit(min_valid_cost))
        )
        .drop("_corrupt_record")
        .withWatermark("event_ts", delay_threshold)
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    b_query = (
        bronze_valid_stream.writeStream.format("parquet")
        .outputMode("append")
        .partitionBy("year", "month")
        .option("path", str(bronze_out))
        .option("checkpointLocation", str(chk_bronze))
        .trigger(availableNow=True)
        .start()
    )
    b_query.awaitTermination()
    b_progress = [p for p in b_query.recentProgress if p.get("numInputRows", 0) > 0]

    bronze_df = spark.read.parquet(str(bronze_out))
    bronze_stats = bronze_df.agg(
        F.count("event_id").alias("rows"),
        F.round(F.sum("cost_usd_increment"), 4).alias("total_cost_usd"),
        F.round(F.sum(F.coalesce(F.col("carbon_kg"), F.lit(0.0))), 4).alias("total_carbon_kg"),
        F.sum(F.coalesce(F.col("genai_tokens"), F.lit(0))).alias("total_genai_tokens"),
    ).collect()[0]

    quarantine_rows = spark.read.parquet(str(quarantine_out)).count() if quarantine_out.exists() else 0

    batches_detail = []
    for p in b_progress:
        ev_time = p.get("eventTime") or {}
        state_ops = p.get("stateOperators") or []
        state_rows = state_ops[0].get("numRowsTotal", 0) if state_ops else 0
        dropped_late = state_ops[0].get("numRowsDroppedByWatermark", 0) if state_ops else 0
        batches_detail.append(
            {
                "batch_id": p.get("batchId"),
                "num_input_rows": p.get("numInputRows", 0),
                "watermark": ev_time.get("watermark"),
                "min_event_time": ev_time.get("min"),
                "max_event_time": ev_time.get("max"),
                "state_store_rows": state_rows,
                "rows_dropped_by_watermark": dropped_late,
            }
        )

    return {
        "engine": f"Apache Spark Structured Streaming {spark.version}",
        "watermark_profile": watermark_profile,
        "delay_threshold": delay_threshold,
        "max_files_per_trigger": max_files,
        "bronze_path": str(bronze_out.relative_to(resolve_repo_path(".", config))).replace("\\", "/"),
        "quarantine_path": str(quarantine_out.relative_to(resolve_repo_path(".", config))).replace("\\", "/"),
        "checkpoint_location": str(chk_bronze.relative_to(resolve_repo_path(".", config))).replace("\\", "/"),
        "batches_executed_in_run": len(b_progress),
        "quarantine_batches_executed_in_run": len(q_progress),
        "total_input_rows_in_run": sum(p.get("numInputRows", 0) for p in b_progress),
        "bronze_parquet_rows": int(bronze_stats["rows"]),
        "bronze_total_cost_usd": float(bronze_stats["total_cost_usd"] or 0.0),
        "bronze_total_carbon_kg": float(bronze_stats["total_carbon_kg"] or 0.0),
        "bronze_total_genai_tokens": int(bronze_stats["total_genai_tokens"] or 0),
        "quarantine_parquet_rows": int(quarantine_rows),
        "dropped_by_watermark_total": sum(b["rows_dropped_by_watermark"] for b in batches_detail),
        "bronze_parquet_storage": _measure_parquet_dir(bronze_out),
        "quarantine_parquet_storage": _measure_parquet_dir(quarantine_out),
        "batches_progress_sample": batches_detail[:4],
    }


def run_pyspark_streaming_comparison(spark, config):
    """Ejecuta Structured Streaming real sobre 3 perfiles de watermark y verifica idempotencia por checkpoint."""
    evidence_dir = resolve_repo_path(config["paths"]["evidence_dir"], config)

    # 1. Perfil prematuro (1 hour) en carpeta de experimento
    wm_1h = run_pyspark_streaming_to_bronze(
        spark,
        config,
        watermark_profile="premature_1h",
        bronze_subdir="usage_events_exp_1h",
        quarantine_subdir="usage_events_exp_1h_parquet",
        checkpoint_prefix="spark_exp",
        reset_checkpoint=True,
    )

    # 2. Perfil p95 (1368 hours) en carpeta de experimento
    wm_p95 = run_pyspark_streaming_to_bronze(
        spark,
        config,
        watermark_profile="replay_p95",
        bronze_subdir="usage_events_exp_p95",
        quarantine_subdir="usage_events_exp_p95_parquet",
        checkpoint_prefix="spark_exp",
        reset_checkpoint=True,
    )

    # 3. Perfil productivo de replay completo (1440 hours) -> Bronze oficial usage_events
    wm_full_pass1 = run_pyspark_streaming_to_bronze(
        spark,
        config,
        watermark_profile="replay_full",
        bronze_subdir="usage_events",
        quarantine_subdir="usage_events_stream_parquet",
        checkpoint_prefix="spark_stream",
        reset_checkpoint=True,
    )

    # 4. Re-ejecucion real sobre el MISMO checkpoint sin resetear para demostrar idempotencia
    wm_full_pass2 = run_pyspark_streaming_to_bronze(
        spark,
        config,
        watermark_profile="replay_full",
        bronze_subdir="usage_events",
        quarantine_subdir="usage_events_stream_parquet",
        checkpoint_prefix="spark_stream",
        reset_checkpoint=False,
    )

    # Limpiamos las carpetas temporales de experimento para dejar data/datalake/bronze limpio con los datasets oficiales
    bronze_dir = resolve_repo_path(config["paths"]["bronze_dir"], config)
    quarantine_dir = resolve_repo_path(config["paths"]["quarantine_dir"], config)
    checkpoints_dir = resolve_repo_path(config["paths"]["checkpoints_dir"], config)
    for tmp_dir in (
        bronze_dir / "usage_events_exp_1h",
        bronze_dir / "usage_events_exp_p95",
        quarantine_dir / "usage_events_exp_1h_parquet",
        quarantine_dir / "usage_events_exp_p95_parquet",
        checkpoints_dir / "spark_exp_bronze_premature_1h",
        checkpoints_dir / "spark_exp_bronze_replay_p95",
        checkpoints_dir / "spark_exp_quarantine_premature_1h",
        checkpoints_dir / "spark_exp_quarantine_replay_p95",
    ):
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir)

    valid_total = wm_full_pass1["bronze_parquet_rows"]
    report = {
        "engine": f"Apache Spark Structured Streaming {spark.version}",
        "source_path": "data/raw/usage_events_stream/*.jsonl",
        "max_files_per_trigger": int(config["streaming"].get("max_files_per_trigger", 10)),
        "watermark_comparison_spark_real": {
            "premature_1h": {
                "delay_threshold": wm_1h["delay_threshold"],
                "batches_executed": wm_1h["batches_executed_in_run"],
                "bronze_parquet_rows": wm_1h["bronze_parquet_rows"],
                "quarantine_parquet_rows": wm_1h["quarantine_parquet_rows"],
                "dropped_by_watermark_rows": valid_total - wm_1h["bronze_parquet_rows"],
                "valid_retention_pct": round(100.0 * wm_1h["bronze_parquet_rows"] / valid_total, 2),
                "bronze_total_cost_usd": wm_1h["bronze_total_cost_usd"],
                "cost_lost_usd": round(wm_full_pass1["bronze_total_cost_usd"] - wm_1h["bronze_total_cost_usd"], 4),
            },
            "replay_p95_1368h": {
                "delay_threshold": wm_p95["delay_threshold"],
                "batches_executed": wm_p95["batches_executed_in_run"],
                "bronze_parquet_rows": wm_p95["bronze_parquet_rows"],
                "quarantine_parquet_rows": wm_p95["quarantine_parquet_rows"],
                "dropped_by_watermark_rows": valid_total - wm_p95["bronze_parquet_rows"],
                "valid_retention_pct": round(100.0 * wm_p95["bronze_parquet_rows"] / valid_total, 2),
                "bronze_total_cost_usd": wm_p95["bronze_total_cost_usd"],
            },
            "replay_full_1440h": {
                "delay_threshold": wm_full_pass1["delay_threshold"],
                "batches_executed": wm_full_pass1["batches_executed_in_run"],
                "bronze_parquet_rows": wm_full_pass1["bronze_parquet_rows"],
                "quarantine_parquet_rows": wm_full_pass1["quarantine_parquet_rows"],
                "dropped_by_watermark_rows": 0,
                "valid_retention_pct": 100.0,
                "bronze_total_cost_usd": wm_full_pass1["bronze_total_cost_usd"],
                "bronze_total_carbon_kg": wm_full_pass1["bronze_total_carbon_kg"],
                "bronze_total_genai_tokens": wm_full_pass1["bronze_total_genai_tokens"],
                "bronze_path": wm_full_pass1["bronze_path"],
                "quarantine_path": wm_full_pass1["quarantine_path"],
                "bronze_parquet_storage": wm_full_pass1["bronze_parquet_storage"],
                "quarantine_parquet_storage": wm_full_pass1["quarantine_parquet_storage"],
            },
        },
        "checkpoint_idempotency_spark_real": {
            "checkpoint_location": wm_full_pass1["checkpoint_location"],
            "pass1_batches_executed": wm_full_pass1["batches_executed_in_run"],
            "pass2_batches_executed": wm_full_pass2["batches_executed_in_run"],
            "pass1_bronze_rows": wm_full_pass1["bronze_parquet_rows"],
            "pass2_bronze_rows": wm_full_pass2["bronze_parquet_rows"],
            "pass1_cost_usd": wm_full_pass1["bronze_total_cost_usd"],
            "pass2_cost_usd": wm_full_pass2["bronze_total_cost_usd"],
            "is_checkpoint_idempotent": (
                wm_full_pass2["batches_executed_in_run"] == 0
                and wm_full_pass1["bronze_parquet_rows"] == wm_full_pass2["bronze_parquet_rows"]
                and abs(wm_full_pass1["bronze_total_cost_usd"] - wm_full_pass2["bronze_total_cost_usd"]) < 1e-6
            ),
        },
        "replay_full_batches_sample": wm_full_pass1["batches_progress_sample"],
        "premature_1h_batches_sample": wm_1h["batches_progress_sample"],
    }

    evidence_dir.mkdir(parents=True, exist_ok=True)
    (evidence_dir / "spark_streaming_resumen.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    return report


def run_pyspark_bronze_batch(spark, config):
    """Ingesta batch real de los 7 maestros CSV desde Landing hacia Bronze Parquet fisico."""
    from pyspark.sql import functions as F

    raw_dir = resolve_repo_path(config["paths"]["raw_dir"], config)
    bronze_dir = resolve_repo_path(config["paths"]["bronze_dir"], config)
    bronze_dir.mkdir(parents=True, exist_ok=True)

    bronze_summary = {}
    for name, (filename, dedupe_cols, time_col) in CSV_SOURCES.items():
        df = (
            spark.read.schema(get_pyspark_schema(name))
            .option("header", "true")
            .csv(str(raw_dir / filename))
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_source_file", F.input_file_name())
            .dropDuplicates(dedupe_cols)
        )
        out_path = bronze_dir / name
        if time_col:
            ts_parsed = F.to_timestamp(F.col(time_col))
            df = (
                df.withColumn("year", F.year(ts_parsed))
                .withColumn("month", F.month(ts_parsed))
                .repartition("year", "month")
            )
            df.write.mode("overwrite").partitionBy("year", "month").parquet(str(out_path))
        else:
            df.coalesce(1).write.mode("overwrite").parquet(str(out_path))

        row_count = spark.read.parquet(str(out_path)).count()
        bronze_summary[name] = {
            "rows": int(row_count),
            "partitioned_by": ["year", "month"] if time_col else [],
            "storage": _measure_parquet_dir(out_path),
        }

    return bronze_summary


def run_pyspark_silver(spark, config):
    """Transforma Bronze Parquet -> Silver Parquet + Quarantine Parquet con MAD temporal sin data leakage."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import BooleanType, StringType, StructField, StructType

    bronze_dir = resolve_repo_path(config["paths"]["bronze_dir"], config)
    silver_dir = resolve_repo_path(config["paths"]["silver_dir"], config)
    quarantine_dir = resolve_repo_path(config["paths"]["quarantine_dir"], config)
    silver_dir.mkdir(parents=True, exist_ok=True)

    # 1. customers_orgs
    b_orgs = spark.read.parquet(str(bronze_dir / "customers_orgs"))
    orgs_nps_audit = b_orgs.filter(
        F.col("nps_score").isNotNull() & ((F.col("nps_score") < -100.0) | (F.col("nps_score") > 100.0))
    ).select(
        F.trim("org_id").alias("org_id"),
        F.col("nps_score").alias("raw_nps_score"),
        F.lit("NPS_OUT_OF_RANGE_100").alias("audit_reason"),
    )
    orgs_nps_audit.coalesce(1).write.mode("overwrite").parquet(str(quarantine_dir / "customers_orgs_nps_audit_parquet"))

    silver_orgs = (
        b_orgs.withColumn("org_id", F.trim(F.col("org_id")))
        .withColumn("org_name", F.trim(F.col("org_name")))
        .withColumn("plan", F.lower(F.trim(F.col("plan_tier"))))
        .withColumn("industry", F.lower(F.trim(F.col("industry"))))
        .withColumn("hq_region", F.lower(F.trim(F.col("hq_region"))))
        .withColumn("lifecycle_stage", F.lower(F.trim(F.col("lifecycle_stage"))))
        .withColumn("marketing_source", F.lower(F.trim(F.col("marketing_source"))))
        .withColumn("signup_date", F.to_date(F.col("signup_date")))
        .withColumn(
            "nps_score",
            F.when((F.col("nps_score") >= -100.0) & (F.col("nps_score") <= 100.0), F.col("nps_score")).otherwise(
                F.lit(None).cast("double")
            ),
        )
    )
    silver_orgs.coalesce(1).write.mode("overwrite").parquet(str(silver_dir / "customers_orgs"))

    # 2. resources (conservando prefijos res_ y org_ y nombres snake_case)
    tags_schema = StructType(
        [
            StructField("env", StringType(), True),
            StructField("pii", BooleanType(), True),
            StructField("cost_center", StringType(), True),
            StructField("costcenter", StringType(), True),
            StructField("team", StringType(), True),
            StructField("backup", StringType(), True),
        ]
    )
    b_res = spark.read.parquet(str(bronze_dir / "resources"))
    silver_resources = (
        b_res.withColumn("resource_id", F.trim(F.col("resource_id")))
        .withColumn("org_id", F.trim(F.col("org_id")))
        .withColumn("service", F.lower(F.trim(F.col("service"))))
        .withColumn("region", F.lower(F.trim(F.col("region"))))
        .withColumn("created_at", F.to_date(F.col("created_at")))
        .withColumn("state", F.lower(F.trim(F.col("state"))))
        .withColumn("_tags", F.from_json(F.col("tags_json"), tags_schema))
        .withColumn("env", F.coalesce(F.col("_tags.env"), F.lit("Sin Especificar")))
        .withColumn("pii", F.coalesce(F.col("_tags.pii"), F.lit(False)))
        .withColumn(
            "costcenter",
            F.coalesce(F.col("_tags.cost_center"), F.col("_tags.costcenter"), F.lit("Sin Asignar")),
        )
        .withColumn("team", F.coalesce(F.col("_tags.team"), F.lit("Sin Asignar")))
        .withColumn(
            "backup",
            F.lower(F.coalesce(F.col("_tags.backup"), F.lit("false"))).isin(
                "true", "1", "yes", "daily", "weekly", "enabled"
            ),
        )
        .drop("tags_json", "_tags")
    )
    silver_resources.coalesce(1).write.mode("overwrite").parquet(str(silver_dir / "resources"))

    # 3. billing_monthly (creditos nulos -> 0, conversion a USD, notas de credito preservadas)
    b_bill = spark.read.parquet(str(bronze_dir / "billing_monthly"))
    silver_billing = (
        b_bill.withColumn("invoice_id", F.trim(F.col("invoice_id")))
        .withColumn("org_id", F.trim(F.col("org_id")))
        .withColumn("year_month", F.substring(F.trim(F.col("month")), 1, 7))
        .withColumn("month", F.to_date(F.concat(F.col("year_month"), F.lit("-01"))))
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))
        .withColumn("is_credits_imputed", F.col("credits").isNull())
        .withColumn("credits", F.coalesce(F.col("credits"), F.lit(0.0)))
        .withColumn("subtotal", F.coalesce(F.col("subtotal"), F.lit(0.0)))
        .withColumn("taxes", F.coalesce(F.col("taxes"), F.lit(0.0)))
        .withColumn("exchange_rate_to_usd", F.coalesce(F.col("exchange_rate_to_usd"), F.lit(1.0)))
        .withColumn("subtotal_usd", F.round(F.col("subtotal") * F.col("exchange_rate_to_usd"), 2))
        .withColumn("credits_usd", F.round(F.col("credits") * F.col("exchange_rate_to_usd"), 2))
        .withColumn("taxes_usd", F.round(F.col("taxes") * F.col("exchange_rate_to_usd"), 2))
        .withColumn(
            "net_billed_usd",
            F.round(F.col("subtotal_usd") - F.col("credits_usd") + F.col("taxes_usd"), 2),
        )
        .withColumn("is_credit_note", F.col("subtotal") < F.lit(0.0))
    )
    silver_billing.coalesce(1).write.mode("overwrite").parquet(str(silver_dir / "billing_monthly"))

    # 4. support_tickets (CSAT invalido o en tickets abiertos -> NULL + auditoria)
    b_tkt = spark.read.parquet(str(bronze_dir / "support_tickets"))
    tkt_parsed = (
        b_tkt.withColumn("ticket_id", F.trim(F.col("ticket_id")))
        .withColumn("org_id", F.trim(F.col("org_id")))
        .withColumn("category", F.lower(F.trim(F.col("category"))))
        .withColumn("severity", F.lower(F.trim(F.col("severity"))))
        .withColumn("created_ts", F.to_timestamp(F.col("created_at")))
        .withColumn("resolved_ts", F.to_timestamp(F.col("resolved_at")))
        .withColumn("ticket_date", F.to_date(F.col("created_ts")))
        .withColumn("year_month", F.date_format(F.col("created_ts"), "yyyy-MM"))
        .withColumn("is_open", F.col("resolved_ts").isNull())
        .withColumn(
            "resolution_hours",
            F.when(
                F.col("resolved_ts").isNotNull() & (F.col("resolved_ts") >= F.col("created_ts")),
                F.round((F.unix_timestamp("resolved_ts") - F.unix_timestamp("created_ts")) / 3600.0, 2),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "_csat_audit_reason",
            F.when(F.col("csat").isNotNull() & ((F.col("csat") < 1.0) | (F.col("csat") > 5.0)), F.lit("CSAT_OUT_OF_RANGE"))
            .when(F.col("csat").isNotNull() & F.col("resolved_ts").isNull(), F.lit("CSAT_ON_UNRESOLVED_TICKET"))
            .otherwise(F.lit(None).cast("string")),
        )
    )
    tkt_csat_audit = tkt_parsed.filter(F.col("_csat_audit_reason").isNotNull()).select(
        "ticket_id",
        "org_id",
        F.col("csat").alias("raw_csat"),
        "resolved_at",
        F.col("_csat_audit_reason").alias("audit_reason"),
    )
    tkt_csat_audit.coalesce(1).write.mode("overwrite").parquet(str(quarantine_dir / "support_tickets_csat_audit_parquet"))

    silver_tickets = tkt_parsed.withColumn(
        "csat",
        F.when(F.col("_csat_audit_reason").isNull(), F.col("csat")).otherwise(F.lit(None).cast("double")),
    ).drop("_csat_audit_reason")
    silver_tickets.repartition("year", "month").write.mode("overwrite").partitionBy("year", "month").parquet(
        str(silver_dir / "support_tickets")
    )

    # 5. users (last_login < created_at -> NULL + auditoria; email nunca pasa a Gold/Cassandra)
    b_users = spark.read.parquet(str(bronze_dir / "users"))
    u_parsed = (
        b_users.withColumn("user_id", F.trim(F.col("user_id")))
        .withColumn("org_id", F.trim(F.col("org_id")))
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("role", F.lower(F.trim(F.col("role"))))
        .withColumn("created_ts", F.to_timestamp(F.col("created_at")))
        .withColumn("last_login_ts", F.to_timestamp(F.col("last_login")))
        .withColumn(
            "is_login_inconsistent",
            F.col("last_login_ts").isNotNull() & (F.col("last_login_ts") < F.col("created_ts")),
        )
    )
    u_login_audit = u_parsed.filter(F.col("is_login_inconsistent")).select(
        "user_id",
        "org_id",
        "created_at",
        F.col("last_login").alias("raw_last_login"),
        F.lit("LAST_LOGIN_BEFORE_CREATED_AT").alias("audit_reason"),
    )
    u_login_audit.coalesce(1).write.mode("overwrite").parquet(str(quarantine_dir / "users_login_audit_parquet"))

    silver_users = u_parsed.withColumn(
        "last_login",
        F.when(F.col("is_login_inconsistent"), F.lit(None).cast("string")).otherwise(F.col("last_login")),
    ).withColumn(
        "last_login_ts",
        F.when(F.col("is_login_inconsistent"), F.lit(None).cast("timestamp")).otherwise(F.col("last_login_ts")),
    )
    silver_users.coalesce(1).write.mode("overwrite").parquet(str(silver_dir / "users"))

    # 6. marketing_touches y nps_surveys
    b_mkt = spark.read.parquet(str(bronze_dir / "marketing_touches"))
    silver_mkt = (
        b_mkt.withColumn("touch_id", F.trim(F.col("touch_id")))
        .withColumn("org_id", F.trim(F.col("org_id")))
        .withColumn("channel", F.lower(F.trim(F.col("channel"))))
        .withColumn("mes", F.substring(F.trim(F.col("timestamp")), 1, 7))
    )
    silver_mkt.repartition("year", "month").write.mode("overwrite").partitionBy("year", "month").parquet(
        str(silver_dir / "marketing_touches")
    )

    b_nps = spark.read.parquet(str(bronze_dir / "nps_surveys"))
    nps_empty = b_nps.filter(F.col("nps_score").isNull() & (F.col("comment").isNull() | (F.trim("comment") == ""))).withColumn(
        "quarantine_reason", F.lit("EMPTY_SURVEY_SCORE_AND_COMMENT")
    )
    nps_empty.coalesce(1).write.mode("overwrite").parquet(str(quarantine_dir / "nps_surveys_parquet"))

    silver_nps = (
        b_nps.filter(F.col("nps_score").isNotNull() | (F.col("comment").isNotNull() & (F.trim("comment") != "")))
        .withColumn("org_id", F.trim(F.col("org_id")))
        .withColumn("survey_date", F.to_date(F.col("survey_date")))
        .withColumn(
            "is_outlier",
            F.col("nps_score").isNotNull() & ((F.col("nps_score") <= -20.0) | (F.col("nps_score") >= 80.0)),
        )
    )
    silver_nps.coalesce(1).write.mode("overwrite").parquet(str(silver_dir / "nps_surveys"))

    # 7. usage_events desde Bronze Parquet (escrito por Structured Streaming)
    anom_cfg = config["quality_rules"]["usage_events"]["anomaly_detection"]
    mad_thr = float(anom_cfg["mad_modified_zscore_threshold"])
    mad_k = float(anom_cfg["mad_normal_consistency_constant"])
    z_thr = float(anom_cfg["classic_zscore_threshold"])
    min_hist = int(anom_cfg.get("temporal_min_history_events", 30))

    b_events = spark.read.parquet(str(bronze_dir / "usage_events"))
    clean_events = (
        b_events.dropDuplicates(["event_id"])
        .withColumn("service", F.lower(F.trim(F.col("service"))))
        .withColumn("region", F.lower(F.trim(F.col("region"))))
        .withColumn("metric", F.lower(F.trim(F.col("metric"))))
        .withColumn("usage_date", F.to_date(F.col("event_ts")))
        .withColumn("year_month", F.date_format(F.col("event_ts"), "yyyy-MM"))
        .withColumn("is_value_null", F.col("value").isNull())
        .withColumn("is_unit_imputed", F.col("unit").isNull() | (F.trim(F.col("unit")) == ""))
        .withColumn(
            "unit",
            F.when(~F.col("is_unit_imputed"), F.trim(F.col("unit")))
            .when(F.col("metric") == "cpu_hours", F.lit("hours"))
            .when(F.col("metric") == "requests", F.lit("count"))
            .when(F.col("metric") == "storage_gb_hours", F.lit("gb_hours"))
            .otherwise(F.lit("unknown")),
        )
    )

    # 7a. Comparacion global: MAD global (> 3.5) y Z-Score clasico (> 3.0) por (service, metric)
    w_sm = Window.partitionBy("service", "metric")
    events_global_stats = (
        clean_events.withColumn("_g_med", F.percentile_approx("cost_usd_increment", 0.5, 10000).over(w_sm))
        .withColumn("_g_abs_dev", F.abs(F.col("cost_usd_increment") - F.col("_g_med")))
        .withColumn("_g_mad", F.percentile_approx("_g_abs_dev", 0.5, 10000).over(w_sm))
        .withColumn("_g_mean", F.avg("cost_usd_increment").over(w_sm))
        .withColumn("_g_std", F.stddev_pop("cost_usd_increment").over(w_sm))
        .withColumn(
            "mad_modified_zscore",
            F.when(F.col("_g_mad") > 1e-12, F.round(F.lit(mad_k) * F.col("_g_abs_dev") / F.col("_g_mad"), 4)).otherwise(
                F.lit(0.0)
            ),
        )
        .withColumn(
            "classic_zscore",
            F.when(
                F.col("_g_std") > 1e-12,
                F.round((F.col("cost_usd_increment") - F.col("_g_mean")) / F.col("_g_std"), 4),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("is_mad_spike", F.col("mad_modified_zscore") > F.lit(mad_thr))
        .withColumn("is_zscore_spike", F.col("classic_zscore") > F.lit(z_thr))
        .drop("_g_med", "_g_abs_dev", "_g_mad", "_g_mean", "_g_std")
    )

    # 7b. Deteccion temporal sin data leakage: baseline por (service, metric, usage_date) usando SOLO dias previos (hist_date < usage_date)
    dates_sm = clean_events.select("service", "metric", "usage_date").distinct()
    hist_base = clean_events.select(
        F.col("service").alias("_h_svc"),
        F.col("metric").alias("_h_met"),
        F.col("usage_date").alias("_h_date"),
        F.col("cost_usd_increment").alias("_h_cost"),
    )
    past_pairs = dates_sm.join(
        hist_base,
        (dates_sm["service"] == hist_base["_h_svc"])
        & (dates_sm["metric"] == hist_base["_h_met"])
        & (hist_base["_h_date"] < dates_sm["usage_date"]),
        how="left",
    )
    past_medians = past_pairs.groupBy("service", "metric", "usage_date").agg(
        F.count("_h_cost").alias("temporal_hist_count"),
        F.percentile_approx("_h_cost", 0.5, 10000).alias("temporal_hist_median"),
    )
    past_mads = (
        past_pairs.join(F.broadcast(past_medians), on=["service", "metric", "usage_date"], how="inner")
        .withColumn("_h_abs_dev", F.abs(F.col("_h_cost") - F.col("temporal_hist_median")))
        .groupBy("service", "metric", "usage_date")
        .agg(
            F.first("temporal_hist_count").alias("temporal_hist_count"),
            F.first("temporal_hist_median").alias("temporal_hist_median"),
            F.percentile_approx("_h_abs_dev", 0.5, 10000).alias("temporal_hist_mad"),
        )
    )

    events_with_anomalies = (
        events_global_stats.join(F.broadcast(past_mads), on=["service", "metric", "usage_date"], how="left")
        .withColumn("temporal_hist_count", F.coalesce(F.col("temporal_hist_count"), F.lit(0)))
        .withColumn("is_temporal_warmup", F.col("temporal_hist_count") < F.lit(min_hist))
        .withColumn(
            "temporal_mad_zscore",
            F.when(
                (~F.col("is_temporal_warmup")) & (F.col("temporal_hist_mad") > 1e-12),
                F.round(
                    F.lit(mad_k) * F.abs(F.col("cost_usd_increment") - F.col("temporal_hist_median")) / F.col("temporal_hist_mad"),
                    4,
                ),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "is_temporal_mad_spike",
            F.col("temporal_mad_zscore").isNotNull() & (F.col("temporal_mad_zscore") > F.lit(mad_thr)),
        )
    )

    # 7c. Enriquecimiento con F.broadcast() sobre dimensiones chicas
    enriched_events = (
        events_with_anomalies.join(
            F.broadcast(silver_orgs.select("org_id", "org_name", "plan", "industry", "lifecycle_stage", "nps_score")),
            on="org_id",
            how="left",
        )
        .join(
            F.broadcast(
                silver_resources.select(
                    "resource_id",
                    F.col("state").alias("resource_state"),
                    "env",
                    "costcenter",
                    "team",
                    "pii",
                    "backup",
                )
            ),
            on="resource_id",
            how="left",
        )
        .repartition("year", "month")
        .sortWithinPartitions("service", "org_id")
    )

    silver_explain = _capture_explain_formatted(enriched_events)
    enriched_events.write.mode("overwrite").partitionBy("year", "month").parquet(str(silver_dir / "usage_events"))

    ev_silver_read = spark.read.parquet(str(silver_dir / "usage_events"))
    ev_audit = ev_silver_read.agg(
        F.count("event_id").alias("valid_events"),
        F.sum(F.when(F.col("org_name").isNotNull(), 1).otherwise(0)).alias("org_matches"),
        F.sum(F.when(F.col("resource_state").isNotNull(), 1).otherwise(0)).alias("res_matches"),
        F.sum(F.when(F.col("is_unit_imputed"), 1).otherwise(0)).alias("unit_imputed"),
        F.sum(F.when(F.col("is_value_null"), 1).otherwise(0)).alias("value_null"),
        F.sum(F.when(F.col("is_temporal_warmup"), 1).otherwise(0)).alias("temporal_warmup_events"),
        F.sum(F.when(F.col("is_temporal_mad_spike"), 1).otherwise(0)).alias("temporal_mad_spikes"),
        F.sum(F.when(F.col("is_mad_spike"), 1).otherwise(0)).alias("global_mad_spikes"),
        F.sum(F.when(F.col("is_zscore_spike"), 1).otherwise(0)).alias("classic_zscore_spikes"),
        F.sum(F.when(F.col("is_temporal_mad_spike") & F.col("is_mad_spike"), 1).otherwise(0)).alias("both_temporal_and_global_mad"),
    ).collect()[0]

    return {
        "silver_counts": {
            "usage_events": int(ev_audit["valid_events"]),
            "customers_orgs": int(spark.read.parquet(str(silver_dir / "customers_orgs")).count()),
            "resources": int(spark.read.parquet(str(silver_dir / "resources")).count()),
            "billing_monthly": int(spark.read.parquet(str(silver_dir / "billing_monthly")).count()),
            "support_tickets": int(spark.read.parquet(str(silver_dir / "support_tickets")).count()),
            "users": int(spark.read.parquet(str(silver_dir / "users")).count()),
            "marketing_touches": int(spark.read.parquet(str(silver_dir / "marketing_touches")).count()),
            "nps_surveys": int(spark.read.parquet(str(silver_dir / "nps_surveys")).count()),
        },
        "quarantine_parquet_counts": {
            "usage_events_negative_cost": int(
                spark.read.parquet(str(quarantine_dir / "usage_events_stream_parquet")).count()
            ),
            "nps_surveys_empty": int(spark.read.parquet(str(quarantine_dir / "nps_surveys_parquet")).count()),
            "support_tickets_csat_audit": int(
                spark.read.parquet(str(quarantine_dir / "support_tickets_csat_audit_parquet")).count()
            ),
            "users_login_audit": int(spark.read.parquet(str(quarantine_dir / "users_login_audit_parquet")).count()),
            "customers_orgs_nps_audit": int(
                spark.read.parquet(str(quarantine_dir / "customers_orgs_nps_audit_parquet")).count()
            ),
        },
        "referential_integrity_spark": {
            "valid_events": int(ev_audit["valid_events"]),
            "org_join_match_pct": round(100.0 * int(ev_audit["org_matches"]) / int(ev_audit["valid_events"]), 2),
            "resource_join_match_pct": round(100.0 * int(ev_audit["res_matches"]) / int(ev_audit["valid_events"]), 2),
            "unit_imputed_count": int(ev_audit["unit_imputed"]),
            "value_null_preserved_count": int(ev_audit["value_null"]),
        },
        "anomaly_detection_comparison": {
            "grouping_grain": ["service", "metric"],
            "temporal_method": "Past-only MAD (hist.usage_date < curr.usage_date, min 30 eventos previos, umbral > 3.5)",
            "temporal_warmup_events": int(ev_audit["temporal_warmup_events"]),
            "temporal_mad_spikes": int(ev_audit["temporal_mad_spikes"]),
            "global_mad_spikes": int(ev_audit["global_mad_spikes"]),
            "classic_zscore_spikes": int(ev_audit["classic_zscore_spikes"]),
            "overlap_temporal_and_global_mad": int(ev_audit["both_temporal_and_global_mad"]),
        },
        "silver_usage_events_storage": _measure_parquet_dir(silver_dir / "usage_events"),
        "silver_explain_formatted": silver_explain,
    }


def run_pyspark_gold(spark, config):
    """Genera los 6 marts Gold obligatorios desde Silver Parquet -> Gold Parquet + CSV de referencia."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    silver_dir = resolve_repo_path(config["paths"]["silver_dir"], config)
    gold_pq_dir = resolve_repo_path(config["paths"]["gold_parquet_dir"], config)
    gold_csv_dir = resolve_repo_path(config["paths"]["gold_dir"], config)
    gold_pq_dir.mkdir(parents=True, exist_ok=True)
    gold_csv_dir.mkdir(parents=True, exist_ok=True)

    ev = spark.read.parquet(str(silver_dir / "usage_events"))
    orgs = spark.read.parquet(str(silver_dir / "customers_orgs"))
    bill = spark.read.parquet(str(silver_dir / "billing_monthly"))
    tkt = spark.read.parquet(str(silver_dir / "support_tickets"))
    usr = spark.read.parquet(str(silver_dir / "users"))

    # 1. Mart Q1 (FinOps diario): org_daily_usage_by_service / finops_org_service_daily
    finops_daily = (
        ev.groupBy("org_id", "org_name", "plan", "year_month", "usage_date", "year", "month", "service")
        .agg(
            F.count("event_id").alias("events_count"),
            F.round(
                F.sum(F.when(F.col("metric") == "requests", F.coalesce(F.col("value"), F.lit(0.0))).otherwise(F.lit(0.0))),
                4,
            ).alias("requests_total"),
            F.round(
                F.sum(F.when(F.col("metric") == "cpu_hours", F.coalesce(F.col("value"), F.lit(0.0))).otherwise(F.lit(0.0))),
                4,
            ).alias("cpu_hours_total"),
            F.round(
                F.sum(
                    F.when(F.col("metric") == "storage_gb_hours", F.coalesce(F.col("value"), F.lit(0.0))).otherwise(
                        F.lit(0.0)
                    )
                ),
                4,
            ).alias("storage_gb_hours_total"),
            F.round(F.sum(F.coalesce(F.col("value"), F.lit(0.0))), 4).alias("total_usage_value"),
            F.round(F.sum("cost_usd_increment"), 4).alias("total_cost_usd"),
            F.round(F.sum(F.coalesce(F.col("carbon_kg"), F.lit(0.0))), 4).alias("total_carbon_kg"),
            F.sum(F.coalesce(F.col("genai_tokens"), F.lit(0))).alias("total_genai_tokens"),
            F.sum(F.when(F.col("is_mad_spike"), 1).otherwise(0)).alias("mad_spike_count"),
            F.sum(F.when(F.col("is_temporal_mad_spike"), 1).otherwise(0)).alias("temporal_mad_spike_count"),
            F.sum(F.when(F.col("is_zscore_spike"), 1).otherwise(0)).alias("zscore_spike_count"),
        )
        .repartition("year", "month")
    )
    gold_explain = _capture_explain_formatted(finops_daily)
    finops_daily.write.mode("overwrite").partitionBy("year", "month").parquet(
        str(gold_pq_dir / "finops_org_service_daily")
    )
    _write_df_to_csv(
        spark.read.parquet(str(gold_pq_dir / "finops_org_service_daily")),
        gold_csv_dir / "finops_org_service_daily.csv",
        ["org_id", "usage_date", "service"],
    )

    # 2. Mart Q2 (Top-N servicios ultimos 14 dias por organizacion): top_services_14d_by_org
    max_date_row = ev.agg(F.max("usage_date").alias("max_d")).collect()[0]
    max_usage_date = max_date_row["max_d"]
    ev_14d = ev.filter(F.col("usage_date") >= F.date_sub(F.lit(max_usage_date), 13))
    org_14d_totals = ev_14d.groupBy("org_id").agg(F.sum("cost_usd_increment").alias("_org_14d_cost"))
    w_rank = Window.partitionBy("org_id").orderBy(F.col("total_cost_14d_usd").desc(), F.col("service").asc())
    top_services_14d = (
        ev_14d.groupBy("org_id", "org_name", "plan", "service")
        .agg(
            F.count("event_id").alias("events_14d_count"),
            F.round(
                F.sum(F.when(F.col("metric") == "requests", F.coalesce(F.col("value"), F.lit(0.0))).otherwise(F.lit(0.0))),
                4,
            ).alias("requests_14d_total"),
            F.round(F.sum("cost_usd_increment"), 4).alias("total_cost_14d_usd"),
            F.round(F.sum(F.coalesce(F.col("carbon_kg"), F.lit(0.0))), 4).alias("total_carbon_14d_kg"),
        )
        .join(F.broadcast(org_14d_totals), on="org_id", how="left")
        .withColumn("window_start_date", F.date_sub(F.lit(max_usage_date), 13))
        .withColumn("window_end_date", F.lit(max_usage_date))
        .withColumn(
            "cost_share_pct",
            F.when(F.col("_org_14d_cost") > 0, F.round(100.0 * F.col("total_cost_14d_usd") / F.col("_org_14d_cost"), 2)).otherwise(
                F.lit(0.0)
            ),
        )
        .withColumn("service_rank", F.row_number().over(w_rank))
        .drop("_org_14d_cost")
    )
    top_services_14d.coalesce(1).write.mode("overwrite").parquet(str(gold_pq_dir / "top_services_14d_by_org"))
    _write_df_to_csv(
        spark.read.parquet(str(gold_pq_dir / "top_services_14d_by_org")),
        gold_csv_dir / "top_services_14d_by_org.csv",
        ["org_id", "service_rank", "service"],
    )

    # 3. Mart Q3 (Soporte diario por organizacion y severidad): tickets_by_org_date
    tkt_enriched = tkt.join(F.broadcast(orgs.select("org_id", "org_name", "plan")), on="org_id", how="left")
    tickets_by_org_date = (
        tkt_enriched.groupBy("org_id", "org_name", "plan", "year_month", "ticket_date", "year", "month", "severity")
        .agg(
            F.count("ticket_id").alias("total_tickets"),
            F.sum(F.when(F.col("severity") == "critical", 1).otherwise(0)).alias("critical_tickets"),
            F.sum(F.when(F.col("is_open"), 1).otherwise(0)).alias("open_tickets"),
            F.sum(F.when(~F.col("is_open"), 1).otherwise(0)).alias("resolved_tickets"),
            F.sum(F.when(F.col("sla_breached"), 1).otherwise(0)).alias("sla_breached_count"),
            F.round(F.avg("resolution_hours"), 2).alias("avg_resolution_hours"),
            F.round(F.avg("csat"), 2).alias("avg_valid_csat"),
            F.count("csat").alias("valid_csat_count"),
        )
        .withColumn(
            "sla_breach_rate_pct",
            F.round(100.0 * F.col("sla_breached_count") / F.col("total_tickets"), 2),
        )
        .repartition("year", "month")
    )
    tickets_by_org_date.write.mode("overwrite").partitionBy("year", "month").parquet(
        str(gold_pq_dir / "tickets_by_org_date")
    )
    _write_df_to_csv(
        spark.read.parquet(str(gold_pq_dir / "tickets_by_org_date")),
        gold_csv_dir / "tickets_by_org_date.csv",
        ["org_id", "ticket_date", "severity"],
    )

    # Mart auxiliar de soporte agregado por severidad y categoria (compatibilidad E2)
    support_sla_sev = (
        tkt_enriched.groupBy("org_id", "org_name", "plan", "severity", "category")
        .agg(
            F.count("ticket_id").alias("total_tickets"),
            F.sum(F.when(F.col("is_open"), 1).otherwise(0)).alias("open_tickets"),
            F.sum(F.when(~F.col("is_open"), 1).otherwise(0)).alias("resolved_tickets"),
            F.sum(F.when(F.col("sla_breached"), 1).otherwise(0)).alias("sla_breached_count"),
            F.round(F.avg("resolution_hours"), 2).alias("avg_resolution_hours"),
            F.round(F.avg("csat"), 2).alias("avg_valid_csat"),
            F.count("csat").alias("valid_csat_count"),
        )
        .withColumn(
            "sla_breach_rate_pct",
            F.round(100.0 * F.col("sla_breached_count") / F.col("total_tickets"), 2),
        )
    )
    support_sla_sev.coalesce(1).write.mode("overwrite").parquet(str(gold_pq_dir / "support_org_sla_severity"))
    _write_df_to_csv(
        spark.read.parquet(str(gold_pq_dir / "support_org_sla_severity")),
        gold_csv_dir / "support_org_sla_severity.csv",
        ["org_id", "severity", "category"],
    )

    # 4. Mart Q4 (Revenue mensual en USD con creditos e impuestos): revenue_by_org_month
    monthly_ev_cost = ev.groupBy("org_id", "year_month").agg(
        F.count("event_id").alias("usage_events_count"),
        F.round(F.sum("cost_usd_increment"), 4).alias("usage_events_cost_usd"),
    )
    revenue_by_org_month = (
        bill.join(F.broadcast(orgs.select("org_id", "org_name", "plan", "lifecycle_stage")), on="org_id", how="left")
        .join(monthly_ev_cost, on=["org_id", "year_month"], how="left")
        .select(
            "org_id",
            "org_name",
            "plan",
            "lifecycle_stage",
            "year_month",
            F.col("month").alias("billing_month_date"),
            "invoice_id",
            "currency",
            "exchange_rate_to_usd",
            "subtotal_usd",
            "credits_usd",
            "taxes_usd",
            "net_billed_usd",
            "is_credits_imputed",
            "is_credit_note",
            F.coalesce(F.col("usage_events_count"), F.lit(0)).alias("usage_events_count"),
            F.coalesce(F.col("usage_events_cost_usd"), F.lit(0.0)).alias("usage_events_cost_usd"),
        )
    )
    revenue_by_org_month.coalesce(1).write.mode("overwrite").parquet(str(gold_pq_dir / "revenue_by_org_month"))
    _write_df_to_csv(
        spark.read.parquet(str(gold_pq_dir / "revenue_by_org_month")),
        gold_csv_dir / "revenue_by_org_month.csv",
        ["org_id", "year_month"],
    )

    # Mart mensual FinOps por servicio (cruzado con facturacion)
    finops_monthly = (
        ev.groupBy("org_id", "org_name", "plan", "year_month", "service")
        .agg(
            F.count("event_id").alias("events_count"),
            F.round(F.sum("cost_usd_increment"), 4).alias("total_cost_usd"),
            F.round(F.sum(F.coalesce(F.col("value"), F.lit(0.0))), 4).alias("total_usage_value"),
            F.round(F.sum(F.coalesce(F.col("carbon_kg"), F.lit(0.0))), 4).alias("total_carbon_kg"),
            F.sum(F.coalesce(F.col("genai_tokens"), F.lit(0))).alias("total_genai_tokens"),
            F.sum(F.when(F.col("is_mad_spike"), 1).otherwise(0)).alias("mad_spike_count"),
            F.sum(F.when(F.col("is_temporal_mad_spike"), 1).otherwise(0)).alias("temporal_mad_spike_count"),
            F.sum(F.when(F.col("is_zscore_spike"), 1).otherwise(0)).alias("zscore_spike_count"),
        )
        .join(
            bill.select(
                "org_id",
                "year_month",
                F.col("net_billed_usd").alias("org_month_net_billed_usd"),
                F.col("subtotal_usd").alias("org_month_subtotal_usd"),
            ),
            on=["org_id", "year_month"],
            how="left",
        )
    )
    finops_monthly.coalesce(1).write.mode("overwrite").parquet(str(gold_pq_dir / "finops_org_service_monthly"))
    _write_df_to_csv(
        spark.read.parquet(str(gold_pq_dir / "finops_org_service_monthly")),
        gold_csv_dir / "finops_org_service_monthly.csv",
        ["org_id", "year_month", "service"],
    )

    # 5. Mart Q5 (Producto / GenAI diario): product_genai_adoption_daily / genai_tokens_by_org_date
    active_users = usr.filter(F.col("active")).groupBy("org_id").agg(F.count("user_id").alias("active_users_count"))
    product_genai = (
        ev.groupBy("org_id", "org_name", "plan", "lifecycle_stage", "year_month", "usage_date", "year", "month")
        .agg(
            F.count("event_id").alias("total_events"),
            F.sum(F.when(F.col("service") == "genai", 1).otherwise(0)).alias("genai_events"),
            F.sum(F.when(F.col("service") == "genai", F.coalesce(F.col("genai_tokens"), F.lit(0))).otherwise(0)).alias(
                "genai_tokens_total"
            ),
            F.round(
                F.sum(F.when(F.col("service") == "genai", F.col("cost_usd_increment")).otherwise(0.0)), 4
            ).alias("genai_cost_usd"),
            F.round(F.sum("cost_usd_increment"), 4).alias("total_org_cost_usd"),
            F.first("nps_score").alias("org_header_nps"),
        )
        .join(F.broadcast(active_users), on="org_id", how="left")
        .withColumn("active_users_count", F.coalesce(F.col("active_users_count"), F.lit(0)))
        .withColumn(
            "genai_cost_share_pct",
            F.when(F.col("total_org_cost_usd") > 0, F.round(100.0 * F.col("genai_cost_usd") / F.col("total_org_cost_usd"), 2)).otherwise(
                F.lit(0.0)
            ),
        )
        .repartition("year", "month")
    )
    product_genai.write.mode("overwrite").partitionBy("year", "month").parquet(
        str(gold_pq_dir / "product_genai_adoption_daily")
    )
    _write_df_to_csv(
        spark.read.parquet(str(gold_pq_dir / "product_genai_adoption_daily")),
        gold_csv_dir / "product_genai_adoption_daily.csv",
        ["org_id", "usage_date"],
    )

    # 6. Mart Q6 (Alertas FinOps): cost_anomalies_by_org / cost_anomaly_mart
    cost_anomalies = (
        ev.filter(F.col("is_temporal_mad_spike") | F.col("is_mad_spike"))
        .select(
            "org_id",
            "org_name",
            "plan",
            "event_id",
            "timestamp",
            "usage_date",
            "year_month",
            "resource_id",
            "service",
            "region",
            "metric",
            "value",
            "unit",
            F.round("cost_usd_increment", 4).alias("cost_usd_increment"),
            "temporal_mad_zscore",
            "is_temporal_mad_spike",
            "mad_modified_zscore",
            "is_mad_spike",
            "classic_zscore",
            "costcenter",
            "team",
        )
    )
    cost_anomalies.coalesce(1).write.mode("overwrite").parquet(str(gold_pq_dir / "cost_anomalies_by_org"))
    _write_df_to_csv(
        spark.read.parquet(str(gold_pq_dir / "cost_anomalies_by_org")),
        gold_csv_dir / "cost_anomalies_by_org.csv",
        ["org_id", "timestamp", "event_id"],
    )

    totals_row = spark.read.parquet(str(gold_pq_dir / "finops_org_service_daily")).agg(
        F.count("*").alias("daily_rows"),
        F.round(F.sum("total_cost_usd"), 4).alias("total_cost_usd"),
        F.round(F.sum("total_carbon_kg"), 4).alias("total_carbon_kg"),
        F.sum("total_genai_tokens").alias("total_genai_tokens"),
        F.round(F.sum("requests_total"), 4).alias("requests_total"),
    ).collect()[0]

    marts_storage = {}
    for mart_name in (
        "finops_org_service_daily",
        "top_services_14d_by_org",
        "tickets_by_org_date",
        "revenue_by_org_month",
        "product_genai_adoption_daily",
        "cost_anomalies_by_org",
        "finops_org_service_monthly",
        "support_org_sla_severity",
    ):
        pq_path = gold_pq_dir / mart_name
        marts_storage[mart_name] = {
            "rows": int(spark.read.parquet(str(pq_path)).count()),
            "storage": _measure_parquet_dir(pq_path),
        }

    return {
        "gold_totals": {
            "finops_org_service_daily_rows": int(totals_row["daily_rows"]),
            "total_valid_cost_usd": float(totals_row["total_cost_usd"]),
            "total_carbon_kg": float(totals_row["total_carbon_kg"]),
            "total_genai_tokens": int(totals_row["total_genai_tokens"]),
            "total_requests": float(totals_row["requests_total"]),
            "top_services_14d_window_end_date": str(max_usage_date),
        },
        "gold_marts_parquet": marts_storage,
        "gold_explain_formatted": gold_explain,
    }


def run_full_pyspark_pipeline(config_path=None, reset=False):
    """Ejecuta el pipeline completo real de PySpark + Structured Streaming y guarda evidencia en JSON."""
    config = load_pipeline_config(config_path)
    evidence_dir = resolve_repo_path(config["paths"]["evidence_dir"], config)
    if reset:
        reset_datalake(config)

    spark = build_spark_session(config)
    try:
        streaming_report = run_pyspark_streaming_comparison(spark, config)
        bronze_batch_report = run_pyspark_bronze_batch(spark, config)
        silver_pass1 = run_pyspark_silver(spark, config)
        gold_pass1 = run_pyspark_gold(spark, config)

        # Segunda pasada de Silver y Gold para comprobar idempotencia de overwrite en Parquet
        silver_pass2 = run_pyspark_silver(spark, config)
        gold_pass2 = run_pyspark_gold(spark, config)

        full_report = {
            "engine": f"Apache Spark {spark.version}",
            "architecture_flow_executed": "Landing (7 CSV + 120 JSONL) -> Structured Streaming & Batch -> Bronze Parquet (+ Quarantine) -> Silver Parquet -> Gold Parquet",
            "bronze_batch_csv_parquet": bronze_batch_report,
            "bronze_streaming_events_parquet": streaming_report["watermark_comparison_spark_real"]["replay_full_1440h"],
            "silver_summary": {
                "counts": silver_pass1["silver_counts"],
                "quarantine_parquet_counts": silver_pass1["quarantine_parquet_counts"],
                "referential_integrity": silver_pass1["referential_integrity_spark"],
                "anomaly_detection_comparison": silver_pass1["anomaly_detection_comparison"],
                "usage_events_storage": silver_pass1["silver_usage_events_storage"],
            },
            "gold_summary": {
                "totals": gold_pass1["gold_totals"],
                "marts_parquet": gold_pass1["gold_marts_parquet"],
            },
            "idempotency_verification_spark": {
                "streaming_checkpoint_idempotent": streaming_report["checkpoint_idempotency_spark_real"][
                    "is_checkpoint_idempotent"
                ],
                "pass1_finops_daily_rows": gold_pass1["gold_totals"]["finops_org_service_daily_rows"],
                "pass2_finops_daily_rows": gold_pass2["gold_totals"]["finops_org_service_daily_rows"],
                "pass1_total_cost_usd": gold_pass1["gold_totals"]["total_valid_cost_usd"],
                "pass2_total_cost_usd": gold_pass2["gold_totals"]["total_valid_cost_usd"],
                "pass1_silver_events": silver_pass1["silver_counts"]["usage_events"],
                "pass2_silver_events": silver_pass2["silver_counts"]["usage_events"],
                "is_end_to_end_idempotent": (
                    streaming_report["checkpoint_idempotency_spark_real"]["is_checkpoint_idempotent"]
                    and gold_pass1["gold_totals"]["finops_org_service_daily_rows"]
                    == gold_pass2["gold_totals"]["finops_org_service_daily_rows"]
                    and abs(
                        gold_pass1["gold_totals"]["total_valid_cost_usd"]
                        - gold_pass2["gold_totals"]["total_valid_cost_usd"]
                    )
                    < 1e-6
                ),
            },
            "physical_plans": {
                "silver_broadcast_join_and_temporal_mad": silver_pass1["silver_explain_formatted"],
                "gold_finops_daily_aggregation": gold_pass1["gold_explain_formatted"],
            },
        }

        evidence_dir.mkdir(parents=True, exist_ok=True)
        (evidence_dir / "spark_execution_resumen.json").write_text(
            json.dumps(full_report, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        return full_report
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Pipeline PySpark Batch + Structured Streaming")
    parser.add_argument("--reset", action="store_true", help="Limpia data/datalake y checkpoints antes de correr")
    args = parser.parse_args()

    res = run_full_pyspark_pipeline(reset=args.reset)
    print(json.dumps(res["gold_summary"]["totals"], indent=2, ensure_ascii=False))
    print(json.dumps(res["silver_summary"]["anomaly_detection_comparison"], indent=2, ensure_ascii=False))
    print(json.dumps(res["idempotency_verification_spark"], indent=2, ensure_ascii=False))
