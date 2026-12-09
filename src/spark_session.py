import os


def build_spark_session(config):
    from pyspark.sql import SparkSession

    spark_cfg = config.get("spark", {})
    app_name = spark_cfg.get("app_name", "CloudProviderAnalyticsG2-ETL")
    master = spark_cfg.get("master", "local[*]")
    timezone = spark_cfg.get("timezone", "UTC")
    shuffle_partitions = str(spark_cfg.get("shuffle_partitions", 8))
    adaptive_enabled = str(spark_cfg.get("adaptive_enabled", True)).lower()
    partition_overwrite_mode = spark_cfg.get("partition_overwrite_mode", "dynamic")
    broadcast_threshold = str(spark_cfg.get("broadcast_threshold_bytes", 10485760))
    driver_host = spark_cfg.get("driver_host", "127.0.0.1")

    os.environ.setdefault("SPARK_LOCAL_IP", driver_host)

    spark = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.host", driver_host)
        .config("spark.driver.bindAddress", driver_host)
        .config("spark.sql.session.timeZone", timezone)
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.sql.adaptive.enabled", adaptive_enabled)
        .config("spark.sql.sources.partitionOverwriteMode", partition_overwrite_mode)
        .config("spark.sql.autoBroadcastJoinThreshold", broadcast_threshold)
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.streaming.schemaInference", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
