import os

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_RAW = os.getenv("TOPIC_RAW", "events.raw")
TOPIC_DLQ = os.getenv("TOPIC_DLQ", "events.dlq")

PG_HOST = os.getenv("PG_HOST", "postgres")
PG_PORT = os.getenv("PG_PORT", "5432")
PG_DB = os.getenv("PG_DB", "metrics")
PG_USER = os.getenv("PG_USER", "metrics")
PG_PASSWORD = os.getenv("PG_PASSWORD", "metrics")

ICEBERG_REST_URI = os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
AWS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
AWS_SECRET = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin123")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
CHECKPOINT_BASE = os.getenv("CHECKPOINT_BASE", "s3a://checkpoints/spark")

WATERMARK_MINUTES = int(os.getenv("WATERMARK_MINUTES", "10"))

EVENT_COLUMNS = [
    "event_id",
    "device_id",
    "device_type",
    "metric",
    "value",
    "event_time",
    "produced_at",
    "source",
    "ingested_at",
]

PG_COLUMNS = [
    "window_start",
    "window_end",
    "device_type",
    "events_cnt",
    "unique_devices",
    "avg_value",
    "p95_value",
]


def build_spark(app_name):
    return (
        SparkSession.builder.appName(app_name)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", ICEBERG_REST_URI)
        .config("spark.sql.catalog.lakehouse.warehouse", "warehouse")
        .config(
            "spark.sql.catalog.lakehouse.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config("spark.sql.catalog.lakehouse.s3.endpoint", S3_ENDPOINT)
        .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
        .config("spark.sql.catalog.lakehouse.s3.access-key-id", AWS_KEY)
        .config("spark.sql.catalog.lakehouse.s3.secret-access-key", AWS_SECRET)
        .config("spark.sql.catalog.lakehouse.s3.region", AWS_REGION)
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", AWS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", AWS_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.streams.forceDeleteCheckpoints", "false")
        .getOrCreate()
    )


DDL = [
    "CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze",
    "CREATE NAMESPACE IF NOT EXISTS lakehouse.silver",
    "CREATE NAMESPACE IF NOT EXISTS lakehouse.gold",
    """
    CREATE TABLE IF NOT EXISTS lakehouse.bronze.events (
        event_id     string,
        device_id    string,
        device_type  string,
        metric       string,
        value        double,
        event_time   timestamp,
        produced_at  timestamp,
        source       string,
        ingested_at  timestamp
    ) USING iceberg
    PARTITIONED BY (days(event_time))
    """,
    """
    CREATE TABLE IF NOT EXISTS lakehouse.silver.events (
        event_id     string,
        device_id    string,
        device_type  string,
        metric       string,
        value        double,
        event_time   timestamp,
        produced_at  timestamp,
        source       string,
        ingested_at  timestamp
    ) USING iceberg
    PARTITIONED BY (days(event_time), bucket(8, device_id))
    """,
    """
    CREATE TABLE IF NOT EXISTS lakehouse.gold.daily_metrics (
        report_date    date,
        device_type    string,
        events_cnt     bigint,
        unique_devices bigint,
        avg_value      double,
        min_value      double,
        max_value      double,
        p95_value      double,
        generated_at   timestamp
    ) USING iceberg
    PARTITIONED BY (report_date)
    """,
]


def ensure_tables(spark):
    for statement in DDL:
        spark.sql(statement)


def jdbc_url():
    return f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"


def jdbc_props():
    return {
        "user": PG_USER,
        "password": PG_PASSWORD,
        "driver": "org.postgresql.Driver",
        "batchsize": "1000",
    }


def pg_connect():
    return psycopg2.connect(
        host=PG_HOST,
        port=int(PG_PORT),
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )


def upsert_via_stage(df, stage_table, upsert_sql):
    (
        df.write.option("truncate", "true")
        .jdbc(
            jdbc_url(),
            stage_table,
            mode="overwrite",
            properties=jdbc_props(),
        )
    )
    with pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(upsert_sql)
            cur.execute(f"TRUNCATE TABLE {stage_table}")
        conn.commit()


def send_to_dlq(df, reason, batch_id):
    columns = [F.col(c) for c in df.columns]
    payload = F.struct(
        columns
        + [
            F.lit(reason).alias("reason"),
            F.lit(batch_id).alias("batch_id"),
            F.current_timestamp().alias("dlq_at"),
        ]
    )
    (
        df.select(F.to_json(payload).alias("value"))
        .write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", TOPIC_DLQ)
        .save()
    )
