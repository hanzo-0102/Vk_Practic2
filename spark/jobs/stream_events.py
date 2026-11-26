#!/usr/bin/env python3
from datetime import timedelta

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from common import (
    CHECKPOINT_BASE,
    EVENT_COLUMNS,
    KAFKA_BOOTSTRAP,
    TOPIC_RAW,
    WATERMARK_MINUTES,
    build_spark,
    ensure_tables,
    send_to_dlq,
    upsert_via_stage,
)

RAW_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("device_id", StringType()),
        StructField("device_type", StringType()),
        StructField("metric", StringType()),
        StructField("value", DoubleType()),
        StructField("event_time", StringType()),
        StructField("produced_at", StringType()),
        StructField("source", StringType()),
    ]
)

UPSERT_REALTIME = """
INSERT INTO realtime_metrics_1m
    (window_start, window_end, device_type, events_cnt,
     unique_devices, avg_value, p95_value)
SELECT window_start, window_end, device_type, events_cnt,
       unique_devices, avg_value, p95_value
FROM realtime_stage
ON CONFLICT (window_start, device_type) DO UPDATE SET
    window_end     = EXCLUDED.window_end,
    events_cnt     = EXCLUDED.events_cnt,
    unique_devices = EXCLUDED.unique_devices,
    avg_value      = EXCLUDED.avg_value,
    p95_value      = EXCLUDED.p95_value,
    updated_at     = now()
"""


def merge_silver(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    batch_max = batch_df.agg(F.max("event_time")).first()[0]
    cutoff = batch_max - timedelta(minutes=WATERMARK_MINUTES)

    late = batch_df.filter(F.col("event_time") < F.lit(cutoff))
    on_time = batch_df.filter(F.col("event_time") >= F.lit(cutoff))

    if not late.isEmpty():
        send_to_dlq(late, "late_beyond_watermark", batch_id)

    if on_time.isEmpty():
        return

    on_time = on_time.dropDuplicates(["event_id"])
    on_time.createOrReplaceTempView("silver_updates")

    batch_df.sparkSession.sql(
        """
        MERGE INTO lakehouse.silver.events AS t
        USING silver_updates AS s
        ON t.event_id = s.event_id
        WHEN MATCHED AND s.ingested_at > t.ingested_at THEN UPDATE SET
            t.device_id   = s.device_id,
            t.device_type = s.device_type,
            t.metric      = s.metric,
            t.value       = s.value,
            t.event_time  = s.event_time,
            t.produced_at = s.produced_at,
            t.source      = s.source,
            t.ingested_at = s.ingested_at
        WHEN NOT MATCHED THEN INSERT
            (event_id, device_id, device_type, metric, value,
             event_time, produced_at, source, ingested_at)
        VALUES
            (s.event_id, s.device_id, s.device_type, s.metric, s.value,
             s.event_time, s.produced_at, s.source, s.ingested_at)
        """
    )


def upsert_realtime(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    out = batch_df.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("device_type").cast("string").alias("device_type"),
        F.col("events_cnt").cast("long").alias("events_cnt"),
        F.col("unique_devices").cast("long").alias("unique_devices"),
        F.col("avg_value").cast("double").alias("avg_value"),
        F.col("p95_value").cast("double").alias("p95_value"),
    )
    upsert_via_stage(out, "realtime_stage", UPSERT_REALTIME)


def main():
    spark = build_spark("svb-stream-events")
    spark.sparkContext.setLogLevel("WARN")
    ensure_tables(spark)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_RAW)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 20000)
        .option("failOnDataLoss", "false")
        .load()
    )

    events = (
        raw.select(
            F.col("value").cast("string").alias("raw_value"),
            F.col("timestamp").alias("kafka_ts"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .select(
            "raw_value",
            "kafka_ts",
            "kafka_partition",
            "kafka_offset",
            F.from_json("raw_value", RAW_SCHEMA).alias("e"),
        )
        .select(
            "raw_value",
            "kafka_ts",
            "kafka_partition",
            "kafka_offset",
            "e.*",
        )
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("produced_at", F.to_timestamp("produced_at"))
        .withColumn("ingested_at", F.current_timestamp())
    )

    is_valid = (
        F.col("event_id").isNotNull()
        & F.col("device_id").isNotNull()
        & F.col("device_type").isNotNull()
        & F.col("metric").isNotNull()
        & F.col("value").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("value").between(-1e6, 1e9)
    )

    valid = events.filter(is_valid)
    invalid = events.filter(~is_valid)

    invalid_dlq = (
        invalid.writeStream.foreachBatch(
            lambda df, batch_id: send_to_dlq(df, "invalid_schema", batch_id)
        )
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/dlq_invalid")
        .trigger(processingTime="30 seconds")
        .start()
    )

    bronze = (
        valid.select(*EVENT_COLUMNS)
        .writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/bronze")
        .trigger(processingTime="15 seconds")
        .toTable("lakehouse.bronze.events")
    )

    deduped = (
        valid.withWatermark("event_time", f"{WATERMARK_MINUTES} minutes")
        .dropDuplicatesWithinWatermark(["event_id", "event_time"])
        .select(*EVENT_COLUMNS)
    )

    silver = (
        deduped.writeStream.foreachBatch(merge_silver)
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/silver")
        .trigger(processingTime="15 seconds")
        .start()
    )

    windows = (
        valid.withWatermark("event_time", f"{WATERMARK_MINUTES} minutes")
        .groupBy(F.window("event_time", "1 minute"), "device_type")
        .agg(
            F.count(F.lit(1)).alias("events_cnt"),
            F.approx_count_distinct("device_id").alias("unique_devices"),
            F.avg("value").alias("avg_value"),
            F.expr("percentile_approx(value, 0.95)").alias("p95_value"),
        )
    )

    realtime = (
        windows.writeStream.outputMode("update")
        .foreachBatch(upsert_realtime)
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/realtime_pg")
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("streaming started:", flush=True)
    for q in (bronze, silver, realtime, invalid_dlq):
        print(f"  query={q.name} id={q.id}", flush=True)

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
