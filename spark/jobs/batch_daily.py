#!/usr/bin/env python3
import argparse
import os
from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F

from common import (
    build_spark,
    ensure_tables,
    pg_connect,
    upsert_via_stage,
)

UPSERT_DAILY = """
INSERT INTO daily_reports
    (report_date, device_type, events_cnt, unique_devices,
     avg_value, min_value, max_value, p95_value, source)
SELECT report_date, device_type, events_cnt, unique_devices,
       avg_value, min_value, max_value, p95_value, source
FROM daily_stage
ON CONFLICT (report_date, device_type) DO UPDATE SET
    events_cnt     = EXCLUDED.events_cnt,
    unique_devices = EXCLUDED.unique_devices,
    avg_value      = EXCLUDED.avg_value,
    min_value      = EXCLUDED.min_value,
    max_value      = EXCLUDED.max_value,
    p95_value      = EXCLUDED.p95_value,
    generated_at   = now(),
    source         = EXCLUDED.source
"""

REPLAY_MERGE = """
MERGE INTO lakehouse.silver.events AS t
USING (
    SELECT event_id, device_id, device_type, metric, value,
           event_time, produced_at, source, ingested_at
    FROM (
        SELECT *,
               row_number() OVER (
                   PARTITION BY event_id ORDER BY ingested_at DESC
               ) AS rn
        FROM bronze_day
    ) WHERE rn = 1
) AS s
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


def parse_args():
    parser = argparse.ArgumentParser(description="Daily batch report")
    parser.add_argument(
        "--date",
        default=os.getenv("REPORT_DATE") or None,
        help="дата отчёта YYYY-MM-DD (по умолчанию вчера, UTC)",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    report_date = args.date or (
        datetime.now(timezone.utc).date() - timedelta(days=1)
    ).isoformat()

    spark = build_spark(f"svb-batch-daily-{report_date}")
    spark.sparkContext.setLogLevel("WARN")
    ensure_tables(spark)

    day_filter = F.to_date("event_time") == F.lit(report_date)

    bronze_day = spark.table("lakehouse.bronze.events").filter(day_filter)
    bronze_cnt = bronze_day.count()
    bronze_day.createOrReplaceTempView("bronze_day")
    spark.sql(REPLAY_MERGE)
    print(f"[{report_date}] bronze rows={bronze_cnt} -> silver replayed", flush=True)

    daily = (
        spark.table("lakehouse.silver.events")
        .filter(day_filter)
        .groupBy("device_type")
        .agg(
            F.count(F.lit(1)).alias("events_cnt"),
            F.countDistinct("device_id").alias("unique_devices"),
            F.avg("value").alias("avg_value"),
            F.min("value").alias("min_value"),
            F.max("value").alias("max_value"),
            F.expr("percentile_approx(value, 0.95)").alias("p95_value"),
        )
        .withColumn("report_date", F.to_date(F.lit(report_date)))
        .withColumn("generated_at", F.current_timestamp())
        .select(
            "report_date",
            "device_type",
            "events_cnt",
            "unique_devices",
            "avg_value",
            "min_value",
            "max_value",
            "p95_value",
            "generated_at",
        )
    )

    daily.cache()
    daily_cnt = daily.agg(F.sum("events_cnt")).first()[0] or 0

    batch_max_ts = (
        spark.table("lakehouse.silver.events")
        .filter(day_filter)
        .agg(F.max("event_time"))
        .first()[0]
    )

    daily.createOrReplaceTempView("gold_updates")
    spark.sql(
        """
        INSERT OVERWRITE lakehouse.gold.daily_metrics
        SELECT report_date, device_type, events_cnt, unique_devices,
               avg_value, min_value, max_value, p95_value, generated_at
        FROM gold_updates
        """
    )

    pg_rows = daily.select(
        "report_date",
        "device_type",
        "events_cnt",
        "unique_devices",
        "avg_value",
        "min_value",
        "max_value",
        "p95_value",
        F.lit("batch").alias("source"),
    )
    upsert_via_stage(pg_rows, "daily_stage", UPSERT_DAILY)
    print(f"[{report_date}] gold rows written, events={daily_cnt}", flush=True)

    with pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COALESCE(SUM(events_cnt), 0)
                FROM realtime_metrics_1m
                WHERE window_start::date = %s
                  AND (%s IS NULL OR window_end <= %s)
                """,
                (report_date, batch_max_ts, batch_max_ts),
            )
            stream_cnt = int(cur.fetchone()[0])

            diff = int(daily_cnt) - stream_cnt
            if stream_cnt == 0:
                status = "STREAM_DATA_ABSENT"
            elif diff < 0:
                status = "DUPLICATES_SUSPECTED"
            elif diff == 0:
                status = "OK"
            else:
                status = "LATE_EVENTS_COVERED_BY_BATCH"

            cur.execute(
                """
                INSERT INTO reconciliation_log
                    (report_date, stream_cnt, batch_cnt, diff_cnt, status)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (report_date, stream_cnt, int(daily_cnt), diff, status),
            )
        conn.commit()

    print(
        f"[{report_date}] reconciliation: stream={stream_cnt} "
        f"batch={daily_cnt} diff={diff} status={status}",
        flush=True,
    )

    daily.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
