CREATE TABLE IF NOT EXISTS realtime_metrics_1m (
    window_start    timestamptz      NOT NULL,
    window_end      timestamptz      NOT NULL,
    device_type     text             NOT NULL,
    events_cnt      bigint           NOT NULL,
    unique_devices  bigint           NOT NULL,
    avg_value       double precision NOT NULL,
    p95_value       double precision NOT NULL,
    updated_at      timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, device_type)
);

CREATE TABLE IF NOT EXISTS realtime_stage (LIKE realtime_metrics_1m INCLUDING DEFAULTS);

CREATE INDEX IF NOT EXISTS idx_realtime_window
    ON realtime_metrics_1m (window_start DESC);

CREATE TABLE IF NOT EXISTS daily_reports (
    report_date     date             NOT NULL,
    device_type     text             NOT NULL,
    events_cnt      bigint           NOT NULL,
    unique_devices  bigint           NOT NULL,
    avg_value       double precision NOT NULL,
    min_value       double precision NOT NULL,
    max_value       double precision NOT NULL,
    p95_value       double precision NOT NULL,
    generated_at    timestamptz      NOT NULL DEFAULT now(),
    source          text             NOT NULL DEFAULT 'batch',
    PRIMARY KEY (report_date, device_type)
);

CREATE TABLE IF NOT EXISTS daily_stage (LIKE daily_reports INCLUDING DEFAULTS);

CREATE INDEX IF NOT EXISTS idx_daily_date ON daily_reports (report_date DESC);

CREATE TABLE IF NOT EXISTS reconciliation_log (
    id              bigserial PRIMARY KEY,
    report_date     date        NOT NULL,
    stream_cnt      bigint      NOT NULL,
    batch_cnt       bigint      NOT NULL,
    diff_cnt        bigint      NOT NULL,
    status          text        NOT NULL,
    checked_at      timestamptz NOT NULL DEFAULT now()
);

CREATE OR REPLACE VIEW v_events_per_minute AS
SELECT window_start,
       window_end,
       device_type,
       events_cnt,
       unique_devices,
       round(avg_value::numeric, 2) AS avg_value,
       round(p95_value::numeric, 2) AS p95_value
FROM realtime_metrics_1m
ORDER BY window_start DESC;

CREATE OR REPLACE VIEW v_duplicate_windows AS
SELECT window_start, device_type, count(*) AS cnt
FROM realtime_metrics_1m
GROUP BY window_start, device_type
HAVING count(*) > 1;
