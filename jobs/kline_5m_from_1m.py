# /opt/jobs/kline_5m_from_1m.py
import os
from pyflink.table import EnvironmentSettings, TableEnvironment

BOOT  = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
SRC   = os.getenv("SRC_TOPIC", "klines-1m")
SNK   = os.getenv("SNK_TOPIC", "klines-5m-closed")
GROUP = os.getenv("GROUP_ID", "flink-agg-5m")

t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
t_env.get_config().set("pipeline.name", "klines-1m -> 5m-closed")
t_env.get_config().set("table.exec.source.idle-timeout", "10 s")

# 1) Source: watermark on Kafka timestamp only (simple & non-null)
t_env.execute_sql(f"""
CREATE TABLE src (
  `pair`    STRING,
  `ts_ms`   BIGINT,                -- producer epoch millis (may be null/bad)
  `open`    DOUBLE,
  `high`    DOUBLE,
  `low`     DOUBLE,
  `close`   DOUBLE,
  `volume`  DOUBLE,

  `kafka_ts` TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',

  -- for picking first/last in-window
  `evt_ts` AS COALESCE(TO_TIMESTAMP_LTZ(ts_ms, 3), kafka_ts),

  -- watermark based on kafka_ts only (avoid COALESCE in WM expression)
  WATERMARK FOR `kafka_ts` AS `kafka_ts` - INTERVAL '10' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = '{SRC}',
  'properties.bootstrap.servers' = '{BOOT}',
  'properties.group.id' = '{GROUP}',
  'scan.startup.mode' = 'latest-offset',
  'value.format' = 'json',
  'value.json.ignore-parse-errors' = 'true'
)
""")

# 2) Sink
t_env.execute_sql(f"""
CREATE TABLE sink (
  `pair`     STRING,
  `ts_close` BIGINT,
  `open`     DOUBLE,
  `high`     DOUBLE,
  `low`      DOUBLE,
  `close`    DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = '{SNK}',
  'properties.bootstrap.servers' = '{BOOT}',
  'value.format' = 'json'
)
""")

# 3) Window on kafka_ts
t_env.execute_sql("""
CREATE TEMPORARY VIEW w AS
SELECT
  pair, ts_ms, kafka_ts, evt_ts, `open`, high, low, `close`,
  window_start, window_end
FROM TABLE(
  TUMBLE(TABLE src, DESCRIPTOR(kafka_ts), INTERVAL '5' MINUTES)
)
""")

# 4) High/low per window
t_env.execute_sql("""
CREATE TEMPORARY VIEW hl AS
SELECT
  pair, window_start, window_end,
  MAX(high) AS high,
  MIN(low)  AS low
FROM w
GROUP BY pair, window_start, window_end
""")

# 5) First open in window (by evt_ts)
t_env.execute_sql("""
CREATE TEMPORARY VIEW o AS
SELECT pair, window_start, window_end, `open`
FROM (
  SELECT *,
         ROW_NUMBER() OVER (
           PARTITION BY pair, window_start, window_end
           ORDER BY evt_ts ASC
         ) AS rn
  FROM w
)
WHERE rn = 1
""")

# 6) Last close in window (by evt_ts)
t_env.execute_sql("""
CREATE TEMPORARY VIEW c AS
SELECT pair, window_start, window_end, `close`
FROM (
  SELECT *,
         ROW_NUMBER() OVER (
           PARTITION BY pair, window_start, window_end
           ORDER BY evt_ts DESC
         ) AS rn
  FROM w
)
WHERE rn = 1
""")

# 7) Emit OHLC
t_env.execute_sql("""
INSERT INTO sink
SELECT
  hl.pair,
  CAST(EXTRACT(EPOCH FROM hl.window_end) * 1000 AS BIGINT) AS ts_close,
  o.`open`,
  hl.high,
  hl.low,
  c.`close`
FROM hl
JOIN o ON hl.pair = o.pair
      AND hl.window_start = o.window_start
      AND hl.window_end   = o.window_end
JOIN c ON hl.pair = c.pair
      AND hl.window_start = c.window_start
      AND hl.window_end   = c.window_end
""").wait()
