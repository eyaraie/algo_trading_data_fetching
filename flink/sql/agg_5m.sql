-- ===== Source: 1m klines from Redpanda (Kafka) =====
CREATE TABLE klines_1m (
  pair STRING,
  ts BIGINT,               -- epoch millis of the 1m bar open/close (your ingestor field)
  open DOUBLE,
  high DOUBLE,
  low  DOUBLE,
  close DOUBLE,
  volume DOUBLE,

  -- Event time + watermark (derived from `ts`)
  ts_row AS TO_TIMESTAMP_LTZ(ts, 3),
  WATERMARK FOR ts_row AS ts_row - INTERVAL '30' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'klines-1m',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'properties.group.id' = 'flink-agg-5m',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

-- ===== Sink: 5m closed candles to Redpanda (Kafka) =====
CREATE TABLE klines_5m (
  pair STRING,
  ts_close BIGINT,         -- window_end (ms)
  open DOUBLE,
  high DOUBLE,
  low  DOUBLE,
  close DOUBLE,
  volume DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = 'klines-5m-closed',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'format' = 'json'
);

-- ===== Aggregate 1m -> 5m per pair using TUMBLE window TVF =====
WITH w AS (
  SELECT
    pair,
    window_start,
    window_end,
    ts_row,
    open,
    high,
    low,
    close,
    volume,
    ROW_NUMBER() OVER (PARTITION BY pair, window_start, window_end ORDER BY ts_row ASC)  AS rn_asc,
    ROW_NUMBER() OVER (PARTITION BY pair, window_start, window_end ORDER BY ts_row DESC) AS rn_desc
  FROM TABLE(
    TUMBLE(TABLE klines_1m, DESCRIPTOR(ts_row), INTERVAL '5' MINUTES)
  )
),
agg AS (
  SELECT
    pair,
    window_start,
    window_end,
    /* first open in window */
    MAX(CASE WHEN rn_asc  = 1 THEN open  END) AS open,
    /* high / low across the window */
    MAX(high)                                  AS high,
    MIN(low)                                   AS low,
    /* last close in window */
    MAX(CASE WHEN rn_desc = 1 THEN close END)  AS close,
    /* sum volume */
    SUM(volume)                                AS volume
  FROM w
  GROUP BY pair, window_start, window_end
)
INSERT INTO klines_5m
SELECT
  pair,
  CAST(UNIX_TIMESTAMP(window_end) * 1000 AS BIGINT) AS ts_close,
  open, high, low, close, volume
FROM agg;
                