CREATE TABLE IF NOT EXISTS measurements (
    event_id TEXT PRIMARY KEY,
    schema_version TEXT NOT NULL,
    station_id TEXT NOT NULL,
    timestamp_utc TIMESTAMPTZ NOT NULL,
    temperature_c DOUBLE PRECISION,
    humidity_pct DOUBLE PRECISION,
    pressure_hpa DOUBLE PRECISION,
    pm25_ugm3 DOUBLE PRECISION,
    source TEXT,
    quality_flag TEXT NOT NULL,
    ingest_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS rolling_stats (
    id BIGSERIAL PRIMARY KEY,
    station_id TEXT NOT NULL,
    window_label TEXT NOT NULL,
    window_end_utc TIMESTAMPTZ NOT NULL,
    sample_count INTEGER NOT NULL,
    mean_temp_c DOUBLE PRECISION,
    min_temp_c DOUBLE PRECISION,
    max_temp_c DOUBLE PRECISION,
    stddev_temp_c DOUBLE PRECISION,
    ingest_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_rolling_stats UNIQUE (station_id, window_label, window_end_utc)
);

CREATE TABLE IF NOT EXISTS alerts (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT,
    station_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    detail TEXT,
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ingest_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS rejected_events (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT,
    station_id TEXT,
    reject_reason TEXT NOT NULL,
    detail TEXT,
    raw_json TEXT NOT NULL,
    ingest_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_measurements_station_ts
    ON measurements (station_id, timestamp_utc DESC);

CREATE INDEX IF NOT EXISTS idx_rolling_stats_station_win
    ON rolling_stats (station_id, window_label, window_end_utc DESC);
