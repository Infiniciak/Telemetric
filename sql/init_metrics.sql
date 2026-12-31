CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS telemetry_metrics (
    time TIMESTAMPTZ NOT NULL,
    sensor_id TEXT NOT NULL,
    component_type TEXT NOT NULL,
    usage_percentage DOUBLE PRECISION NOT NULL,
    anomaly_indication BOOLEAN DEFAULT FALSE,
    anomaly_type TEXT
);

SELECT create_hypertable('telemetry_metrics', 'time', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_telemetry_metrics_sensor_time
    ON telemetry_metrics (sensor_id, time DESC);