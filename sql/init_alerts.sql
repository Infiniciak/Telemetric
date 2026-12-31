CREATE TABLE IF NOT EXISTS telemetry_alerts (
    time TIMESTAMPTZ NOT NULL,
    sensor_id TEXT NOT NULL,
    component_type TEXT NOT NULL,
    alert_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    usage_percentage DOUBLE PRECISION NOT NULL,
    seconds_to_threshold DOUBLE PRECISION,
    slope_per_sec DOUBLE PRECISION,
    message TEXT
);

SELECT create_hypertable('telemetry_alerts', 'time', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_telemetry_alerts_sensor_time
    ON telemetry_alerts (sensor_id, alert_type, time DESC);