from datetime import datetime, timezone
import psycopg
from config import DB_DSN

def get_connection(dsn: str):
    return psycopg.connect(dsn, autocommit=False)


def init_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("CREATE EXTENSION IF NOT EXISTS timescaledb;")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS telemetry_metrics (
                time TIMESTAMPTZ NOT NULL,
                sensor_id TEXT NOT NULL,
                component_type TEXT NOT NULL,
                usage_percentage DOUBLE PRECISION NOT NULL,
                anomaly_indication BOOLEAN NOT NULL,
                anomaly_type TEXT NOT NULL
            );
            """
        )
        cur.execute(
            """
            SELECT create_hypertable(
                'telemetry_metrics',
                'time',
                if_not_exists => TRUE
            );
            """
        )
        cur.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_telemetry_sensor_time
            ON telemetry_metrics (sensor_id, time DESC);
            """
        )
    conn.commit()


def insert_telemetry_data(conn, data: dict) -> None:
    ts = datetime.fromtimestamp(float(data["timestamp"]), tz=timezone.utc)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO telemetry_metrics (
                time,
                sensor_id,
                component_type,
                usage_percentage,
                anomaly_indication,
                anomaly_type
            )
            VALUES (%s, %s, %s, %s, %s, %s);
            """,
            (
                ts,
                data["sensor_id"],
                data["component_type"],
                float(data["usage_percentage"]),
                bool(data["anomaly_indication"]),
                data["anomaly_type"],
            ),
        )
    conn.commit()