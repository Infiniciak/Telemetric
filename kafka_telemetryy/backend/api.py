import asyncio
import os
from pathlib import Path

import psycopg2
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

load_dotenv()

DB_DSN = os.getenv("DB_DSN", "postgresql://admin:123@127.0.0.1:5432/telemetry")
FRONTEND_FILE = Path(__file__).resolve().parent.parent / "frontend" / "index.html"

ALLOWED_INTERVALS = {
    "5s": "5 seconds",
    "10s": "10 seconds",
    "30s": "30 seconds",
    "1m": "1 minute",
    "5m": "5 minutes",
}

app = FastAPI(title="Telemetry Monitoring API")


def get_db_conn():
    conn = psycopg2.connect(DB_DSN)
    conn.autocommit = True
    return conn


@app.get("/")
def serve_dashboard():
    if not FRONTEND_FILE.exists():
        raise HTTPException(status_code=404, detail="Dashboard not found")
    return FileResponse(FRONTEND_FILE)


@app.get("/sensors")
def list_sensors():
    sql = """
    SELECT DISTINCT ON (sensor_id)
        sensor_id,
        component_type,
        usage_percentage AS last_usage,
        anomaly_indication,
        anomaly_type,
        time AS last_seen
    FROM telemetry_metrics
    ORDER BY sensor_id, time DESC
    """
    with get_db_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql)
        return cur.fetchall()


@app.get("/metrics/bucketed")
def get_bucketed_metrics(
    sensor_id: str = Query(...),
    interval: str = Query("10s"),
    minutes: int = Query(10, ge=1, le=1440),
):
    pg_interval = ALLOWED_INTERVALS.get(interval)
    if not pg_interval:
        raise HTTPException(status_code=400, detail="Unsupported interval. Use: 5s, 10s, 30s, 1m, 5m")

    sql = """
    SELECT
        time_bucket(%s::INTERVAL, time) AS bucket,
        sensor_id,
        component_type,
        ROUND(AVG(usage_percentage)::NUMERIC, 2) AS avg_usage,
        ROUND(MAX(usage_percentage)::NUMERIC, 2) AS max_usage,
        COUNT(*) FILTER (WHERE anomaly_indication != 0) AS anomalies
    FROM telemetry_metrics
    WHERE sensor_id = %s
      AND time >= NOW() - (%s || ' minutes')::INTERVAL
    GROUP BY bucket, sensor_id, component_type
    ORDER BY bucket ASC
    """
    with get_db_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql, (pg_interval, sensor_id, minutes))
        return cur.fetchall()


@app.get("/alerts/recent")
def get_recent_alerts(limit: int = Query(30, ge=1, le=200)):
    sql = """
    SELECT
        time,
        sensor_id,
        component_type,
        alert_type,
        severity,
        usage_percentage,
        seconds_to_threshold,
        message
    FROM telemetry_alerts
    ORDER BY time DESC
    LIMIT %s
    """
    with get_db_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql, (limit,))
        return cur.fetchall()


@app.websocket("/ws/telemetry")
async def websocket_telemetry(websocket: WebSocket, sensor_id: str | None = None):
    await websocket.accept()
    last_metric_time = None
    last_alert_time = None

    try:
        while True:
            with get_db_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
                if last_metric_time is None:
                    if sensor_id:
                        cur.execute(
                            """
                            SELECT time, sensor_id, component_type, usage_percentage, anomaly_indication, anomaly_type
                            FROM telemetry_metrics
                            WHERE sensor_id = %s
                            ORDER BY time DESC LIMIT 20
                            """,
                            (sensor_id,),
                        )
                    else:
                        cur.execute(
                            """
                            SELECT time, sensor_id, component_type, usage_percentage, anomaly_indication, anomaly_type
                            FROM telemetry_metrics
                            ORDER BY time DESC LIMIT 20
                            """
                        )
                    metrics = list(reversed(cur.fetchall()))
                else:
                    if sensor_id:
                        cur.execute(
                            """
                            SELECT time, sensor_id, component_type, usage_percentage, anomaly_indication, anomaly_type
                            FROM telemetry_metrics
                            WHERE sensor_id = %s AND time > %s
                            ORDER BY time ASC
                            """,
                            (sensor_id, last_metric_time),
                        )
                    else:
                        cur.execute(
                            """
                            SELECT time, sensor_id, component_type, usage_percentage, anomaly_indication, anomaly_type
                            FROM telemetry_metrics
                            WHERE time > %s
                            ORDER BY time ASC
                            """,
                            (last_metric_time,),
                        )
                    metrics = cur.fetchall()

                if metrics:
                    last_metric_time = metrics[-1]["time"]

                if last_alert_time is None:
                    cur.execute(
                        """
                        SELECT time, sensor_id, component_type, alert_type, severity,
                               usage_percentage, seconds_to_threshold, message
                        FROM telemetry_alerts
                        ORDER BY time DESC LIMIT 10
                        """
                    )
                    alerts = list(reversed(cur.fetchall()))
                else:
                    cur.execute(
                        """
                        SELECT time, sensor_id, component_type, alert_type, severity,
                               usage_percentage, seconds_to_threshold, message
                        FROM telemetry_alerts
                        WHERE time > %s
                        ORDER BY time ASC
                        """,
                        (last_alert_time,),
                    )
                    alerts = cur.fetchall()

                if alerts:
                    last_alert_time = alerts[-1]["time"]

            if metrics or alerts:
                await websocket.send_json(
                    {
                        "metrics": [
                            {**m, "time": m["time"].isoformat()} for m in metrics
                        ],
                        "alerts": [
                            {**a, "time": a["time"].isoformat()} for a in alerts
                        ],
                    }
                )

            await asyncio.sleep(1.0)
    except WebSocketDisconnect:
        pass