import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from fastapi import BackgroundTasks, FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from psycopg.rows import dict_row
from pydantic import BaseModel

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=False)

from backend.core.notifier import Notifier, build_notifier
from config import DB_DSN
from database import get_connection

FRONTEND_FILE = ROOT_DIR / "frontend" / "index.html"
ARTIFACTS_DIR = ROOT_DIR / "artifacts"

ALLOWED_INTERVALS = {
    "5s": "5 seconds",
    "10s": "10 seconds",
    "30s": "30 seconds",
    "1m": "1 minute",
    "5m": "5 minutes",
}

app = FastAPI(title="Telemetry Monitoring API")
notifier = build_notifier()


class SimulatedAlertRequest(BaseModel):
    sensor_id: str = "mem-01"
    severity: str = "CRITICAL"
    usage_percentage: float = 92.5
    seconds_to_threshold: float = 4.0


def get_db_conn():
    conn = get_connection(DB_DSN)
    conn.autocommit = True
    return conn


def _resolve_component_type(conn, sensor_id: str) -> str:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT component_type
            FROM telemetry_metrics
            WHERE sensor_id = %s
            ORDER BY time DESC
            LIMIT 1
            """,
            (sensor_id,),
        )
        row = cur.fetchone()
    return row[0] if row and row[0] else "memory_data"


def _dispatch_notifier(notifier_obj: Notifier, payload: dict) -> None:
    try:
        notifier_obj.send(payload)
    except Exception as exc:
        print(f"[NOTIFY-ERR] Dispatch failed for {payload.get('sensor_id')}: {exc}")


def _fetch_ws_batch(sensor_id: str | None, last_metric_time, last_alert_time):
    conn = get_db_conn()
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            if last_metric_time is None:
                cur.execute(
                    """
                    SELECT time, sensor_id, component_type, usage_percentage, anomaly_indication, anomaly_type
                    FROM telemetry_metrics
                    WHERE (%s::text IS NULL OR sensor_id = %s::text)
                    ORDER BY time DESC LIMIT 20
                    """,
                    (sensor_id, sensor_id),
                )
                metrics = list(reversed(cur.fetchall()))
            else:
                cur.execute(
                    """
                    SELECT time, sensor_id, component_type, usage_percentage, anomaly_indication, anomaly_type
                    FROM telemetry_metrics
                    WHERE (%s::text IS NULL OR sensor_id = %s::text) AND time > %s
                    ORDER BY time ASC
                    """,
                    (sensor_id, sensor_id, last_metric_time),
                )
                metrics = cur.fetchall()

            if last_alert_time is None:
                cur.execute(
                    """
                    SELECT time, sensor_id, component_type, alert_type, severity,
                           usage_percentage, seconds_to_threshold, message
                    FROM telemetry_alerts
                    WHERE (%s::text IS NULL OR sensor_id = %s::text)
                    ORDER BY time DESC LIMIT 10
                    """,
                    (sensor_id, sensor_id),
                )
                alerts = list(reversed(cur.fetchall()))
            else:
                cur.execute(
                    """
                    SELECT time, sensor_id, component_type, alert_type, severity,
                           usage_percentage, seconds_to_threshold, message
                    FROM telemetry_alerts
                    WHERE (%s::text IS NULL OR sensor_id = %s::text) AND time > %s
                    ORDER BY time ASC
                    """,
                    (sensor_id, sensor_id, last_alert_time),
                )
                alerts = cur.fetchall()

            return metrics, alerts
    finally:
        conn.close()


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
    conn = get_db_conn()
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql)
            return cur.fetchall()
    finally:
        conn.close()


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
        COUNT(*) FILTER (WHERE anomaly_indication) AS anomalies
    FROM telemetry_metrics
    WHERE sensor_id = %s
      AND time >= NOW() - (%s || ' minutes')::INTERVAL
    GROUP BY bucket, sensor_id, component_type
    ORDER BY bucket ASC
    """
    conn = get_db_conn()
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, (pg_interval, sensor_id, minutes))
            return cur.fetchall()
    finally:
        conn.close()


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
    conn = get_db_conn()
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, (limit,))
            return cur.fetchall()
    finally:
        conn.close()


@app.get("/ml/report")
def get_ml_report():
    candidates = [
        ARTIFACTS_DIR / "eval_report.json",
        ARTIFACTS_DIR / "metrics.json",
    ]
    for path in candidates:
        if path.exists():
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                return {
                    "source_file": path.name,
                    "updated_at": datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc).isoformat(),
                    "metrics": data,
                }
            except Exception as exc:
                raise HTTPException(status_code=500, detail=f"Failed to read {path.name}: {exc}")

    raise HTTPException(
        status_code=404,
        detail="Brak eval_report.json ani metrics.json w katalogu artifacts/. Uruchom train.py / evaluate.py.",
    )


@app.post("/alerts/simulate-critical")
def simulate_critical_alert(
    req: SimulatedAlertRequest,
    background_tasks: BackgroundTasks,
):
    now = datetime.now(timezone.utc)
    severity = req.severity.upper()
    message = (
        f"Symulowany alert {severity} dla {req.sensor_id}: "
        f"zużycie {req.usage_percentage:.1f}%, ETA {req.seconds_to_threshold:.1f} s."
    )

    conn = get_db_conn()
    try:
        component_type = _resolve_component_type(conn, req.sensor_id)
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                INSERT INTO telemetry_alerts (
                    time, sensor_id, component_type, alert_type, severity,
                    usage_percentage, seconds_to_threshold, message
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING time, sensor_id, component_type, alert_type, severity,
                          usage_percentage, seconds_to_threshold, message
                """,
                (
                    now,
                    req.sensor_id,
                    component_type,
                    "SIMULATED_OVERLOAD",
                    severity,
                    req.usage_percentage,
                    req.seconds_to_threshold,
                    message,
                ),
            )
            inserted = cur.fetchone()
    finally:
        conn.close()

    alert_payload = {
        **inserted,
        "time": inserted["time"].isoformat(),
        "slope_per_sec": 0.617,
    }
    background_tasks.add_task(_dispatch_notifier, notifier, alert_payload)
    return {"status": "inserted_and_queued", "alert": alert_payload}


@app.post("/alerts/test-email")
def send_test_email(
    background_tasks: BackgroundTasks,
    sensor_id: str = Query("mem-01"),
    severity: str = Query("CRITICAL"),
):
    alert = {
        "time": datetime.now(timezone.utc).isoformat(),
        "sensor_id": sensor_id,
        "component_type": "memory_data",
        "alert_type": "PREDICTED_OVERLOAD",
        "severity": severity.upper(),
        "usage_percentage": 84.2,
        "seconds_to_threshold": 9.4,
        "slope_per_sec": 0.617,
        "message": f"Testowy alert SMTP z FastAPI (BackgroundTasks) dla {sensor_id}.",
    }
    background_tasks.add_task(_dispatch_notifier, notifier, alert)
    return {"status": "queued", "sensor_id": sensor_id, "severity": severity.upper()}


@app.websocket("/ws/telemetry")
async def websocket_telemetry(websocket: WebSocket, sensor_id: str | None = None):
    await websocket.accept()
    last_metric_time = None
    last_alert_time = None

    try:
        while True:
            metrics, alerts = await asyncio.to_thread(
                _fetch_ws_batch, sensor_id, last_metric_time, last_alert_time
            )

            if metrics:
                last_metric_time = metrics[-1]["time"]
            if alerts:
                last_alert_time = alerts[-1]["time"]

            if metrics or alerts:
                await websocket.send_json(
                    {
                        "metrics": [
                            {
                                **m,
                                "time": m["time"].isoformat()
                                if hasattr(m["time"], "isoformat")
                                else str(m["time"]),
                            }
                            for m in metrics
                        ],
                        "alerts": [
                            {
                                **a,
                                "time": a["time"].isoformat()
                                if hasattr(a["time"], "isoformat")
                                else str(a["time"]),
                            }
                            for a in alerts
                        ],
                    }
                )

            await asyncio.sleep(1.0)
    except WebSocketDisconnect:
        pass