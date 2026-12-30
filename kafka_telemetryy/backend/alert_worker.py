import os
import time
from datetime import datetime, timezone

import psycopg2
from dotenv import load_dotenv

load_dotenv()

DB_DSN = os.getenv("DB_DSN", "postgresql://admin:123@127.0.0.1:5432/telemetry")
POLL_INTERVAL_SEC = float(os.getenv("ALERT_POLL_INTERVAL_SEC", "5.0"))
CRITICAL_THRESHOLD = float(os.getenv("CRITICAL_THRESHOLD", "90.0"))
HORIZON_SEC = float(os.getenv("PREDICTION_HORIZON_SEC", "30.0"))

try:
    from backend.anomaly_detector import fetch_recent_sensor_points, predict_time_to_threshold
except ImportError:
    from anomaly_detector import fetch_recent_sensor_points, predict_time_to_threshold


INSERT_ALERT_SQL = """
INSERT INTO telemetry_alerts (
    time,
    sensor_id,
    component_type,
    alert_type,
    severity,
    usage_percentage,
    seconds_to_threshold,
    slope_per_sec,
    message
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


def get_active_sensors(conn) -> list[tuple[str, str]]:
    sql = """
    SELECT DISTINCT ON (sensor_id) sensor_id, component_type
    FROM telemetry_metrics
    WHERE time >= NOW() - INTERVAL '5 minutes'
    ORDER BY sensor_id, time DESC
    """
    with conn.cursor() as cur:
        cur.execute(sql)
        return [(r[0], r[1]) for r in cur.fetchall()]


def has_recent_similar_alert(conn, sensor_id: str, alert_type: str, cooldown_sec: int = 20) -> bool:
    sql = """
    SELECT 1
    FROM telemetry_alerts
    WHERE sensor_id = %s
      AND alert_type = %s
      AND time >= NOW() - (%s || ' seconds')::INTERVAL
    LIMIT 1
    """
    with conn.cursor() as cur:
        cur.execute(sql, (sensor_id, alert_type, cooldown_sec))
        return cur.fetchone() is not None


def check_zscore_spike(conn, sensor_id: str) -> dict | None:
    sql = """
    WITH stats AS (
        SELECT
            AVG(usage_percentage) AS avg_u,
            STDDEV(usage_percentage) AS std_u
        FROM telemetry_metrics
        WHERE sensor_id = %s
          AND time >= NOW() - INTERVAL '2 minutes'
    ),
    latest AS (
        SELECT usage_percentage, component_type
        FROM telemetry_metrics
        WHERE sensor_id = %s
        ORDER BY time DESC
        LIMIT 1
    )
    SELECT l.usage_percentage, l.component_type, s.avg_u, s.std_u
    FROM latest l, stats s
    """
    with conn.cursor() as cur:
        cur.execute(sql, (sensor_id, sensor_id))
        row = cur.fetchone()

    if not row:
        return None
    val, comp_type, avg_u, std_u = row
    if avg_u is None or std_u is None or std_u <= 0.5:
        return None

    z_score = (float(val) - float(avg_u)) / float(std_u)
    if z_score >= 2.5:
        return {
            "component_type": comp_type,
            "alert_type": "STATISTICAL_SPIKE",
            "severity": "WARNING",
            "usage_percentage": round(float(val), 2),
            "seconds_to_threshold": None,
            "slope_per_sec": None,
            "message": f"Skok zużycia {float(val):.1f}% (średnia {float(avg_u):.1f}%, z={z_score:.1f})",
        }
    return None


def main() -> None:
    conn = psycopg2.connect(DB_DSN)
    conn.autocommit = True
    print("Alert worker uruchomiony...")

    try:
        while True:
            sensors = get_active_sensors(conn)
            now_utc = datetime.now(timezone.utc)

            for sensor_id, component_type in sensors:
                # 1. Predykcja z trendu liniowego
                points = fetch_recent_sensor_points(conn, sensor_id, limit=30)
                pred = predict_time_to_threshold(points, threshold=CRITICAL_THRESHOLD)
                if pred and 0 < pred["seconds_to_threshold"] <= HORIZON_SEC:
                    if not has_recent_similar_alert(conn, sensor_id, "PREDICTED_OVERLOAD"):
                        severity = "CRITICAL" if pred["seconds_to_threshold"] <= 10 else "WARNING"
                        msg = (
                            f"Przewidywany próg {CRITICAL_THRESHOLD:.0f}% za "
                            f"{pred['seconds_to_threshold']:.1f}s (aktualnie {pred['current_usage']:.1f}%)"
                        )
                        with conn.cursor() as cur:
                            cur.execute(
                                INSERT_ALERT_SQL,
                                (
                                    now_utc,
                                    sensor_id,
                                    component_type,
                                    "PREDICTED_OVERLOAD",
                                    severity,
                                    pred["current_usage"],
                                    pred["seconds_to_threshold"],
                                    pred["slope_per_sec"],
                                    msg,
                                ),
                            )
                        print(f"[ALERT] {sensor_id}: {msg}")

                # 2. Skok względem odchylenia standardowego w oknie 2 min
                spike = check_zscore_spike(conn, sensor_id)
                if spike and not has_recent_similar_alert(conn, sensor_id, "STATISTICAL_SPIKE"):
                    with conn.cursor() as cur:
                        cur.execute(
                            INSERT_ALERT_SQL,
                            (
                                now_utc,
                                sensor_id,
                                spike["component_type"],
                                spike["alert_type"],
                                spike["severity"],
                                spike["usage_percentage"],
                                spike["seconds_to_threshold"],
                                spike["slope_per_sec"],
                                spike["message"],
                            ),
                        )
                    print(f"[ALERT] {sensor_id}: {spike['message']}")

            time.sleep(POLL_INTERVAL_SEC)
    except KeyboardInterrupt:
        print("\nZatrzymywanie alert workera...")
    finally:
        conn.close()


if __name__ == "__main__":
    main()