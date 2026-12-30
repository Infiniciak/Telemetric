from datetime import datetime, timezone
import psycopg2


def fetch_recent_sensor_points(conn, sensor_id: str, limit: int = 30) -> list[tuple[float, float]]:
    sql = """
    SELECT EXTRACT(EPOCH FROM time) AS ts, usage_percentage
    FROM telemetry_metrics
    WHERE sensor_id = %s
    ORDER BY time DESC
    LIMIT %s
    """
    with conn.cursor() as cur:
        cur.execute(sql, (sensor_id, limit))
        rows = cur.fetchall()

    # Odwracamy kolejność na rosnącą po czasie
    rows.reverse()
    return [(float(ts), float(val)) for ts, val in rows]


def evaluate_sensor_trend(conn, sensor_id: str, threshold: float = 90.0, horizon_sec: float = 30.0) -> dict | None:
    points = fetch_recent_sensor_points(conn, sensor_id, limit=30)
    pred = predict_time_to_threshold(points, threshold=threshold)
    if not pred:
        return None

    if pred["seconds_to_threshold"] <= horizon_sec:
        return {
            "time": datetime.now(timezone.utc),
            "sensor_id": sensor_id,
            "alert_type": "PREDICTED_OVERLOAD",
            "severity": "WARNING" if pred["seconds_to_threshold"] > 10 else "CRITICAL",
            "usage_percentage": pred["current_usage"],
            "seconds_to_threshold": pred["seconds_to_threshold"],
            "slope_per_sec": pred["slope_per_sec"],
        }
    return None