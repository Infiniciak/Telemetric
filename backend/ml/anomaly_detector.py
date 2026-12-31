from datetime import datetime, timezone
from typing import Any


def fetch_recent_sensor_points(
    conn,
    sensor_id: str,
    limit: int = 30,
) -> list[tuple[float, float]]:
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

    rows.reverse()
    return [(float(ts), float(val)) for ts, val in rows]


def predict_time_to_threshold(
    points: list[tuple[float, float]],
    threshold: float = 90.0,
) -> dict[str, Any]:
    """Szacuje czas do progu na podstawie (epoch_sec, usage_percentage)."""
    if not points:
        return {
            "seconds_to_threshold": None,
            "current_usage": None,
            "slope_per_sec": 0.0,
        }

    ordered = sorted(points, key=lambda item: item[0])
    t0 = ordered[0][0]
    xs = [ts - t0 for ts, _ in ordered]
    ys = [val for _, val in ordered]
    current_usage = ys[-1]

    if len(ordered) < 2 or xs[-1] == xs[0]:
        return {
            "seconds_to_threshold": 0.0 if current_usage >= threshold else None,
            "current_usage": current_usage,
            "slope_per_sec": 0.0,
        }

    mean_x = sum(xs) / len(xs)
    mean_y = sum(ys) / len(ys)
    denom = sum((x - mean_x) ** 2 for x in xs)
    slope = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys)) / denom if denom else 0.0

    if current_usage >= threshold:
        seconds_to_threshold: float | None = 0.0
    elif slope > 1e-9:
        seconds_to_threshold = max(0.0, (threshold - current_usage) / slope)
    else:
        seconds_to_threshold = None

    return {
        "seconds_to_threshold": seconds_to_threshold,
        "current_usage": current_usage,
        "slope_per_sec": slope,
    }


def evaluate_sensor_trend(
    conn,
    sensor_id: str,
    threshold: float = 90.0,
    horizon_sec: float = 30.0,
    limit: int = 30,
) -> dict[str, Any] | None:
    points = fetch_recent_sensor_points(conn, sensor_id, limit=limit)
    pred = predict_time_to_threshold(points, threshold=threshold)
    if not pred or pred.get("current_usage") is None:
        return None

    seconds_to_threshold = pred.get("seconds_to_threshold")
    if seconds_to_threshold is None or seconds_to_threshold > horizon_sec:
        return None

    return {
        "time": datetime.now(timezone.utc),
        "sensor_id": sensor_id,
        "alert_type": "PREDICTED_OVERLOAD",
        "severity": "WARNING" if seconds_to_threshold > 10 else "CRITICAL",
        "usage_percentage": pred["current_usage"],
        "seconds_to_threshold": seconds_to_threshold,
        "slope_per_sec": pred["slope_per_sec"],
    }