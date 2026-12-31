import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

os.environ.setdefault("OMP_NUM_THREADS", "1")
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("MKL_NUM_THREADS", "1")

import pandas as pd
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=False)

from backend.core.notifier import Notifier, build_notifier
from backend.ml.anomaly_detector import evaluate_sensor_trend
from backend.ml.isolation_forest_detector import IsolationForestDetector
from database import get_connection

DB_DSN = os.getenv("DB_DSN", "postgresql://admin:123@127.0.0.1:5433/telemetry")
POLL_INTERVAL_SEC = float(os.getenv("ALERT_POLL_INTERVAL_SEC", "5.0"))
CRITICAL_THRESHOLD = float(os.getenv("CRITICAL_THRESHOLD", "90.0"))
HORIZON_SEC = float(os.getenv("PREDICTION_HORIZON_SEC", "30.0"))
ALERT_COOLDOWN_SEC = int(os.getenv("ALERT_COOLDOWN_SEC", "20"))
NOTIFY_COOLDOWN_SEC = int(os.getenv("NOTIFY_COOLDOWN_SEC", "120"))
IFOREST_WINDOW = int(os.getenv("IFOREST_WINDOW", "30"))
IFOREST_PATH = ROOT_DIR / "artifacts" / "isolation_forest.pkl"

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


def connect_db():
    conn = get_connection(DB_DSN)
    conn.autocommit = True
    return conn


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


def has_recent_similar_alert(
    conn,
    sensor_id: str,
    alert_type: str,
    cooldown_sec: int = ALERT_COOLDOWN_SEC,
) -> bool:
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


def insert_alert(conn, now_utc: datetime, sensor_id: str, alert: dict) -> None:
    with conn.cursor() as cur:
        cur.execute(
            INSERT_ALERT_SQL,
            (
                now_utc,
                sensor_id,
                alert["component_type"],
                alert["alert_type"],
                alert["severity"],
                alert["usage_percentage"],
                alert["seconds_to_threshold"],
                alert["slope_per_sec"],
                alert["message"],
            ),
        )


def maybe_notify(
    notifier: Notifier,
    last_notified: dict[tuple[str, str], float],
    now_utc: datetime,
    sensor_id: str,
    alert: dict,
) -> None:
    if alert["severity"] != "CRITICAL":
        return
    key = (sensor_id, alert["alert_type"])
    now_ts = time.monotonic()
    if now_ts - last_notified.get(key, -1e9) < NOTIFY_COOLDOWN_SEC:
        return
    last_notified[key] = now_ts
    payload = {**alert, "time": now_utc.isoformat(), "sensor_id": sensor_id}
    try:
        notifier.send(payload)
    except Exception as exc:
        print(f"[NOTIFY-ERR] {sensor_id}: {exc}")


def check_iforest_anomaly(
    conn,
    detector: IsolationForestDetector | None,
    sensor_id: str,
    component_type: str,
) -> dict | None:
    if detector is None:
        return None

    sql = """
    SELECT
        time,
        sensor_id,
        COALESCE(domain, 'datacenter_res') AS domain,
        usage_percentage,
        COALESCE(secondary_value, 0.0) AS secondary_value,
        COALESCE(tertiary_value, 0.0) AS tertiary_value,
        COALESCE(health_score, 0.5) AS health_score
    FROM telemetry_metrics
    WHERE sensor_id = %s
    ORDER BY time DESC
    LIMIT %s
    """
    with conn.cursor() as cur:
        cur.execute(sql, (sensor_id, IFOREST_WINDOW))
        rows = cur.fetchall()
        columns = [desc[0] for desc in cur.description] if cur.description else []

    if not rows or not columns:
        return None

    df = pd.DataFrame(rows, columns=columns)
    scored = detector.score_dataframe(df)
    last = scored.iloc[-1]

    if not bool(last["is_anomaly"]):
        return None

    val = float(last["usage_percentage"])
    score = float(last["anomaly_score"])
    return {
        "component_type": component_type,
        "alert_type": "ML_ANOMALY",
        "severity": "CRITICAL" if val >= CRITICAL_THRESHOLD else "WARNING",
        "usage_percentage": round(val, 2),
        "seconds_to_threshold": None,
        "slope_per_sec": None,
        "message": f"IsolationForest wykrył anomalię: zużycie {val:.1f}% (score={score:.3f})",
    }


def load_iforest_detector() -> IsolationForestDetector | None:
    if not IFOREST_PATH.exists():
        print(f"[WARN] Brak artefaktu {IFOREST_PATH}. Detekcja IsolationForest jest wyłączona.")
        return None
    try:
        detector = IsolationForestDetector.load(IFOREST_PATH)
        print(f"[INFO] Załadowano model IsolationForest z {IFOREST_PATH}")
        return detector
    except Exception as exc:
        print(f"[WARN] Nie udało się wczytać IsolationForest: {exc}")
        return None


def main() -> None:
    conn = connect_db()
    notifier = build_notifier()
    iforest_detector = load_iforest_detector()
    last_notified: dict[tuple[str, str], float] = {}
    print("Alert worker uruchomiony...")

    try:
        while True:
            try:
                sensors = get_active_sensors(conn)
                now_utc = datetime.now(timezone.utc)

                for sensor_id, component_type in sensors:
                    pred = evaluate_sensor_trend(
                        conn,
                        sensor_id,
                        threshold=CRITICAL_THRESHOLD,
                        horizon_sec=HORIZON_SEC,
                    )
                    if pred and pred.get("seconds_to_threshold") is not None:
                        sec_to_thresh = float(pred["seconds_to_threshold"])
                        if 0 < sec_to_thresh <= HORIZON_SEC and not has_recent_similar_alert(
                            conn, sensor_id, "PREDICTED_OVERLOAD"
                        ):
                            current_usage = float(pred["current_usage"])
                            slope = pred.get("slope_per_sec")
                            severity = "CRITICAL" if sec_to_thresh <= 10 else "WARNING"
                            msg = (
                                f"Przewidywany próg {CRITICAL_THRESHOLD:.0f}% za "
                                f"{sec_to_thresh:.1f}s (aktualnie {current_usage:.1f}%)"
                            )
                            alert_payload = {
                                "component_type": component_type,
                                "alert_type": "PREDICTED_OVERLOAD",
                                "severity": severity,
                                "usage_percentage": current_usage,
                                "seconds_to_threshold": sec_to_thresh,
                                "slope_per_sec": slope,
                                "message": msg,
                            }
                            insert_alert(conn, now_utc, sensor_id, alert_payload)
                            maybe_notify(notifier, last_notified, now_utc, sensor_id, alert_payload)
                            print(f"[ALERT] {sensor_id}: {msg}")

                    try:
                        anomaly = check_iforest_anomaly(
                            conn, iforest_detector, sensor_id, component_type
                        )
                    except Exception as exc:
                        print(f"[WARN] Błąd IsolationForest dla {sensor_id}: {exc}")
                        anomaly = None

                    if anomaly and not has_recent_similar_alert(conn, sensor_id, "ML_ANOMALY"):
                        insert_alert(conn, now_utc, sensor_id, anomaly)
                        maybe_notify(notifier, last_notified, now_utc, sensor_id, anomaly)
                        print(f"[ALERT] {sensor_id}: {anomaly['message']}")

            except Exception as exc:
                print(f"[DB-ERR] {exc} — próba ponownego połączenia za 3s...")
                try:
                    conn.close()
                except Exception:
                    pass
                time.sleep(3.0)
                conn = connect_db()
                continue

            time.sleep(POLL_INTERVAL_SEC)
    except KeyboardInterrupt:
        print("\nZatrzymywanie alert workera...")
    finally:
        try:
            conn.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()