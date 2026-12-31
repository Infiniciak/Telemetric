import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from backend.ml.isolation_forest_detector import FEATURE_COLS, IsolationForestDetector
from config import DB_DSN
from database import get_connection


def main() -> None:
    conn = get_connection(DB_DSN)
    try:
        query = """
            SELECT
                time,
                sensor_id,
                COALESCE(domain, 'datacenter_res') AS domain,
                usage_percentage,
                COALESCE(secondary_value, 0.0) AS secondary_value,
                COALESCE(tertiary_value, 0.0) AS tertiary_value,
                COALESCE(health_score, 0.5) AS health_score
            FROM telemetry_metrics
            ORDER BY sensor_id, time ASC;
        """
        with conn.cursor() as cur:
            cur.execute(query)
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description] if cur.description else []
        df = pd.DataFrame(rows, columns=cols)
    finally:
        conn.close()

    if len(df) < 100:
        raise RuntimeError("Za mało próbek do treningu Isolation Forest.")

    detector = IsolationForestDetector(contamination=0.02, n_estimators=200)
    detector.fit(df)

    artifacts_dir = ROOT_DIR / "artifacts"
    out_path = artifacts_dir / "isolation_forest.pkl"
    detector.save(out_path)

    metrics_path = artifacts_dir / "metrics.json"
    metrics: dict = {}
    if metrics_path.exists():
        try:
            metrics = json.loads(metrics_path.read_text(encoding="utf-8"))
        except Exception:
            metrics = {}

    scored = detector.score_dataframe(df)
    metrics["isolation_forest"] = {
        "samples": int(len(df)),
        "contamination": detector.contamination,
        "n_estimators": detector.n_estimators,
        "anomaly_rate": float(scored["is_anomaly"].mean()),
        "features": FEATURE_COLS,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    metrics_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(f"Zapisano model do {out_path} oraz zaktualizowano {metrics_path}")


if __name__ == "__main__":
    main()