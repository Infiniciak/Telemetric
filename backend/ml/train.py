import json
import pickle
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, root_mean_squared_error

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from config import DB_DSN
from database import get_connection

WINDOW = 30
HORIZON_STEPS = 30
QUANTILES = {"q10": 0.1, "q50": 0.5, "q90": 0.9}

FEATURE_COLS = [
    "usage_percentage",
    "secondary_value",
    "tertiary_value",
    "health_score",
    "domain_code",
    "roll_mean",
    "roll_std",
    "roll_min",
    "roll_max",
    "diff_1",
    "slope_w",
]


def load_metrics_df() -> pd.DataFrame:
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
        return pd.DataFrame(rows, columns=cols)
    finally:
        conn.close()


def build_dataset(df: pd.DataFrame):
    frames: list[pd.DataFrame] = []

    for _, group in df.groupby("sensor_id", sort=False):
        g = group.sort_values("time").reset_index(drop=True).copy()
        s = pd.to_numeric(g["usage_percentage"], errors="coerce")

        g["domain_code"] = (g["domain"] == "datacenter").astype(float)
        g["roll_mean"] = s.rolling(WINDOW).mean()
        g["roll_std"] = s.rolling(WINDOW).std().fillna(0.0)
        g["roll_min"] = s.rolling(WINDOW).min()
        g["roll_max"] = s.rolling(WINDOW).max()
        g["diff_1"] = s.diff(1).fillna(0.0)
        g["slope_w"] = (s - s.shift(WINDOW - 1)) / max(WINDOW - 1, 1)
        g["target"] = s.shift(-HORIZON_STEPS)

        split_idx = int(len(g) * 0.8)
        g["split"] = np.where(np.arange(len(g)) < split_idx, "train", "test")
        frames.append(g)

    full = pd.concat(frames, ignore_index=True).dropna(subset=FEATURE_COLS + ["target"])
    train_df = full[full["split"] == "train"]
    test_df = full[full["split"] == "test"]
    return train_df[FEATURE_COLS], train_df["target"], test_df[FEATURE_COLS], test_df["target"]


def main() -> None:
    df = load_metrics_df()
    if len(df) < WINDOW + HORIZON_STEPS + 50:
        raise RuntimeError("Za mało próbek w telemetry_metrics do treningu modelu.")

    X_train, y_train, X_test, y_test = build_dataset(df)
    if len(X_train) == 0 or len(X_test) == 0:
        raise RuntimeError("Za mało danych po podziale train/test.")

    artifacts_dir = ROOT_DIR / "artifacts"
    artifacts_dir.mkdir(parents=True, exist_ok=True)

    preds_map: dict[str, np.ndarray] = {}
    mae_map: dict[str, float] = {}

    for name, q in QUANTILES.items():
        model = HistGradientBoostingRegressor(
            loss="quantile",
            quantile=q,
            max_iter=200,
            learning_rate=0.05,
            random_state=42,
        )
        model.fit(X_train, y_train)
        preds = model.predict(X_test)
        preds_map[name] = preds
        mae_map[f"mae_{name}"] = float(mean_absolute_error(y_test, preds))

        with (artifacts_dir / f"quantile_{name}.pkl").open("wb") as f:
            pickle.dump(model, f)

    p10, p50, p90 = preds_map["q10"], preds_map["q50"], preds_map["q90"]
    p10_c = np.minimum(p10, p50)
    p90_c = np.maximum(p90, p50)
    y_true = y_test.to_numpy()

    quantile_metrics = {
        **mae_map,
        "rmse_q50": float(root_mean_squared_error(y_true, p50)),
        "coverage_80_interval": float(np.mean((y_true >= p10_c) & (y_true <= p90_c))),
        "quantile_crossing_rate": float(np.mean((p10 > p50) | (p50 > p90))),
        "mean_interval_width": float(np.mean(p90_c - p10_c)),
        "n_samples": int(len(y_true)),
        "horizon_steps": HORIZON_STEPS,
    }

    metrics_path = artifacts_dir / "metrics.json"
    existing: dict = {}
    if metrics_path.exists():
        try:
            existing = json.loads(metrics_path.read_text(encoding="utf-8"))
        except Exception:
            existing = {}

    merged = {**existing, **quantile_metrics, "quantile_forecast": quantile_metrics}
    metrics_path.write_text(json.dumps(merged, indent=2), encoding="utf-8")

    eval_report = {
        "source_file": "eval_report.json",
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "features": FEATURE_COLS,
        "metrics": merged,
    }
    (artifacts_dir / "eval_report.json").write_text(json.dumps(eval_report, indent=2), encoding="utf-8")
    print("Zapisano modele do artifacts/. Metryki:", quantile_metrics)


if __name__ == "__main__":
    main()