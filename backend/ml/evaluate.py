import json
import pickle
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import mean_absolute_error, root_mean_squared_error

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from config import DB_DSN
from database import get_connection

WINDOW = 30
HORIZON_STEPS = 30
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


def build_features(df: pd.DataFrame):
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
        frames.append(g)

    full = (
        pd.concat(frames, ignore_index=True)
        .dropna(subset=FEATURE_COLS + ["target"])
        .sort_values("time")
        .reset_index(drop=True)
    )
    return full[FEATURE_COLS], full["target"], full["roll_mean"]


def pinball_loss(y_true: np.ndarray, y_pred: np.ndarray, quantile: float) -> float:
    diff = y_true - y_pred
    return float(np.mean(np.maximum(quantile * diff, (quantile - 1.0) * diff)))


def load_quantile_models(artifacts_dir: Path) -> dict[str, object]:
    models: dict[str, object] = {}
    for name in ("q10", "q50", "q90"):
        path = artifacts_dir / f"quantile_{name}.pkl"
        if not path.exists():
            raise FileNotFoundError(f"Brak artefaktu modelu: {path}. Najpierw uruchom train.py.")
        with path.open("rb") as f:
            models[name] = pickle.load(f)
    return models


def evaluate_alerts_summary() -> dict[str, object]:
    conn = get_connection(DB_DSN)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('public.telemetry_alerts');")
            if cur.fetchone()[0] is None:
                return {"alerts_table_present": False}

            cur.execute(
                """
                SELECT
                    COUNT(*) AS total_alerts,
                    COUNT(*) FILTER (WHERE severity ILIKE 'crit%' OR severity ILIKE 'high%') AS high_or_crit
                FROM telemetry_alerts;
                """
            )
            total, high_crit = cur.fetchone()
            return {
                "alerts_table_present": True,
                "total_alerts": int(total),
                "high_or_crit_alerts": int(high_crit),
            }
    finally:
        conn.close()


def main() -> None:
    df = load_metrics_df()
    if len(df) < WINDOW + HORIZON_STEPS + 50:
        raise RuntimeError("Za mało próbek w telemetry_metrics do ewaluacji.")

    X, y, roll_mean = build_features(df)
    split_idx = int(len(X) * 0.8)

    X_test = X.iloc[split_idx:]
    y_test = y.iloc[split_idx:].to_numpy(dtype=float)
    baseline_pred = roll_mean.iloc[split_idx:].to_numpy(dtype=float)

    artifacts_dir = ROOT_DIR / "artifacts"
    models = load_quantile_models(artifacts_dir)

    q10_pred = models["q10"].predict(X_test)
    q50_pred = models["q50"].predict(X_test)
    q90_pred = models["q90"].predict(X_test)

    coverage_80 = float(np.mean((y_test >= q10_pred) & (y_test <= q90_pred)))
    interval_width = float(np.mean(q90_pred - q10_pred))
    crossing_rate = float(np.mean((q10_pred > q50_pred) | (q50_pred > q90_pred)))

    report: dict[str, object] = {
        "samples_test": int(len(y_test)),
        "horizon_steps": HORIZON_STEPS,
        "baseline_roll_mean": {
            "mae": float(mean_absolute_error(y_test, baseline_pred)),
            "rmse": float(root_mean_squared_error(y_test, baseline_pred)),
        },
        "quantile_model": {
            "mae_q50": float(mean_absolute_error(y_test, q50_pred)),
            "rmse_q50": float(root_mean_squared_error(y_test, q50_pred)),
            "pinball_q10": pinball_loss(y_test, q10_pred, 0.1),
            "pinball_q50": pinball_loss(y_test, q50_pred, 0.5),
            "pinball_q90": pinball_loss(y_test, q90_pred, 0.9),
            "coverage_80_interval": coverage_80,
            "mean_interval_width": interval_width,
            "quantile_crossing_rate": crossing_rate,
        },
        "alerts": evaluate_alerts_summary(),
    }

    report_path = artifacts_dir / "eval_report.json"
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()