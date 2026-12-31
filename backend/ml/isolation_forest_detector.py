import pickle
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

WINDOW = 30
FEATURE_COLS = [
    "usage_percentage",
    "secondary_value",
    "tertiary_value",
    "health_score",
    "domain_code",
    "roll_mean",
    "roll_std",
    "diff_1",
]


def build_iforest_features(df: pd.DataFrame) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []

    for _, group in df.groupby("sensor_id", sort=False):
        g = group.sort_values("time").reset_index(drop=True).copy()
        s = pd.to_numeric(g["usage_percentage"], errors="coerce").fillna(0.0)

        domain_series = (
            g["domain"]
            if "domain" in g.columns
            else pd.Series("datacenter_res", index=g.index)
        )
        g["domain_code"] = (domain_series.fillna("datacenter_res") == "datacenter").astype(float)

        secondary = g["secondary_value"] if "secondary_value" in g.columns else 0.0
        tertiary = g["tertiary_value"] if "tertiary_value" in g.columns else 0.0
        health = g["health_score"] if "health_score" in g.columns else 0.5

        g["secondary_value"] = pd.to_numeric(secondary, errors="coerce").fillna(0.0)
        g["tertiary_value"] = pd.to_numeric(tertiary, errors="coerce").fillna(0.0)
        g["health_score"] = pd.to_numeric(health, errors="coerce").fillna(0.5)

        g["roll_mean"] = s.rolling(WINDOW, min_periods=1).mean()
        g["roll_std"] = s.rolling(WINDOW, min_periods=1).std().fillna(0.0)
        g["diff_1"] = s.diff(1).fillna(0.0)
        frames.append(g)

    full = pd.concat(frames, ignore_index=True)
    X = full[FEATURE_COLS].replace([np.inf, -np.inf], np.nan)
    return X.ffill().bfill().fillna(0.0)


class IsolationForestDetector:
    def __init__(
        self,
        contamination: float = 0.02,
        n_estimators: int = 200,
        random_state: int = 42,
    ) -> None:
        self.contamination = contamination
        self.n_estimators = n_estimators
        self.pipeline = Pipeline(
            steps=[
                ("scaler", StandardScaler()),
                (
                    "model",
                    IsolationForest(
                        n_estimators=n_estimators,
                        contamination=contamination,
                        random_state=random_state,
                        n_jobs=-1,
                    ),
                ),
            ]
        )
        self.is_fitted = False

    def fit(self, df: pd.DataFrame) -> "IsolationForestDetector":
        ordered = df.sort_values("time").reset_index(drop=True)
        X = build_iforest_features(ordered)
        self.pipeline.fit(X)
        self.is_fitted = True
        return self

    def score_dataframe(self, df: pd.DataFrame) -> pd.DataFrame:
        if not self.is_fitted:
            raise RuntimeError("Model IsolationForest nie został wytrenowany ani wczytany.")

        ordered = df.sort_values("time").reset_index(drop=True).copy()
        X = build_iforest_features(ordered)

        scaler: StandardScaler = self.pipeline.named_steps["scaler"]
        model: IsolationForest = self.pipeline.named_steps["model"]

        X_scaled = scaler.transform(X)
        preds = model.predict(X_scaled)
        raw_scores = model.decision_function(X_scaled)

        cols = [c for c in ("time", "sensor_id", "domain", "usage_percentage") if c in ordered.columns]
        out = ordered[cols].copy()
        out["is_anomaly"] = preds == -1
        out["anomaly_score"] = (-raw_scores).astype(float)
        return out

    def save(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("wb") as f:
            pickle.dump(
                {
                    "pipeline": self.pipeline,
                    "is_fitted": self.is_fitted,
                    "contamination": self.contamination,
                    "n_estimators": self.n_estimators,
                },
                f,
            )

    @classmethod
    def load(cls, path: Path) -> "IsolationForestDetector":
        with path.open("rb") as f:
            payload: dict[str, Any] = pickle.load(f)
        obj = cls(
            contamination=float(payload.get("contamination", 0.02)),
            n_estimators=int(payload.get("n_estimators", 200)),
        )
        obj.pipeline = payload["pipeline"]
        obj.is_fitted = bool(payload.get("is_fitted", True))
        return obj