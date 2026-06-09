"""Build feature vectors and score churn probability (matches batch Bước 10)."""
import json
import pickle
from pathlib import Path

import numpy as np
import pandas as pd

ARTIFACTS = Path(__file__).resolve().parent / "artifacts"

# 25 cột profile (+ gender) → 27 feature sau OHE gender — input LightGBM
PROFILE_COLS = [
    "gender",
    "bd",
    "city",
    "registered_via",
    "membership_days",
    "total_active_days",
    "total_songs_25",
    "total_songs_50",
    "total_songs_75",
    "total_songs_985",
    "total_songs_100",
    "total_unique_songs",
    "total_listen_secs",
    "avg_daily_secs",
    "completion_rate",
    "total_transactions",
    "avg_amount_paid",
    "total_amount_paid",
    "avg_plan_price",
    "avg_plan_days",
    "total_auto_renew",
    "total_cancel",
    "cancel_rate",
    "main_payment_method",
    "cluster_label",
]

EVAL_COL = "is_churn"  # nhãn holdout — chỉ trong user_profile.parquet, không gửi Kafka


def load_profile_table(profile_path=None) -> pd.DataFrame:
    """Load user_profile.parquet (test holdout)."""
    base = ARTIFACTS
    path = Path(profile_path) if profile_path else base / "user_profile.parquet"
    return pd.read_parquet(path)


def load_artifacts(artifacts_dir=None):
    base = Path(artifacts_dir) if artifacts_dir else ARTIFACTS
    with open(base / "pipeline_info.json", encoding="utf-8") as f:
        info = json.load(f)
    with open(base / "lgbm_final.pkl", "rb") as f:
        model = pickle.load(f)
    return info, model


def patch_pipeline_info_from_profile(profile_path=None, out_path=None):
    """Add gender_categories (Spark StringIndexer order) and alert_threshold."""
    base = ARTIFACTS
    profile_path = Path(profile_path) if profile_path else base / "user_profile.parquet"
    out_path = Path(out_path) if out_path else base / "pipeline_info.json"

    with open(out_path, encoding="utf-8") as f:
        info = json.load(f)

    pdf = pd.read_parquet(profile_path, columns=["gender"])
    # StringIndexer: sort labels by frequency (desc) -> index 0, 1, 2
    categories = pdf["gender"].astype(str).value_counts().index.tolist()
    info["gender_categories"] = categories
    info["alert_threshold"] = info.get("alert_threshold", 0.7)

    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(info, f, indent=2)
    return categories


def build_feature_matrix(pdf: pd.DataFrame, info: dict) -> np.ndarray:
    """Raw profile rows -> scaled 27-dim matrix for LightGBM."""
    feature_names = info["feature_names"]
    means = np.array(info["scaler_mean"], dtype=np.float64)
    stds = np.array(info["scaler_std"], dtype=np.float64)
    stds = np.where(stds == 0, 1.0, stds)
    categories = info["gender_categories"]

    n = len(pdf)
    X = np.zeros((n, len(feature_names)), dtype=np.float64)

    col_idx = {name: i for i, name in enumerate(feature_names)}
    numeric_cols = [c for c in feature_names if not c.startswith("gender_ohe_")]

    for col in numeric_cols:
        if col in pdf.columns:
            X[:, col_idx[col]] = pd.to_numeric(pdf[col], errors="coerce").fillna(0).values

    genders = pdf["gender"].fillna("unknown").astype(str).replace("nan", "unknown")
    for i, gender in enumerate(genders):
        if gender in categories:
            j = categories.index(gender)
            X[i, col_idx[f"gender_ohe_{j}"]] = 1.0
        else:
            # handleInvalid='keep' -> unseen goes to extra bucket; fallback unknown
            if "unknown" in categories:
                j = categories.index("unknown")
                X[i, col_idx[f"gender_ohe_{j}"]] = 1.0

    return (X - means) / (stds + 1e-8)


def predict_churn(pdf: pd.DataFrame, info: dict, model) -> np.ndarray:
    X = build_feature_matrix(pdf, info)
    return model.predict_proba(X)[:, 1]
