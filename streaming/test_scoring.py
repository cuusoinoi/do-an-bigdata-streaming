"""Quick offline test: profile message shape + predict (no Spark/Kafka)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from scoring import EVAL_COL, PROFILE_COLS, build_feature_matrix, load_artifacts, load_profile_table, patch_pipeline_info_from_profile

patch_pipeline_info_from_profile()
info, model = load_artifacts()
profile = load_profile_table().head(10)

probs = model.predict_proba(build_feature_matrix(profile, info))[:, 1]
cols = ["msno", "gender", "cancel_rate", "total_active_days"]
if EVAL_COL in profile.columns:
    cols.append(EVAL_COL)
out = profile[cols].assign(churn_prob=probs.round(4))
print(out.to_string(index=False))
print(f"\nKafka message: msno + event_time + {len(PROFILE_COLS)} profile cols (no is_churn)")
print(f"Threshold {info.get('alert_threshold', 0.7)} -> alerts:", int((probs >= info.get("alert_threshold", 0.7)).sum()))
