"""
Tổng hợp kết quả Phase 2 — Kafka + Spark streaming pipeline.

Báo cáo chỉ gồm nội dung triển khai Phase 2:
  - độ phủ (bao nhiêu user được score)
  - throughput / thời gian xử lý
  - micro-batch Spark
  - output alert
  - đối chiếu score streaming vs predict offline (parity)

Không đánh giá chất lượng model (AUC, ROC, confusion matrix — thuộc Phase 1).

Usage (from DoAn/):
  python streaming/summarize_results.py
"""
import json
import sys
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent
ALERTS_DIR = ROOT / "output" / "alerts"
REPORT_DIR = ROOT / "output" / "report"
PROFILE_PATH = ROOT / "artifacts" / "user_profile.parquet"
INFO_PATHS = [ROOT / "artifacts" / "pipeline_info.json", ROOT.parent / "pipeline_info.json"]

SESSION_GAP_SEC = 600  # khoảng cách giữa 2 batch > 10 phút → phiên chạy khác

STALE_CHARTS = [
    "01_churn_prob_distribution.png",
    "01_churn_prob_by_label.png",
    "02_alert_counts.png",
    "02_roc_curve.png",
    "03_alerts_by_hour.png",
    "03_alerts_by_scored_at.png",
    "03_confusion_matrix.png",
    "04_threshold_tradeoff.png",
    "04_top_users_alerts.png",
    "05_metrics_by_cluster.png",
]


def load_alert_threshold() -> float:
    for path in INFO_PATHS:
        if path.exists():
            return float(json.loads(path.read_text(encoding="utf-8")).get("alert_threshold", 0.7))
    return 0.7


def _pick_latest_session(batch_df: pd.DataFrame) -> list[str]:
    """Chọn phiên chạy mới nhất (theo scored_at), tách phiên khi gap > SESSION_GAP_SEC."""
    ordered = batch_df.sort_values("scored_at").reset_index(drop=True)
    sessions: list[list[str]] = [[ordered.iloc[0]["batch_file"]]]
    for i in range(1, len(ordered)):
        gap = (ordered.iloc[i]["scored_at"] - ordered.iloc[i - 1]["scored_at"]).total_seconds()
        if gap > SESSION_GAP_SEC:
            sessions.append([ordered.iloc[i]["batch_file"]])
        else:
            sessions[-1].append(ordered.iloc[i]["batch_file"])

    def session_end(files: list[str]) -> pd.Timestamp:
        return batch_df.loc[batch_df["batch_file"].isin(files), "scored_at"].max()

    def session_users(files: list[str]) -> int:
        return int(batch_df.loc[batch_df["batch_file"].isin(files), "users"].sum())

    # Phiên mới nhất; nếu trùng thời điểm thì lấy phiên có nhiều user hơn.
    return max(sessions, key=lambda fs: (session_end(fs), session_users(fs)))


def load_results() -> tuple[pd.DataFrame, pd.DataFrame | None, int, dict]:
    """Return (per-user scores, per-batch stats, batch count, session meta)."""
    files = sorted(ALERTS_DIR.glob("*.parquet"))
    if files:
        parts = []
        batch_rows = []
        for path in files:
            part = pd.read_parquet(path)
            part["_batch_file"] = path.name
            if "scored_at" in part.columns:
                part["scored_at"] = pd.to_datetime(part["scored_at"], errors="coerce")
            batch_rows.append(
                {
                    "batch": path.stem,
                    "batch_file": path.name,
                    "users": len(part),
                    "alerts": int(part["alert_flag"].sum()) if "alert_flag" in part.columns else 0,
                    "scored_at": part["scored_at"].min() if "scored_at" in part.columns else pd.NaT,
                }
            )
            parts.append(part)

        raw = pd.concat(parts, ignore_index=True)
        batch_df = pd.DataFrame(batch_rows)
        latest_files = _pick_latest_session(batch_df[["batch_file", "scored_at", "users"]])
        session_raw = raw[raw["_batch_file"].isin(latest_files)].drop(columns=["_batch_file"])
        session_batches = batch_df[batch_df["batch_file"].isin(latest_files)].drop(columns=["batch_file"])

        meta = {
            "total_batches_on_disk": len(files),
            "session_batches": len(latest_files),
            "stale_batches": len(files) - len(latest_files),
            "raw_rows_before_dedup": len(session_raw),
        }
        if meta["stale_batches"] > 0:
            print(
                f"(Cảnh báo: bỏ {meta['stale_batches']} batch từ phiên chạy cũ — "
                "nên xóa alerts/ trước mỗi lần chạy)"
            )

        df = session_raw.drop_duplicates("msno", keep="last")
        return df, session_batches.drop(columns=["scored_at"], errors="ignore"), len(latest_files), meta

    csv_path = REPORT_DIR / "all_scored.csv"
    if csv_path.exists():
        print(f"(Không có parquet — đọc lại từ {csv_path})")
        df = pd.read_csv(csv_path)
        if "scored_at" in df.columns:
            df["scored_at"] = pd.to_datetime(df["scored_at"], errors="coerce")
        return df.drop_duplicates("msno", keep="last"), None, 0, {}

    raise FileNotFoundError(
        f"Không có parquet trong {ALERTS_DIR} và không có {csv_path}. "
        "Chạy run_stream.py + producer.py trước."
    )


def load_expected_users() -> int | None:
    if not PROFILE_PATH.exists():
        return None
    try:
        return int(pd.read_parquet(PROFILE_PATH, columns=["msno"])["msno"].nunique())
    except Exception:
        return None


def offline_parity(df: pd.DataFrame) -> dict | None:
    """So sánh churn_prob streaming với predict offline trên cùng profile."""
    if not PROFILE_PATH.exists():
        return None
    try:
        sys.path.insert(0, str(ROOT))
        from scoring import build_feature_matrix, load_artifacts, patch_pipeline_info_from_profile

        patch_pipeline_info_from_profile()
        info, model = load_artifacts()
        profile = pd.read_parquet(PROFILE_PATH)
        offline = model.predict_proba(build_feature_matrix(profile, info))[:, 1]
        ref = profile[["msno"]].assign(offline_prob=offline)
        merged = df.merge(ref, on="msno", how="inner")
        if merged.empty:
            return None
        diff = (merged["churn_prob"] - merged["offline_prob"]).abs()
        return {
            "compared_users": len(merged),
            "max_diff": float(diff.max()),
            "mean_diff": float(diff.mean()),
            "median_diff": float(diff.median()),
            "within_1e6": float((diff <= 1e-6).mean()),
            "within_1e4": float((diff <= 1e-4).mean()),
            "corr": float(merged["churn_prob"].corr(merged["offline_prob"])),
        }
    except Exception as exc:
        return {"error": str(exc)}


def pipeline_timing(df: pd.DataFrame) -> dict | None:
    if "scored_at" not in df.columns or df["scored_at"].isna().all():
        return None
    start = df["scored_at"].min()
    end = df["scored_at"].max()
    seconds = (end - start).total_seconds()
    users = len(df)
    by_min = df.groupby(df["scored_at"].dt.floor("min")).size()
    return {
        "start": start,
        "end": end,
        "duration_sec": seconds,
        "users_per_sec": users / seconds if seconds > 0 else None,
        "users_per_min": users / (seconds / 60) if seconds > 0 else None,
        "active_minutes": len(by_min),
        "peak_users_per_min": int(by_min.max()) if not by_min.empty else 0,
    }


def build_summary_lines(
    df: pd.DataFrame,
    batch_stats: pd.DataFrame | None,
    n_batches: int,
    expected: int | None,
    threshold: float,
    timing: dict | None,
    parity: dict | None,
    session_meta: dict,
) -> list[str]:
    alerts = int(df["alert_flag"].sum())
    lines = [
        "=== KKBox Phase 2 — Báo cáo Pipeline Streaming ===",
        "",
        "--- Kiến trúc ---",
        "Kafka (producer) → Spark Structured Streaming → LightGBM predict → alerts/",
        "1 message Kafka = 1 user (25 cột profile, không gửi is_churn).",
        f"Ngưỡng alert (pipeline_info): {threshold}",
        "",
        "--- Độ phủ ---",
    ]

    if expected is not None:
        missing = max(expected - len(df), 0)
        lines.extend(
            [
                f"User kỳ vọng (user_profile.parquet): {expected:,}",
                f"User scored (output streaming):     {len(df):,}",
                f"Thiếu / chưa score:                 {missing:,}",
                f"Tỷ lệ phủ:                          {len(df) / expected:.1%}",
            ]
        )
    else:
        lines.append(f"User scored: {len(df):,} (không có user_profile.parquet để đối chiếu)")

    lines.extend(
        [
            "",
            "--- Spark micro-batch ---",
        ]
    )
    if session_meta.get("stale_batches", 0) > 0:
        lines.append(
            f"Batch trên disk: {session_meta['total_batches_on_disk']:,} "
            f"(đã lọc {session_meta['stale_batches']:,} batch phiên cũ)"
        )
    lines.append(f"Batch phiên chạy hiện tại: {n_batches:,}")
    if batch_stats is not None and not batch_stats.empty:
        lines.extend(
            [
                f"User / batch — min: {batch_stats['users'].min():,} | "
                f"max: {batch_stats['users'].max():,} | "
                f"trung bình: {batch_stats['users'].mean():.1f}",
                f"Alert / batch — min: {batch_stats['alerts'].min():,} | "
                f"max: {batch_stats['alerts'].max():,} | "
                f"trung bình: {batch_stats['alerts'].mean():.1f}",
            ]
        )

    lines.extend(
        [
            "",
            "--- Output scoring ---",
            f"Alert @ {threshold}: {alerts:,} ({alerts / len(df):.1%})",
            f"churn_prob — TB: {df['churn_prob'].mean():.4f} | "
            f"trung vị: {df['churn_prob'].median():.4f} | "
            f"min/max: {df['churn_prob'].min():.4f} / {df['churn_prob'].max():.4f}",
        ]
    )

    lines.extend(
        [
            "",
            "--- Thời gian xử lý ---",
            "Giải thích:",
            "  • scored_at = lúc Spark GHI micro-batch (cả batch cùng 1 timestamp).",
            "  • Spark trigger mỗi 10 giây; producer @ 2000 msg/s → gửi ~165k msg trong ~83 giây.",
            "  • Option A: mỗi message chỉ predict profile tĩnh (không aggregate log ngày) → rất nhanh.",
            "  • Throughput dưới đây = wall-clock từ batch đầu đến batch cuối của phiên chạy.",
        ]
    )
    if timing:
        lines.extend(
            [
                f"Bắt đầu ghi batch:  {timing['start']}",
                f"Kết thúc ghi batch: {timing['end']}",
                f"Thời lượng: {timing['duration_sec']:.1f} giây (~{timing['duration_sec']/60:.1f} phút)",
                f"Số phút có dữ liệu: {timing['active_minutes']}",
                f"Cao điểm: {timing['peak_users_per_min']:,} user trong 1 phút",
            ]
        )
        if timing["users_per_sec"] is not None:
            lines.append(
                f"Throughput trung bình: {timing['users_per_sec']:.0f} user/giây "
                f"({timing['users_per_min']:.0f} user/phút)"
            )

    if parity:
        lines.append("")
        lines.append("--- Đối chiếu streaming vs predict offline ---")
        if "error" in parity:
            lines.append(f"(Không tính được: {parity['error']})")
        else:
            lines.extend(
                [
                    f"User so sánh: {parity['compared_users']:,}",
                    f"Correlation churn_prob: {parity['corr']:.6f}",
                    f"Sai khác tuyệt đối — max: {parity['max_diff']:.2e} | "
                    f"TB: {parity['mean_diff']:.2e} | trung vị: {parity['median_diff']:.2e}",
                    f"Khớp trong 1e-6: {parity['within_1e6']:.1%} | trong 1e-4: {parity['within_1e4']:.1%}",
                ]
            )

    lines.extend(
        [
            "",
            "--- Số alert theo ngưỡng (vận hành) ---",
            "threshold | alerts   | alert%",
        ]
    )
    for t in [0.5, 0.6, 0.7, 0.8, 0.9]:
        n = int((df["churn_prob"] >= t).sum())
        lines.append(f"  {t:.1f}    | {n:>7,} | {n / len(df):>5.1%}")

    return lines


def write_summary(
    df: pd.DataFrame,
    batch_stats: pd.DataFrame | None,
    n_batches: int,
    expected: int | None,
    threshold: float,
    timing: dict | None,
    parity: dict | None,
    session_meta: dict,
) -> None:
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    alerts = df[df["alert_flag"]]

    lines = build_summary_lines(
        df, batch_stats, n_batches, expected, threshold, timing, parity, session_meta
    )
    text = "\n".join(lines)
    (REPORT_DIR / "summary.txt").write_text(text, encoding="utf-8")
    print(text)

    export_cols = ["msno", "churn_prob", "alert_flag", "scored_at"]
    export_cols = [c for c in export_cols if c in df.columns]
    df[export_cols].to_csv(REPORT_DIR / "all_scored.csv", index=False)
    alerts[export_cols].sort_values("churn_prob", ascending=False).to_csv(
        REPORT_DIR / "alerts_only.csv", index=False
    )
    if batch_stats is not None:
        batch_stats.to_csv(REPORT_DIR / "batch_stats.csv", index=False)
    print(f"\nSaved: {REPORT_DIR / 'summary.txt'}")
    print(f"Saved: {REPORT_DIR / 'all_scored.csv'}")
    print(f"Saved: {REPORT_DIR / 'alerts_only.csv'}")
    if batch_stats is not None:
        print(f"Saved: {REPORT_DIR / 'batch_stats.csv'}")


def plot_charts(
    df: pd.DataFrame,
    batch_stats: pd.DataFrame | None,
    threshold: float,
    timing: dict | None,
) -> None:
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    alerts = df[df["alert_flag"]]

    if timing and "scored_at" in df.columns and df["scored_at"].notna().any():
        by_min = df.groupby(df["scored_at"].dt.floor("min")).size()
        fig, ax = plt.subplots(figsize=(9, 4))
        x = range(len(by_min))
        ax.bar(x, by_min.values, color="#4C72B0")
        ax.set_xticks(list(x))
        ax.set_xticklabels([str(t)[11:16] for t in by_min.index], rotation=45, ha="right")
        ax.set_xlabel("Phút xử lý (scored_at)")
        ax.set_ylabel("User scored")
        ax.set_title("Throughput pipeline — user scored theo phút")
        fig.tight_layout()
        fig.savefig(REPORT_DIR / "01_throughput_by_minute.png", dpi=150)
        plt.close(fig)

        ordered = df.sort_values("scored_at")
        cum = np.arange(1, len(ordered) + 1)
        fig, ax = plt.subplots(figsize=(9, 4))
        ax.plot(ordered["scored_at"], cum, color="#4C72B0", linewidth=1.5)
        ax.set_xlabel("Thời gian (scored_at)")
        ax.set_ylabel("User scored tích lũy")
        ax.set_title("Tiến độ xử lý streaming")
        fig.tight_layout()
        fig.savefig(REPORT_DIR / "02_cumulative_users.png", dpi=150)
        plt.close(fig)

    fig, ax = plt.subplots(figsize=(8, 4))
    ax.hist(df["churn_prob"], bins=40, color="#4C72B0", edgecolor="white")
    ax.axvline(threshold, color="#C44E52", linestyle="--", label=f"Ngưỡng alert ({threshold})")
    ax.set_xlabel("churn_prob (output Spark)")
    ax.set_ylabel("Số user")
    ax.set_title("Phân bố score do pipeline streaming sinh ra")
    ax.legend()
    fig.tight_layout()
    fig.savefig(REPORT_DIR / "03_churn_prob_output.png", dpi=150)
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(5, 4))
    counts = [len(df) - len(alerts), len(alerts)]
    ax.bar(["Không alert", "Alert"], counts, color=["#55A868", "#C44E52"])
    ax.set_ylabel("Số user")
    ax.set_title(f"Kết quả alert sink @ {threshold}")
    for i, v in enumerate(counts):
        ax.text(i, v + max(counts) * 0.02, f"{v:,}", ha="center")
    fig.tight_layout()
    fig.savefig(REPORT_DIR / "04_alert_sink.png", dpi=150)
    plt.close(fig)

    if batch_stats is not None and not batch_stats.empty:
        fig, ax = plt.subplots(figsize=(10, 4))
        x = range(len(batch_stats))
        ax.bar(x, batch_stats["users"], color="#8172B2", alpha=0.85, label="User / batch")
        ax2 = ax.twinx()
        ax2.plot(x, batch_stats["alerts"], "o-", color="#C44E52", label="Alert / batch")
        ax.set_xlabel("Micro-batch Spark (thứ tự)")
        ax.set_ylabel("User / batch")
        ax2.set_ylabel("Alert / batch")
        ax.set_title("Kích thước micro-batch Spark")
        lines1, labels1 = ax.get_legend_handles_labels()
        lines2, labels2 = ax2.get_legend_handles_labels()
        ax.legend(lines1 + lines2, labels1 + labels2, loc="upper right", fontsize=8)
        fig.tight_layout()
        fig.savefig(REPORT_DIR / "05_batch_sizes.png", dpi=150)
        plt.close(fig)

    for name in STALE_CHARTS:
        path = REPORT_DIR / name
        if path.exists():
            path.unlink()

    print(f"Charts saved in: {REPORT_DIR}")


def main():
    threshold = load_alert_threshold()
    df, batch_stats, n_batches, session_meta = load_results()
    expected = load_expected_users()
    timing = pipeline_timing(df)
    parity = offline_parity(df)
    write_summary(df, batch_stats, n_batches, expected, threshold, timing, parity, session_meta)
    plot_charts(df, batch_stats, threshold, timing)


if __name__ == "__main__":
    main()
