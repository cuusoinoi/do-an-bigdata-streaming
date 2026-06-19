"""
Streamlit dashboard — theo dõi tiến trình streaming + xem báo cáo Phase 2.

Chạy từ thư mục DoAn/:
  streamlit run streaming/dashboard.py
"""
import re
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent
PROJECT_ROOT = ROOT.parent
SUMMARIZE_SCRIPT = ROOT / "summarize_results.py"
sys.path.insert(0, str(ROOT))

from summarize_results import (  # noqa: E402
    ALERTS_DIR,
    REPORT_DIR,
    _pick_latest_session,
    load_alert_threshold,
    load_expected_users,
)

REPORT_CHARTS = [
    ("01_throughput_by_minute.png", "Throughput theo phút"),
    ("02_cumulative_users.png", "User tích lũy"),
    ("03_churn_prob_output.png", "Phân bố churn_prob"),
    ("04_alert_sink.png", "Alert vs không alert"),
    ("05_batch_sizes.png", "Kích thước micro-batch"),
]


def _parse_int(s: str) -> int:
    return int(s.replace(",", ""))


def _parse_summary(text: str) -> dict:
    """Trích KPI từ summary.txt để hiển thị card."""
    patterns = {
        "expected": r"User kỳ vọng.*?:\s*([\d,]+)",
        "scored": r"User scored.*?:\s*([\d,]+)",
        "coverage": r"Tỷ lệ phủ:\s*([\d.]+%)",
        "alerts": r"Alert @ [\d.]+:\s*([\d,]+)",
        "alert_pct": r"Alert @ [\d.]+:\s*[\d,]+ \(([\d.]+%)\)",
        "n_batches": r"Batch phiên chạy hiện tại:\s*([\d,]+)",
        "duration_sec": r"Thời lượng:\s*([\d.]+) giây",
        "throughput": r"Throughput trung bình:\s*([\d,]+) user/giây",
    }
    out: dict = {}
    for key, pat in patterns.items():
        if m := re.search(pat, text):
            val = m.group(1)
            if key in {"expected", "scored", "alerts", "n_batches", "throughput"}:
                out[key] = _parse_int(val)
            elif key == "duration_sec":
                out[key] = float(val)
            else:
                out[key] = val
    return out


def _split_summary_sections(text: str) -> dict[str, list[str]]:
    sections: dict[str, list[str]] = {}
    current: str | None = None
    for line in text.splitlines():
        if line.startswith("--- ") and line.endswith(" ---"):
            current = line.removeprefix("--- ").removesuffix(" ---").strip()
            sections[current] = []
        elif current is not None:
            sections[current].append(line)
    return sections


def _kv_table(lines: list[str], *, skip_prefixes: tuple[str, ...] = ()) -> pd.DataFrame:
    rows: list[dict[str, str]] = []
    for line in lines:
        s = line.strip()
        if not s or any(s.startswith(p) for p in skip_prefixes):
            continue
        if ":" not in s:
            continue
        key, val = s.split(":", 1)
        rows.append({"Chỉ số": key.strip(), "Giá trị": val.strip()})
    return pd.DataFrame(rows)


def _parse_threshold_table(lines: list[str]) -> pd.DataFrame:
    rows: list[dict[str, str]] = []
    for line in lines:
        s = line.strip()
        if not s or "threshold" in s.lower():
            continue
        parts = [p.strip() for p in s.split("|")]
        if len(parts) >= 3:
            rows.append({"Ngưỡng": parts[0], "Số alert": parts[1], "Tỷ lệ alert": parts[2]})
    return pd.DataFrame(rows)


def _parse_churn_stats(line: str) -> pd.DataFrame:
    """Parse: churn_prob — TB: 0.1691 | trung vị: ... | min/max: ..."""
    if "—" not in line and "-" not in line:
        return pd.DataFrame()
    body = line.split("—", 1)[-1].strip() if "—" in line else line
    parts = [p.strip() for p in body.split("|")]
    rows = []
    for part in parts:
        if ":" in part:
            k, v = part.split(":", 1)
            rows.append({"Thống kê": k.strip(), "Giá trị": v.strip()})
    return pd.DataFrame(rows)


def render_summary_detail(text: str) -> None:
    sections = _split_summary_sections(text)

    if arch := sections.get("Kiến trúc"):
        st.markdown("##### Kiến trúc pipeline")
        flow = next((ln.strip() for ln in arch if "→" in ln), "")
        if flow:
            st.info(flow)
        notes = [ln.strip() for ln in arch if ln.strip() and "→" not in ln]
        if notes:
            for note in notes:
                st.caption(note)

    col_l, col_r = st.columns(2)

    if coverage := sections.get("Độ phủ"):
        with col_l:
            st.markdown("##### Độ phủ user")
            df = _kv_table(coverage)
            if not df.empty:
                st.dataframe(df, width="stretch", hide_index=True)

    if batch := sections.get("Spark micro-batch"):
        with col_r:
            st.markdown("##### Spark micro-batch")
            df = _kv_table(batch)
            if not df.empty:
                st.dataframe(df, width="stretch", hide_index=True)

    if scoring := sections.get("Output scoring"):
        st.markdown("##### Kết quả scoring")
        alert_line = next((ln for ln in scoring if ln.strip().startswith("Alert @")), "")
        churn_line = next((ln for ln in scoring if "churn_prob" in ln), "")
        s1, s2 = st.columns(2)
        with s1:
            if alert_line:
                st.metric("Alert", alert_line.split(":", 1)[-1].strip())
        with s2:
            churn_df = _parse_churn_stats(churn_line)
            if not churn_df.empty:
                st.dataframe(churn_df, width="stretch", hide_index=True)

    if timing := sections.get("Thời gian xử lý"):
        st.markdown("##### Thời gian xử lý")
        bullets = [
            ln.strip().lstrip("•").strip()
            for ln in timing
            if ln.strip() and "•" in ln
        ]
        kv_lines = [
            ln
            for ln in timing
            if ln.strip() and not ln.strip().startswith("Giải thích") and "•" not in ln
        ]
        t_left, t_right = st.columns([1, 1])
        with t_left:
            df = _kv_table(kv_lines)
            if not df.empty:
                st.dataframe(df, width="stretch", hide_index=True)
        with t_right:
            if bullets:
                st.markdown("**Ghi chú**")
                for b in bullets:
                    st.markdown(f"- {b}")

    if thresholds := sections.get("Số alert theo ngưỡng (vận hành)"):
        st.markdown("##### Alert theo ngưỡng")
        df = _parse_threshold_table(thresholds)
        if not df.empty:
            st.dataframe(df, width="stretch", hide_index=True)


def _has_alert_files() -> bool:
    return any(ALERTS_DIR.glob("*.parquet"))


def run_summarize_script() -> tuple[bool, str]:
    """Chạy summarize_results.py (cùng lệnh CMD 4)."""
    try:
        proc = subprocess.run(
            [sys.executable, str(SUMMARIZE_SCRIPT)],
            cwd=str(PROJECT_ROOT),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=600,
        )
    except subprocess.TimeoutExpired:
        return False, "Quá thời gian chờ (10 phút)."
    except Exception as exc:
        return False, str(exc)

    output = "\n".join(s for s in (proc.stdout, proc.stderr) if s).strip()
    if proc.returncode != 0:
        return False, output or f"Thoát với mã lỗi {proc.returncode}."
    return True, output


def _render_summarize_button(*, in_sidebar: bool) -> None:
    has_alerts = _has_alert_files()
    label = "Tạo / cập nhật báo cáo"
    help_text = (
        "Chạy `python streaming\\summarize_results.py` — đọc `alerts/` và sinh report/."
        if has_alerts
        else "Cần có file `streaming/output/alerts/batch_*.parquet` trước."
    )
    btn_kwargs: dict = {
        "disabled": not has_alerts,
        "help": help_text,
        "key": "summarize_btn_sidebar" if in_sidebar else "summarize_btn_report",
    }
    if in_sidebar:
        btn_kwargs["width"] = "stretch"
    clicked = st.button(label, **btn_kwargs)
    if not clicked:
        return

    with st.spinner("Đang chạy summarize_results.py (thường 1–3 phút)..."):
        ok, log = run_summarize_script()

    if ok:
        load_live_snapshot.clear()
        st.success("Đã tạo báo cáo trong `streaming/output/report/`.")
        if log:
            with st.expander("Log script"):
                st.code(log[-6000:] if len(log) > 6000 else log)
        st.rerun()
    else:
        st.error("Không tạo được báo cáo.")
        if log:
            st.code(log[-6000:] if len(log) > 6000 else log)


def _batch_meta(path: Path) -> dict:
    """Chỉ đọc cột nhẹ — không load toàn bộ user vào RAM cho concat."""
    df = pd.read_parquet(path, columns=["alert_flag", "scored_at"])
    scored_at = pd.NaT
    if "scored_at" in df.columns:
        scored_at = pd.to_datetime(df["scored_at"], errors="coerce").min()
    alerts = int(df["alert_flag"].sum()) if "alert_flag" in df.columns else 0
    return {
        "batch": path.stem,
        "batch_file": path.name,
        "users": len(df),
        "alerts": alerts,
        "scored_at": scored_at,
    }


@st.cache_data(ttl=3, show_spinner=False)
def load_live_snapshot() -> dict | None:
    """
    Snapshot nhẹ từ alerts/*.parquet — KPI + batch charts, không concat 165k dòng.
    Trả về None nếu chưa có parquet (live pipeline chưa ghi batch).
    """
    files = sorted(ALERTS_DIR.glob("*.parquet"))
    if not files:
        return None

    batch_df = pd.DataFrame([_batch_meta(p) for p in files])
    latest_files = _pick_latest_session(batch_df[["batch_file", "scored_at", "users"]])
    session = batch_df[batch_df["batch_file"].isin(latest_files)].copy()
    session = session.sort_values("scored_at").reset_index(drop=True)
    session["cum_users"] = session["users"].cumsum()

    top_alerts = pd.DataFrame()
    latest_path = ALERTS_DIR / latest_files[-1]
    if latest_path.exists():
        latest = pd.read_parquet(
            latest_path,
            columns=["msno", "churn_prob", "alert_flag", "scored_at"],
        )
        if "alert_flag" in latest.columns and "churn_prob" in latest.columns:
            flagged = latest[latest["alert_flag"]]
            if not flagged.empty:
                top_alerts = flagged.nlargest(10, "churn_prob")

    return {
        "scored": int(session["users"].sum()),
        "alerts": int(session["alerts"].sum()),
        "n_batches": len(latest_files),
        "batch_stats": session,
        "top_alerts": top_alerts,
        "meta": {
            "total_batches_on_disk": len(files),
            "stale_batches": len(files) - len(latest_files),
        },
    }


def _status_label(scored: int, expected: int | None) -> str:
    if scored == 0:
        return "Chờ dữ liệu"
    if expected and scored >= expected:
        return "Hoàn tất"
    return "Đang chạy"


def render_live_tab(expected: int | None, threshold: float) -> None:
    snap = load_live_snapshot()

    if snap is None:
        st.info(
            "Chưa có file `streaming/output/alerts/batch_*.parquet`.\n\n"
            "Chạy pipeline: **Kafka** → `run_stream.py` → `producer.py`.\n\n"
            "Nếu đã chạy xong và chỉ xem báo cáo, chuyển sang **Báo cáo**."
        )
        if (REPORT_DIR / "summary.txt").exists():
            st.caption("Có `report/summary.txt` từ lần chạy trước — dùng tab Báo cáo.")
        return

    scored = snap["scored"]
    alerts = snap["alerts"]
    n_batches = snap["n_batches"]
    batch_stats = snap["batch_stats"]
    meta = snap["meta"]
    coverage = (scored / expected * 100) if expected else None

    st.subheader(_status_label(scored, expected))
    if meta.get("stale_batches", 0) > 0:
        st.warning(
            f"Có {meta['stale_batches']} batch phiên cũ trên disk (đã lọc). "
            "Nên xóa `streaming/output/` trước mỗi lần chạy."
        )

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("User scored", f"{scored:,}")
    c2.metric("Alert", f"{alerts:,}")
    c3.metric("Micro-batch", n_batches)
    if coverage is not None:
        c4.metric("Độ phủ", f"{coverage:.1f}%", delta=f"{scored:,} / {expected:,}")
    else:
        c4.metric("Độ phủ", "—")

    if expected:
        st.progress(min(scored / expected, 1.0))

    if batch_stats["scored_at"].notna().any():
        st.markdown("**Tiến độ tích lũy (theo micro-batch)**")
        cum_chart = batch_stats.set_index("scored_at")[["cum_users"]]
        st.line_chart(cum_chart)

    st.markdown("**User / micro-batch**")
    batch_chart = batch_stats.copy()
    batch_chart["batch_idx"] = range(1, len(batch_chart) + 1)
    st.bar_chart(batch_chart.set_index("batch_idx")[["users", "alerts"]])

    top = snap["top_alerts"]
    if not top.empty:
        st.markdown(f"**Top 10 alert (batch mới nhất)** — ngưỡng {threshold}")
        show_cols = [c for c in ["msno", "churn_prob", "scored_at"] if c in top.columns]
        st.dataframe(top[show_cols], width="stretch", hide_index=True)

    if expected and scored >= expected:
        st.success(
            "Đã score đủ user. Bấm **Tạo / cập nhật báo cáo** ở sidebar "
            "để sinh summary + biểu đồ, rồi chuyển sang tab **Báo cáo**."
        )


@st.fragment(run_every=timedelta(seconds=5))
def live_panel_auto(expected: int | None, threshold: float) -> None:
    render_live_tab(expected, threshold)


@st.fragment
def live_panel_manual(expected: int | None, threshold: float) -> None:
    render_live_tab(expected, threshold)


def render_report_tab(threshold: float) -> None:
    summary_path = REPORT_DIR / "summary.txt"
    if not summary_path.exists():
        st.subheader("Báo cáo vận hành pipeline")
        st.info(
            "Chưa có báo cáo. Sau khi Spark kết thúc và đã có file trong `alerts/`, "
            "bấm nút bên dưới để tạo `summary.txt`, biểu đồ PNG và CSV."
        )
        _render_summarize_button(in_sidebar=False)
        return

    text = summary_path.read_text(encoding="utf-8")
    metrics = _parse_summary(text)
    mtime = datetime.fromtimestamp(summary_path.stat().st_mtime)

    st.subheader("Báo cáo vận hành pipeline")
    st.caption(f"Cập nhật lần cuối: {mtime:%d/%m/%Y %H:%M:%S}")

    col_btn, _ = st.columns([1, 3])
    with col_btn:
        _render_summarize_button(in_sidebar=False)

    c1, c2, c3 = st.columns(3)
    if "scored" in metrics and "expected" in metrics:
        c1.metric("User scored", f"{metrics['scored']:,}", delta=f"/ {metrics['expected']:,}")
    elif "scored" in metrics:
        c1.metric("User scored", f"{metrics['scored']:,}")
    if "coverage" in metrics:
        c2.metric("Độ phủ", metrics["coverage"])
    if "alerts" in metrics:
        delta = metrics.get("alert_pct", "")
        c3.metric(f"Alert @ {threshold}", f"{metrics['alerts']:,}", delta=delta or None)

    c5, c6, c7 = st.columns(3)
    if "n_batches" in metrics:
        c5.metric("Micro-batch", f"{metrics['n_batches']:,}")
    if "duration_sec" in metrics:
        mins = metrics["duration_sec"] / 60
        c6.metric("Thời lượng", f"{metrics['duration_sec']:.0f}s", delta=f"~{mins:.1f} phút")
    if "throughput" in metrics:
        c7.metric("Throughput", f"{metrics['throughput']:,}/s")

    chart_paths = [(f, t) for f, t in REPORT_CHARTS if (REPORT_DIR / f).exists()]
    if chart_paths:
        st.markdown("#### Biểu đồ")
        for i in range(0, len(chart_paths), 2):
            cols = st.columns(2)
            for j, (filename, title) in enumerate(chart_paths[i : i + 2]):
                with cols[j]:
                    st.markdown(f"**{title}**")
                    st.image(str(REPORT_DIR / filename), width="stretch")
    else:
        st.caption("Chưa có biểu đồ PNG — chạy `summarize_results.py`.")

    alerts_csv = REPORT_DIR / "alerts_only.csv"
    if alerts_csv.exists():
        alerts_all = pd.read_csv(
            alerts_csv,
            usecols=lambda c: c in {"msno", "churn_prob", "scored_at", "alert_flag"},
        )
        alerts_df = alerts_all
        if "churn_prob" in alerts_df.columns:
            alerts_df = alerts_df.nlargest(50, "churn_prob").copy()
            alerts_df["churn_prob"] = alerts_df["churn_prob"].map(lambda x: f"{x:.4f}")
        st.markdown(f"#### Top 50 user cần chú ý ({len(alerts_all):,} alert tổng)")
        st.dataframe(alerts_df, width="stretch", hide_index=True)

    st.divider()
    st.markdown("#### Chi tiết báo cáo")
    render_summary_detail(text)


def main() -> None:
    st.set_page_config(
        page_title="KKBox Phase 2 — Streaming Monitor",
        page_icon="📊",
        layout="wide",
    )
    st.title("KKBox Churn — Phase 2 Streaming Monitor")

    threshold = load_alert_threshold()
    expected = load_expected_users()

    with st.sidebar:
        st.header("Cài đặt")
        if expected:
            st.write(f"User kỳ vọng: **{expected:,}**")
        st.write(f"Ngưỡng alert: **{threshold}**")
        auto_refresh = st.checkbox(
            "Tự động refresh (5 giây)",
            value=False,
            help="Chỉ áp dụng khi đang xem Theo dõi live. Tab Báo cáo không bị reload.",
        )
        if st.button("Refresh now"):
            load_live_snapshot.clear()
            st.rerun()

        st.divider()
        st.subheader("Báo cáo")
        _render_summarize_button(in_sidebar=True)

    view = st.radio(
        "Xem",
        ["Theo dõi live", "Báo cáo"],
        horizontal=True,
        label_visibility="collapsed",
    )

    if view == "Theo dõi live":
        if auto_refresh:
            live_panel_auto(expected, threshold)
        else:
            live_panel_manual(expected, threshold)
    else:
        render_report_tab(threshold)


if __name__ == "__main__":
    main()
