"""LogPulse CP1 dashboard: HDFS volume, flagged windows, evidence lines. Run: streamlit run app/streamlit_app.py"""
import json
import sys
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from logpulse.run import run

ART = ROOT / "artifacts" / "hdfs"

st.set_page_config(page_title="LogPulse", layout="wide")
st.title("LogPulse — HDFS anomaly detection (CP1)")


def load():
    return (json.loads((ART / "run_summary.json").read_text()),
            pd.read_parquet(ART / "metrics.parquet"),
            json.loads((ART / "anomalies.json").read_text()))


try:
    if st.sidebar.button("Re-run pipeline") or not (ART / "run_summary.json").exists():
        with st.spinner("Parsing → metrics → detecting…"):
            run("hdfs")
    summary, metrics, alerts = load()
except FileNotFoundError:
    st.error("HDFS log not found. Run `python scripts/download_data.py`, then reload.")
    st.stop()
except Exception as e:  # noqa: BLE001 — demo must never crash: show the error, keep the page alive
    st.error(f"Pipeline failed: {e}")
    st.stop()

ms = summary["ms"]
st.sidebar.markdown("**Pipeline latency (ms)**")
st.sidebar.table(pd.Series(ms, name="ms"))

c = st.columns(5)
c[0].metric("Log lines", f"{summary['rows']:,}")
c[1].metric("Parse failures", summary["parse_failures"])
c[2].metric("Templates (Drain3)", summary["templates"],
            help=f"Grouping accuracy vs Loghub ground truth: {summary.get('drain3_grouping_accuracy')}")
c[3].metric("Alerts", summary["alerts"],
            help=f"by signal: {summary['alerts_by_signal']}")
c[4].metric("WARN lines in flagged windows", f"{summary['warn_coverage']:.0%}",
            help=f"{summary['warn_lines']} WARN lines total")
st.caption("No precision/recall yet: the 2k sample ships no anomaly labels (per-block labels come with "
           "full HDFS_v1 in CP2). `line_count` alerts are often sampling bursts, not failures.")

st.subheader(f"Lines per component ({summary['window']} windows, UTC)")
st.line_chart(metrics.pivot(index="window_start", columns="component", values="line_count"))

st.subheader("Flagged windows")
if not alerts:
    st.info("No windows exceeded z ≥ 3.")
else:
    sig = st.radio("Signal", ["warn_count", "line_count", "all"], horizontal=True)
    shown = [a for a in alerts if sig == "all" or a["signal"] == sig]
    table = pd.DataFrame(shown).drop(columns=["evidence"], errors="ignore")
    st.dataframe(table, use_container_width=True, hide_index=True)
    for a in shown:
        with st.expander(f"{a['id']} · {a['window_start'][:16]} · {a['service']} · {a['signal']}="
                         f"{a['value']} vs baseline {a['baseline_median']:g} (z={a['z']}, {a['severity']})"):
            st.code("\n".join(a["evidence"]) or "(no lines)", language="log")
