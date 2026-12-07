"""LogPulse dashboard (phases 2-5): overview + baselines, anomalies with evidence, evaluation.
Run: streamlit run app/streamlit_app.py"""
import json
import sys
from pathlib import Path

import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from logpulse.core import config
from logpulse.run import run

st.set_page_config(page_title="LogPulse", layout="wide")
st.title("LogPulse — Predictive Incident Intelligence")

names = config.available()
if not names:
    st.error("No datasets on disk. Run `python scripts/download_data.py`, then reload.")
    st.stop()
name = st.sidebar.selectbox("Dataset", names, index=names.index("hdfs_2k") if "hdfs_2k" in names else 0)
out = config.artifacts(name)
small = name.endswith("_2k")
if not small:
    st.sidebar.caption("Full dataset: a pipeline run takes minutes; pre-computed artifacts load instantly.")

try:
    if st.sidebar.button("Run pipeline") or (small and not (out / "run_summary.json").exists()):
        with st.spinner(f"Running parser → metrics → detector on {name}…"):
            run(name)
    if not (out / "run_summary.json").exists():
        st.info(f"No artifacts for `{name}` yet. Press **Run pipeline** (or `python -m logpulse.run --dataset {name}`).")
        st.stop()
    summary = json.loads((out / "run_summary.json").read_text())
    prof = json.loads((out / "profile.json").read_text())
    metrics = pd.read_parquet(out / "metrics.parquet")
    base = pd.read_parquet(out / "baselines.parquet")
    templates = pd.read_parquet(out / "templates.parquet")
    anomalies = json.loads((out / "anomalies.json").read_text())
except Exception as e:  # noqa: BLE001 — demo must never crash: show the error, keep the page alive
    st.error(f"Could not load or run `{name}`: {e}")
    st.stop()

st.sidebar.markdown("**Pipeline latency (ms)**")
st.sidebar.table(pd.Series(summary["ms"], name="ms"))

tab_over, tab_anom, tab_eval, tab_corr, tab_cp = st.tabs(
    ["Overview", "Anomalies", "Evaluation", "Correlation", "Checkpoint"])

with tab_corr:  # phase 7: incidents + NetworkX graph pictures (scripts/draw_incidents.py)
    rep = config.ROOT / "reports"
    pics = [rep / f"{name}_service_map.png", rep / f"{name}_incident.png"]
    try:
        if st.button("Re-run correlation (NetworkX)") or not (out / "correlation.json").exists():
            from logpulse.agents.correlator import correlate
            with st.spinner("Correlating anomalies into incidents…"):
                correlate(name, prefer="networkx")
            for p in pics:
                p.unlink(missing_ok=True)
        if not all(p.exists() for p in pics):
            from scripts.draw_incidents import main as draw
            with st.spinner("Drawing graphs…"):
                draw(name)
        corr = json.loads((out / "correlation.json").read_text())
        incs = json.loads((out / "incidents.json").read_text())
        k = st.columns(5)
        k[0].metric("Anomalies", corr["anomalies"])
        k[1].metric("Incidents", corr["incidents"], f"{corr['compression']}× fewer", delta_color="off")
        k[2].metric("Largest incident", corr["largest_incident"])
        k[3].metric("Label purity", corr.get("label_purity") or "n/a",
                    help="HDFS only: share of an incident's labelled blocks with its majority label "
                         f"(one-big-incident reference: {corr.get('label_purity_one_incident')})")
        k[4].metric("Graph backend", corr["backend"], f"{sum(corr['ms'].values()):.0f} ms", delta_color="off")
        g1, g2 = st.columns(2)
        g1.image(str(pics[0]), caption="Service map: size = anomalies, edge = shared blocks, red = root cause")
        g2.image(str(pics[1]), caption="One incident as a graph: black ring = root cause")
        st.subheader("Incidents")
        st.dataframe(pd.DataFrame([{"id": i["id"], "severity": i["severity"], "anomalies": len(i["anomaly_ids"]),
                                    "services": len(i["services"]), "root cause": i["root_cause_service"],
                                    "start": i["start"], "end": i["end"]} for i in incs]),
                     hide_index=True, use_container_width=True)
    except Exception as e:  # noqa: BLE001 — demo must never crash
        st.error(f"Correlation view unavailable for `{name}`: {e}")

with tab_over:
    c = st.columns(6)
    c[0].metric("Log lines", f"{prof['lines']:,}")
    c[1].metric("Parse failures", prof["parse_failures"])
    c[2].metric("Services", len(prof["services"]))
    c[3].metric("Templates", prof["templates"])
    c[4].metric("Sessions", f"{prof['sessions']:,}")
    c[5].metric("Span (h)", prof["duration_hours"])
    st.caption(f"{prof['start']} → {prof['end']} (UTC) · levels: {prof['levels']} · window = {summary['window']}")

    pivot = metrics.pivot_table(index="window_start", columns="service", values="line_count", aggfunc="sum")
    st.subheader("1 · Log volume per service")
    st.line_chart(pivot)
    st.subheader("2 · Error rate (WARN or worse) per service")
    st.line_chart(metrics.pivot_table(index="window_start", columns="service", values="error_rate"))
    st.subheader("3 · Top 10 templates")
    top = templates.head(10).assign(label=lambda d: d["template"].str.slice(0, 70))
    st.bar_chart(top.set_index("label")["count"], horizontal=True)
    if metrics["p95_latency_ms"].notna().any():
        st.subheader("4 · p95 latency (ms)")
        st.line_chart(metrics.pivot_table(index="window_start", columns="service", values="p95_latency_ms"))
    st.subheader("Baseline metrics (per service, per window)")
    st.dataframe(base, hide_index=True, width="stretch")

with tab_anom:
    kinds = sorted({a["kind"] for a in anomalies})
    if not anomalies:
        st.info("No anomalies above threshold.")
    else:
        c = st.columns(3)
        c[0].metric("Window alerts (z ≥ 3)", summary["anomalies_window"])
        c[1].metric("Sessions flagged (IF)", summary["anomalies_session_flagged"])
        c[2].metric("Alerts with evidence shown", summary["anomalies_in_json"])
        kind = st.radio("Kind", kinds, horizontal=True)
        rows = [a for a in anomalies if a["kind"] == kind]
        sigs = sorted({a["signal"] for a in rows})
        sig = st.selectbox("Signal", ["all", *sigs])
        rows = [a for a in rows if sig == "all" or a["signal"] == sig]
        st.dataframe(pd.DataFrame(rows).drop(columns=["evidence"]), hide_index=True, width="stretch")
        st.caption("Evidence for the first 50 (WARN/ERROR lines first).")
        for a in rows[:50]:
            what = (f"{a['signal']}={a['value']:g} vs baseline {a['baseline_median']:g} (z={a['z']})"
                    if a["kind"] == "window" else f"session {a['entity']} · {a['value']:g} lines · score={a['score']}")
            with st.expander(f"{a['id']} · {a['window_start'][:19]} · {a['service']} · {what} · {a['severity']}"):
                st.code("\n".join(a["evidence"]["lines"]) or "(no lines)", language="log")
                st.caption(f"{a['evidence']['line_count_in_scope']} lines in scope")

with tab_eval:
    ev = summary.get("eval")
    if ev:
        st.subheader(f"Session detection — {ev['unit']} level, {ev['split']}")
        c = st.columns(4)
        c[0].metric("Precision", f"{ev['precision']:.3f}")
        c[1].metric("Recall", f"{ev['recall']:.3f}")
        c[2].metric("F1", f"{ev['f1']:.3f}")
        c[3].metric("False alarm rate", f"{ev['false_alarm_rate']:.4f}")
        st.write(f"TP {ev['tp']} · FP {ev['fp']} · FN {ev['fn']} · TN {ev['tn']} — "
                 f"{ev['n_test']:,} test sessions, {ev['labelled_anomalies_test']:,} labelled anomalous. "
                 "Baselines (loglizer, HDFS): Isolation Forest F1 ≈ 0.80, PCA ≈ 0.77.")
    else:
        st.info("No precision/recall for this dataset: it ships no anomaly labels "
                "(per-block labels exist only for full HDFS_v1; per-instance for full OpenStack).")
    if summary.get("grouping_accuracy") is not None:
        st.metric("Parser grouping accuracy vs Loghub ground truth", f"{summary['grouping_accuracy']:.3f}")

with tab_cp:  # Day 1 checkpoint "slide": all datasets, generated from artifacts (logpulse/eval/findings.py)
    report = config.ROOT / "reports" / "checkpoint_day1.md"
    if st.button("Regenerate findings from artifacts"):
        try:
            from logpulse.eval.findings import main as build_findings
            build_findings()
        except Exception as e:  # noqa: BLE001 — keep the page alive
            st.error(f"Findings failed: {e}")
    if report.exists():
        st.markdown(report.read_text(encoding="utf-8"))
    else:
        st.info("No checkpoint report yet. Press the button above (or `python -m logpulse.eval.findings`).")
