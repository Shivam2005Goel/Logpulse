"""Evaluation against weak labels (SPEC.md section 2). Never hardcoded: computed from the data each run.

Failure label (per line), strongest available source first:
  1. ERROR level or HTTP status >= 500 (a hard failure)
  2. else the dataset's known failure template (HDFS: "Got exception while serving")
  3. else any WARN line
Window-level precision/recall: a labelled window is a (service, window) with >= 1 failure line;
a predicted window is a real (non-spike) anomaly.
Lead time: first failure line time minus the END of the earliest real anomaly window
(positive = we flagged before the failure; <= 0 = we only flagged it as it happened).
"""
import pandas as pd

from .detector import WINDOW


def label_failures(df: pd.DataFrame) -> tuple[pd.Series, str]:
    hard = df["level"].eq("ERROR") | df["http_status"].fillna(0).ge(500)
    if hard.any():
        return hard, "ERROR / HTTP 5xx lines"
    tmpl = df["message"].str.contains("Got exception while serving", regex=False)
    if tmpl.any():
        return tmpl, "HDFS 'Got exception while serving' WARN lines (weak label)"
    return df["level"].eq("WARN"), "WARN lines (weak label)"


def load_ground_truth(log_path) -> list | None:
    """`<name>.log` -> `<name>.ground_truth.json` next to it (Fault Lab contract, SPEC 11.1)."""
    import json
    from pathlib import Path
    p = Path(log_path).with_suffix(".ground_truth.json")
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else None


def _alerts(events_df: pd.DataFrame) -> pd.DataFrame:
    if events_df.empty:
        return events_df
    a = events_df[~events_df["is_normal_spike"]].copy()
    a["ws"], a["we"] = pd.to_datetime(a["window_start"]), pd.to_datetime(a["window_end"])
    return a


def evaluate_ground_truth(events_df: pd.DataFrame, gt: list) -> dict:
    """Scenario-level scoring against ground truth.
    - failure caught early: an alert whose window ENDS in [onset, failure_time]; lead = failure_time - first such end
    - precision: alerts that overlap some failure's [onset, failure_time] / all alerts
    - benign false alarms: alerts overlapping a benign scenario's [start, end]  (target: 0)"""
    a = _alerts(events_df)
    fails = [g for g in gt if g["type"] == "failure"]
    benign = [g for g in gt if g["type"] == "benign"]
    ts = lambda s: pd.Timestamp(s).tz_convert("UTC") if pd.Timestamp(s).tzinfo else pd.Timestamp(s, tz="UTC")
    leads, useful = [], pd.Series(False, index=a.index)
    for f in fails:
        on, ft = ts(f["onset"]), ts(f["failure_time"])
        if a.empty:
            continue
        useful |= (a["we"] > on) & (a["ws"] <= ft)
        early = a[(a["we"] >= on) & (a["we"] <= ft)]
        if not early.empty:
            leads.append((ft - early["we"].min()).total_seconds() / 60)
    false_benign = 0
    for b in benign:
        if not a.empty:
            false_benign += int(((a["we"] > ts(b["start"])) & (a["ws"] < ts(b["end"]))).sum())
    n = len(a)
    return {"label_source": "ground_truth.json", "incidents": len(fails), "incidents_caught_early": len(leads),
            "precision": round(float(useful.sum()) / n, 3) if n else 0.0,
            "recall": round(len(leads) / len(fails), 3) if fails else None,
            "lead_time_min": round(float(pd.Series(leads).median()), 2) if leads else None,
            "benign_scenarios": len(benign), "benign_false_alarms": false_benign if benign else None}


def naive_volume_events(feats: pd.DataFrame) -> pd.DataFrame:
    """Baseline a judge would build in 5 minutes: alert when a service's line count > mean + 3 sigma."""
    if feats.empty:
        return pd.DataFrame()
    stats = feats.groupby(["dataset", "service"])["count"].transform
    hit = feats[feats["count"] > stats("mean") + 3 * stats("std").fillna(0)]
    return pd.DataFrame({"dataset": hit["dataset"], "service": hit["service"],
                         "window_start": hit["window"].map(pd.Timestamp.isoformat),
                         "window_end": (hit["window"] + pd.to_timedelta(hit["freq"])).map(pd.Timestamp.isoformat),
                         "is_normal_spike": False}).reset_index(drop=True)


def evaluate(df: pd.DataFrame, events_df: pd.DataFrame, ground_truth: list | None = None) -> dict:
    """Ground truth wins when present (Fault Lab); otherwise weak labels from the logs themselves."""
    if ground_truth:
        return evaluate_ground_truth(events_df, ground_truth)
    labels, source = label_failures(df)
    if not labels.any():
        return {"label_source": "none found", "precision": None, "recall": None, "lead_time_min": None}
    fail = df[labels]
    true_w = {(r.dataset, r.service, r.timestamp.floor(WINDOW.get(r.dataset, "1min"))) for r in fail.itertuples()}
    real = events_df[~events_df["is_normal_spike"]] if not events_df.empty else events_df
    pred_w = {(r.dataset, r.service, pd.Timestamp(r.window_start)) for r in real.itertuples()}
    tp = len(true_w & pred_w)
    precision = tp / len(pred_w) if pred_w else 0.0
    recall = tp / len(true_w) if true_w else 0.0
    inc = incident_lead_times(fail, real)
    return {"label_source": source, "failure_lines": int(labels.sum()), "labelled_windows": len(true_w),
            "predicted_windows": len(pred_w), "precision": round(precision, 3), "recall": round(recall, 3),
            **inc}


LOOKBACK_WINDOWS = 3


def incident_lead_times(fail: pd.DataFrame, real: pd.DataFrame) -> dict:
    """An incident = a run of consecutive labelled windows for one service; its time = its first failure line.
    It is 'caught early' if a real anomaly (any service, same dataset) had its window END - i.e. the moment an
    alert could actually fire - before that time, within LOOKBACK_WINDOWS windows."""
    incidents = []
    for (ds, svc), g in fail.groupby(["dataset", "service"]):
        freq = pd.Timedelta(WINDOW.get(ds, "1min"))
        w = g["timestamp"].dt.floor(freq)
        first_per_w = g.groupby(w)["timestamp"].min().sort_index()
        new_run = first_per_w.index.to_series().diff().ne(freq)
        incidents += [(ds, freq, t) for t in first_per_w[new_run.values]]
    leads = []
    if not real.empty:
        ends = pd.to_datetime(real["window_end"])
        for ds, freq, t in incidents:
            ok = ends[(real["dataset"] == ds).values & (ends <= t).values & (ends >= t - LOOKBACK_WINDOWS * freq).values]
            if not ok.empty:
                leads.append((t - ok.min()).total_seconds() / 60)
    return {"incidents": len(incidents), "incidents_caught_early": len(leads),
            "lead_time_min": round(float(pd.Series(leads).median()), 2) if leads else None}


if __name__ == "__main__":
    import time
    import warnings

    warnings.filterwarnings("ignore")
    from .detector import detect, events_to_df
    from .parser import parse_file

    from pathlib import Path

    files = {"Mock": "data/mock/mock_50.log", "HDFS": "data/raw/HDFS_2k.log", "OpenStack": "data/raw/OpenStack_2k.log"}
    files.update({f"Lab:{p.stem}": str(p) for p in sorted(Path("data/faultlab").glob("*.log"))})
    rows = []

    def row(name, method, ed, m, ms):
        suppressed = int(ed["is_normal_spike"].sum()) if "is_normal_spike" in ed and not ed.empty else 0
        alerts = int((~ed["is_normal_spike"]).sum()) if not ed.empty else 0
        return {"dataset": name, "method": method, "labels": "GT" if m["label_source"] == "ground_truth.json" else "weak",
                "P": m["precision"], "R": m["recall"], "early": f"{m['incidents_caught_early']}/{m['incidents']}",
                "lead_min": m["lead_time_min"], "benign_FA": m.get("benign_false_alarms"),
                "alerts": alerts, "suppressed": suppressed, "ms": round(ms, 1)}

    for name, path in files.items():
        df, _ = parse_file(path)
        gt = load_ground_truth(path)
        for causal in (True, False):
            t0 = time.perf_counter()
            ev, feats = detect(df, causal=causal)
            ms = (time.perf_counter() - t0) * 1000
            ed = events_to_df(ev)
            rows.append(row(name, "LogPulse " + ("causal" if causal else "global"), ed, evaluate(df, ed, gt), ms))
        naive = naive_volume_events(feats)
        rows.append(row(name, "Naive volume 3σ", naive, evaluate(df, naive, gt), 0.0))
    print(pd.DataFrame(rows).to_string(index=False))
    print("\nP/R/early on 'weak' rows use labels derived from the logs (SPEC §2); 'GT' rows use ground_truth.json."
          "\nbenign_FA = alerts raised inside a benign surge (target 0). Lead = minutes before failure (median).")
