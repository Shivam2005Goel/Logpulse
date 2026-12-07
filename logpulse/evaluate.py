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


def evaluate(df: pd.DataFrame, events_df: pd.DataFrame) -> dict:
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

    files = {"Mock": "data/mock/mock_50.log", "HDFS": "data/raw/HDFS_2k.log", "OpenStack": "data/raw/OpenStack_2k.log"}
    rows = []
    for name, path in files.items():
        df, _ = parse_file(path)
        for causal in (False, True):
            t0 = time.perf_counter()
            ev, _ = detect(df, causal=causal)
            ms = (time.perf_counter() - t0) * 1000
            ed = events_to_df(ev)
            m = evaluate(df, ed)
            rows.append({"dataset": name, "baseline": "rolling" if causal else "global",
                         "P": m["precision"], "R": m["recall"],
                         "early": f"{m['incidents_caught_early']}/{m['incidents']}", "lead_min": m["lead_time_min"],
                         "real": int((~ed["is_normal_spike"]).sum()) if not ed.empty else 0,
                         "spikes": int(ed["is_normal_spike"].sum()) if not ed.empty else 0, "ms": round(ms, 1)})
    print(pd.DataFrame(rows).to_string(index=False))
