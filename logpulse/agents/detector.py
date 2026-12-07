"""Agent 2 — Anomaly Detector ("the watchman").

1. Window detector: causal rolling robust z-score per service x signal (every dataset).
2. Session detector: Isolation Forest on the session x template count matrix (datasets with a session key).
Every alert gets 3-5 real evidence lines. Thresholds: configs/detection.yaml.
"""
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

from logpulse.core.evidence import session_evidence, window_evidence
from logpulse.core.schemas import Anomaly, Evidence


def rolling_z(vals: np.ndarray, lookback: int, min_prior: int, sigma_floor: float):
    """z of each value vs median/MAD of the previous `lookback` values (global if < min_prior). -> (z, med, sigma)"""
    n = len(vals)
    med, sig = np.empty(n), np.empty(n)
    g_med = float(np.median(vals)) if n else 0.0
    g_mad = float(np.median(np.abs(vals - g_med))) if n else 0.0
    for i in range(n):
        prior = vals[max(0, i - lookback):i]
        if len(prior) < min_prior:
            m, mad = g_med, g_mad
        else:
            m = np.median(prior)
            mad = np.median(np.abs(prior - m))
        med[i], sig[i] = m, max(1.4826 * mad, sigma_floor)
    return (vals - med) / sig, med, sig


def _severity(x: float, cfg: dict) -> str:
    return "high" if x >= cfg["high"] else "med" if x >= cfg["med"] else "low"


def window_alerts(metrics: pd.DataFrame, window: str, cfg: dict) -> pd.DataFrame:
    """Upward deviations only (a quiet window is not an incident here). One row per service x window x signal."""
    rows, step = [], pd.Timedelta(window)
    for svc, g in metrics.sort_values("window_start").groupby("service"):
        for sig in cfg["signals"]:
            s = g[["window_start", sig]].dropna()  # latency only exists in windows with requests
            if s.empty:
                continue
            z, med, sd = rolling_z(s[sig].to_numpy(float), cfg["lookback"], cfg["min_prior"], cfg["sigma_floor"])
            for i in np.flatnonzero(z >= cfg["z_threshold"]):
                ws = s["window_start"].iloc[i]
                rows.append({"service": svc, "signal": sig, "window_start": ws, "window_end": ws + step,
                             "value": float(s[sig].iloc[i]), "baseline_median": float(med[i]),
                             "baseline_sigma": round(float(sd[i]), 3), "z": round(float(z[i]), 2),
                             "severity": _severity(z[i], cfg["severity"])})
    return pd.DataFrame(rows)


def session_scores(events_path: Path, cfg: dict) -> pd.DataFrame:
    """Isolation Forest over the session x template count matrix.
    Train on `train_ratio` of sessions (labels never used); score all. split="random" (seeded) or
    "chronological" (first sessions by first appearance). HDFS_v1 ends mid-lifecycle, so late blocks lack their
    final events: a chronological split then flags truncation, not faults (F1 0.08 vs 0.80; DEFENSE #4)."""
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    counts = con.execute(f"""
        SELECT session_id, template_id, count(*) AS n FROM read_parquet('{Path(events_path).as_posix()}')
        WHERE parse_ok AND session_id IS NOT NULL GROUP BY ALL""").df()
    info = con.execute(f"""
        SELECT session_id, min(timestamp) AS first_seen, max(timestamp) AS last_seen, count(*) AS lines,
               mode(service) AS service FROM read_parquet('{Path(events_path).as_posix()}')
        WHERE parse_ok AND session_id IS NOT NULL GROUP BY session_id""").df()
    con.close()
    if len(info) < cfg["min_sessions"]:
        return pd.DataFrame()
    X = counts.pivot_table(index="session_id", columns="template_id", values="n", fill_value=0)
    info = info.sort_values(["first_seen", "session_id"]).reset_index(drop=True)
    X = X.loc[info["session_id"]]
    n_train = int(len(info) * cfg["train_ratio"])
    rank = np.arange(len(info))
    if cfg["split"] == "random":
        rank = np.random.default_rng(cfg["random_state"]).permutation(len(info))
    elif cfg["split"] != "chronological":
        raise ValueError(f"unknown split {cfg['split']!r}")
    is_train = rank < n_train
    info["split"] = np.where(is_train, "train", "test")
    model = IsolationForest(n_estimators=cfg["n_estimators"], max_samples=cfg["max_samples"],
                            contamination=cfg["contamination"], random_state=cfg["random_state"], n_jobs=-1)
    Xa = X.to_numpy(float)
    model.fit(Xa[is_train])
    info["score"] = -model.score_samples(Xa)  # higher = more anomalous
    info["is_anomaly"] = model.predict(Xa) == -1
    info["first_seen"] = pd.to_datetime(info["first_seen"], utc=True)
    info["last_seen"] = pd.to_datetime(info["last_seen"], utc=True)
    return info


def detect(events_path: Path, metrics: pd.DataFrame, window: str, cfg: dict,
           use_sessions: bool = True) -> tuple[list[Anomaly], pd.DataFrame]:
    """-> (anomalies with evidence, session_scores). Window alerts first (by time), then top-scored sessions."""
    k = cfg["evidence"]["max_lines"]
    wa = window_alerts(metrics, window, cfg["window"]) if not metrics.empty else pd.DataFrame()
    out: list[Anomaly] = []
    if not wa.empty:
        wa = wa.sort_values(["window_start", "service", "signal"]).reset_index(drop=True)
        wa["key"] = wa.index.astype(str)
        ev = window_evidence(events_path, wa[["key", "service", "window_start", "window_end"]], k)
        for r in wa.itertuples():
            lines, n = ev.get(r.key, ([], 0))
            out.append(Anomaly(id=f"W{len(out) + 1:04d}", kind="window", service=r.service, signal=r.signal,
                               window_start=r.window_start, window_end=r.window_end, value=r.value,
                               baseline_median=r.baseline_median, baseline_sigma=r.baseline_sigma, z=r.z,
                               severity=r.severity, evidence=Evidence(lines=lines, line_count_in_scope=n)))

    scores = session_scores(events_path, cfg["session"]) if use_sessions else pd.DataFrame()
    if not scores.empty:
        flagged = scores[scores["is_anomaly"]].nlargest(cfg["session"]["max_session_alerts"], "score")
        # severity = rank among all flagged sessions: top 10% high, next 30% med, rest low
        pct = scores.loc[scores["is_anomaly"], "score"].rank(pct=True, ascending=False)
        ev = session_evidence(events_path, flagged["session_id"].tolist(), k)
        for i, r in enumerate(flagged.itertuples(), 1):
            lines, n = ev.get(r.session_id, ([], 0))
            p = pct.loc[r.Index]
            sev = "high" if p <= 0.1 else "med" if p <= 0.4 else "low"
            out.append(Anomaly(id=f"S{i:04d}", kind="session", service=r.service, entity=r.session_id,
                               signal="template_counts", window_start=r.first_seen, window_end=r.last_seen,
                               value=r.lines, score=round(float(r.score), 4), severity=sev,
                               evidence=Evidence(lines=lines, line_count_in_scope=n)))
    return out, scores
