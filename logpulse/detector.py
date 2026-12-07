"""Agent 2 - Anomaly Detector (SPEC.md section 5).

Per (service, time window) we compute 4 features: line count, WARN+ rate, p95 latency and
rare-template count. A window is a *candidate* if a robust z-score >= Z_THRESH fires on any
feature, or IsolationForest marks it as an outlier.

Spike-vs-anomaly filter: a candidate whose only signals are volume / IsolationForest is
labelled is_normal_spike=True (a benign burst, or a load shift if it persists). A real anomaly
needs a quality signal: error rate, latency or rare template. Persistence raises severity.
"""
from dataclasses import asdict, dataclass, field

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

WINDOW = {"hdfs": "30min", "openstack": "30s", "generic": "1min"}
Z_THRESH = 3.0
RARE_SHARE = 0.01  # a template seen in <1% of a dataset's lines counts as rare
FEATURES = ["count", "warn_rate", "p95_latency", "rare_count", "cpu_mean", "mem_mean"]
SIGNAL_OF = {"count": "volume", "warn_rate": "error_rate", "p95_latency": "latency", "rare_count": "rare_template",
             "cpu_mean": "cpu", "mem_mean": "mem"}
QUALITY = {"error_rate", "latency", "rare_template", "cpu", "mem"}
# Trend detector ("rising before degradation"): over the last TREND_STEPS+1 windows, every step goes up
# and the value ends >= TREND_RISE x where it started. Causal by construction (looks only backwards).
TREND_FEATURES = ["warn_rate", "p95_latency", "cpu_mean", "mem_mean"]
TREND_STEPS, TREND_RISE = 4, 1.5


@dataclass
class AnomalyEvent:
    event_id: str
    dataset: str
    service: str
    window_start: str
    window_end: str
    signal_type: list
    severity: str
    score: float
    is_normal_spike: bool
    corr_keys: list = field(default_factory=list)
    evidence_lines: list = field(default_factory=list)
    gate: str = ""     # BENIGN_SURGE | EARLY_WARNING | ANOMALY
    reason: str = ""   # human-readable why (suppression checks, or which signals fired)


def _robust_z(s: pd.Series) -> pd.Series:
    """(x - median) / (1.4826 * MAD); falls back to std, then 1, when the spread is zero."""
    med = s.median()
    scale = 1.4826 * (s - med).abs().median()
    if scale == 0:
        scale = s.std(ddof=0) or 1.0
    return (s - med) / scale


BASELINE_WINDOWS = 12  # trailing history used for the causal baseline
MIN_HISTORY = 4        # fewer prior windows than this -> warm-up, fall back to the global baseline
CAUSAL = True


def _rolling_robust_z(s: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Causal z: each window is scored only against the PREVIOUS BASELINE_WINDOWS windows (no future data).
    Returns (z, warmup_mask). Warm-up windows use the global robust z."""
    prior = s.shift(1).rolling(BASELINE_WINDOWS, min_periods=MIN_HISTORY)
    med = prior.median()
    mad = prior.apply(lambda x: np.median(np.abs(x - np.median(x))), raw=True) * 1.4826
    std = prior.std(ddof=0)
    scale = mad.where(mad > 0, std).where(lambda v: v > 0, 1.0)
    z = (s - med) / scale
    warmup = med.isna()
    return z.where(~warmup, _robust_z(s)), warmup


def window_features(df: pd.DataFrame) -> pd.DataFrame:
    """One row per (dataset, service, window), including empty windows (count=0) for a fair baseline."""
    out = []
    for ds, g in df.groupby("dataset"):
        freq = WINDOW.get(ds, "1min")
        share = g["event_id"].map(g["event_id"].value_counts(normalize=True))
        g = g.assign(is_warn=g["level"].isin(["WARN", "ERROR"]).astype(int),
                     is_rare=(share < RARE_SHARE).astype(int),
                     window=g["timestamp"].dt.floor(freq))
        grid = pd.date_range(g["window"].min(), g["window"].max(), freq=freq)
        for svc, sg in g.groupby("service"):
            agg = sg.groupby("window").agg(count=("raw_line", "size"), warns=("is_warn", "sum"),
                                           p95_latency=("latency_ms", lambda x: x.quantile(0.95) if x.notna().any() else 0.0),
                                           rare_count=("is_rare", "sum"))
            res = sg.groupby("window")[["cpu_pct", "mem_pct"]].mean()  # null in Loghub -> 0, set by Fault Lab
            agg = agg.join(res.rename(columns={"cpu_pct": "cpu_mean", "mem_pct": "mem_mean"}))
            agg = agg.reindex(grid).fillna(0)
            agg["warn_rate"] = np.where(agg["count"] > 0, agg["warns"] / agg["count"].clip(lower=1), 0.0)
            agg = agg.assign(dataset=ds, service=svc, freq=freq).rename_axis("window").reset_index()
            out.append(agg)
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def detect(df: pd.DataFrame, causal: bool | None = None) -> tuple[list[AnomalyEvent], pd.DataFrame]:
    """Returns (anomaly events, the per-window feature table with z-scores, used by the UI/evaluator).
    causal=True scores each window against trailing history only; False uses the whole series (lookahead)."""
    causal = CAUSAL if causal is None else causal
    feats = window_features(df)
    if feats.empty:
        return [], feats
    parts = []
    for (ds, svc), g in feats.groupby(["dataset", "service"]):
        g = g.sort_values("window").copy()
        g["warmup"] = False
        for f in FEATURES:
            if causal:
                g[f"z_{f}"], g["warmup"] = _rolling_robust_z(g[f].astype(float))
            else:
                g[f"z_{f}"] = _robust_z(g[f].astype(float))
        trend = pd.Series([[] for _ in range(len(g))], index=g.index)
        for f in TREND_FEATURES:
            x = g[f].astype(float)
            up = (x.diff() > 0).astype(int).rolling(TREND_STEPS).sum().eq(TREND_STEPS)
            hit = up & (x > 0) & (x >= TREND_RISE * x.shift(TREND_STEPS))
            for idx in g.index[hit]:
                trend[idx] = trend[idx] + [f]
        g["trend_features"] = trend
        parts.append(g)
    feats = pd.concat(parts, ignore_index=True)

    # IsolationForest per dataset over all service-windows (multivariate view of the same features).
    feats["iso_outlier"] = False
    for ds, g in feats.groupby("dataset"):
        if len(g) >= 10:
            iso = IsolationForest(contamination=0.05, random_state=42)
            feats.loc[g.index, "iso_outlier"] = iso.fit_predict(g[FEATURES].astype(float)) == -1

    # "Sparse baseline": for a service whose WARN/rare lines appear in <=20% of windows, any
    # non-zero value is itself unusual (z-scores are unreliable when almost all values are 0).
    nonzero_share = feats.groupby(["dataset", "service"])[["warn_rate", "rare_count"]].transform(lambda s: s.gt(0).mean())

    def signals(r):
        s = [SIGNAL_OF[f] for f in FEATURES if r[f"z_{f}"] >= Z_THRESH and r[f] > 0]
        for f in ("warn_rate", "rare_count"):
            if r[f] > 0 and nonzero_share.at[r.name, f] <= 0.2 and SIGNAL_OF[f] not in s:
                s.append(SIGNAL_OF[f])
        if r["trend_features"]:
            s.append("trend")
        return s

    feats["signals"] = feats.apply(signals, axis=1)
    feats["candidate"] = feats["signals"].str.len().gt(0) | (feats["iso_outlier"] & feats["count"].gt(0))
    feats = feats.sort_values(["dataset", "service", "window"]).reset_index(drop=True)
    same = feats[["dataset", "service"]]
    prev_c = feats["candidate"].shift(1, fill_value=False) & (same == same.shift(1)).all(axis=1)
    next_c = feats["candidate"].shift(-1, fill_value=False) & (same == same.shift(-1)).all(axis=1)
    feats["persistent"] = feats["candidate"] & (prev_c | next_c)

    events = []
    for i, r in feats[feats["candidate"]].iterrows():
        sig = r["signals"] or ["isolation_forest"]
        quality = QUALITY & set(sig)
        # Normal-vs-Real gate. Load is not failure: volume/IF-only -> BENIGN_SURGE, with the checks that passed.
        if quality:
            gate = "ANOMALY"
            reason = "quality signals: " + ", ".join(sorted(quality)) + ("; rising trend in " + ", ".join(r["trend_features"]) if r["trend_features"] else "")
        elif "trend" in sig:
            gate, reason = "EARLY_WARNING", "monotonic rise over last %d windows in: %s" % (TREND_STEPS + 1, ", ".join(r["trend_features"]))
        else:
            gate = "BENIGN_SURGE"
            reason = ("volume z=%.1f, but error ratio stable (z=%.1f), latency stable (z=%.1f), "
                      "no rare template, no rising trend" % (r["z_count"], r["z_warn_rate"], r["z_p95_latency"]))
        normal = gate == "BENIGN_SURGE"
        n_quality = len({"error_rate", "latency"} & quality) + len({"cpu", "mem"} & quality)
        severity = ("high" if n_quality >= 2 or len(sig) >= 3 else
                    "med" if (quality or gate == "EARLY_WARNING" or r["persistent"]) else "low")
        start = r["window"]
        end = start + pd.Timedelta(r["freq"])
        lines = df[(df["dataset"] == r["dataset"]) & (df["service"] == r["service"]) &
                   (df["timestamp"] >= start) & (df["timestamp"] < end)]
        ranked = lines.assign(_w=lines["level"].isin(["WARN", "ERROR"]).astype(int),
                              _l=lines["latency_ms"].fillna(0)).sort_values(["_w", "_l"], ascending=False)
        z_max = max(r[f"z_{f}"] for f in FEATURES)
        events.append(AnomalyEvent(
            event_id=f"A{i:04d}", dataset=r["dataset"], service=r["service"],
            window_start=start.isoformat(), window_end=end.isoformat(), signal_type=sig,
            severity="low" if normal else severity, score=round(float(z_max), 2), is_normal_spike=bool(normal),
            corr_keys=lines["corr_key"].dropna().unique().tolist()[:10],
            evidence_lines=ranked["raw_line"].head(5).tolist(), gate=gate, reason=reason))
    return events, feats


def events_to_df(events: list[AnomalyEvent]) -> pd.DataFrame:
    return pd.DataFrame([asdict(e) for e in events])
