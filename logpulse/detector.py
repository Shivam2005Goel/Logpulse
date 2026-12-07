"""Agent 2 — Anomaly Detector (CP1): causal rolling robust z-score per component, with evidence lines."""
import numpy as np
import pandas as pd

SIGNALS = ("line_count", "warn_count")
LOOKBACK, MIN_PRIOR, Z_THR = 12, 4, 3.0


def _z_scores(vals: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """For each window: z vs median/MAD of the previous LOOKBACK windows (global if < MIN_PRIOR)."""
    n = len(vals)
    med, sig = np.empty(n), np.empty(n)
    g_med = np.median(vals) if n else 0.0
    g_mad = np.median(np.abs(vals - g_med)) if n else 0.0
    for i in range(n):
        prior = vals[max(0, i - LOOKBACK):i]
        if len(prior) < MIN_PRIOR:
            m, mad = g_med, g_mad
        else:
            m = np.median(prior)
            mad = np.median(np.abs(prior - m))
        med[i] = m
        sig[i] = max(1.4826 * mad, 1.0)  # floor: a flat-zero baseline must not make 1 line = infinite z
    return (vals - med) / sig, med, sig


def _severity(z: float) -> str:
    return "high" if z >= 6 else "med" if z >= 4 else "low"


def _evidence(events: pd.DataFrame, comp: str, start, end, k: int = 5) -> list[str]:
    w = events[(events["component"] == comp) & (events["timestamp"] >= start) & (events["timestamp"] < end)]
    w = w.assign(_warn=w["level"] != "INFO").sort_values(["_warn", "timestamp"], ascending=[False, True])
    return w["raw_line"].head(k).tolist()


def detect(metrics: pd.DataFrame, events: pd.DataFrame, freq: str = "30min") -> list[dict]:
    """Return alerts sorted by time. Only upward deviations alert (a quiet window is not an incident in CP1)."""
    alerts = []
    if metrics.empty:
        return alerts
    step = pd.Timedelta(freq)
    for comp, g in metrics.sort_values("window_start").groupby("component"):
        starts = g["window_start"].tolist()
        for sigl in SIGNALS:
            vals = g[sigl].to_numpy(dtype=float)
            z, med, sig = _z_scores(vals)
            for i in np.flatnonzero(z >= Z_THR):
                ws = starts[i]
                alerts.append({
                    "window_start": ws.isoformat(), "window_end": (ws + step).isoformat(),
                    "service": comp, "signal": sigl, "value": int(vals[i]),
                    "baseline_median": float(med[i]), "baseline_sigma": round(float(sig[i]), 2),
                    "z": round(float(z[i]), 2), "severity": _severity(z[i]),
                    "evidence": _evidence(events, comp, ws, ws + step),
                })
    alerts.sort(key=lambda a: (a["window_start"], a["service"], a["signal"]))
    for n, a in enumerate(alerts, 1):
        a["id"] = f"A{n:03d}"
    return alerts


def warn_coverage(events: pd.DataFrame, alerts: list[dict]) -> float:
    """Share of WARN+ lines that sit inside a flagged window of their own component (any signal)."""
    warns = events[events["parse_ok"] & (events["level"] != "INFO")]
    if warns.empty:
        return 0.0
    hit = pd.Series(False, index=warns.index)
    ts, comp = warns["timestamp"], warns["component"]
    for a in alerts:
        s, e = pd.Timestamp(a["window_start"]), pd.Timestamp(a["window_end"])
        hit |= (comp == a["service"]) & (ts >= s) & (ts < e)
    return float(hit.mean())
