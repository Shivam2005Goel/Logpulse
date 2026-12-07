"""Phase 4 — per service x time-window metrics and baselines, computed in DuckDB over events.parquet."""
from pathlib import Path

import duckdb
import pandas as pd

METRICS = ["line_count", "error_count", "error_rate", "timeout_count", "restart_count", "n_templates",
           "p95_latency_ms"]


def _interval(window: str) -> str:
    return f"INTERVAL {int(pd.Timedelta(window).total_seconds())} SECOND"


def compute_metrics(events_path: Path, window: str = "1min") -> pd.DataFrame:
    """One row per service x window. Empty windows inside a service's span are zero-filled
    (a silent service is a signal, not a gap). p95_latency_ms stays null where there is no latency."""
    iv, ev = _interval(window), Path(events_path).as_posix()
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    df = con.execute(f"""
        WITH e AS (
            SELECT service, time_bucket({iv}, timestamp, TIMESTAMPTZ '2000-01-01 00:00:00+00') AS ws,
                   level, template_id, message, latency_ms
            FROM read_parquet('{ev}') WHERE parse_ok AND timestamp IS NOT NULL),
        agg AS (
            SELECT service, ws, count(*) AS line_count,
                   count(*) FILTER (WHERE level IN ('WARN', 'ERROR', 'FATAL')) AS error_count,
                   count(*) FILTER (WHERE regexp_matches(message, '(?i)time[d]? ?out')) AS timeout_count,
                   count(*) FILTER (WHERE regexp_matches(message, '(?i)restart|shut ?down|shutting down|startup_msg'))
                       AS restart_count,
                   count(DISTINCT template_id) AS n_templates,
                   quantile_cont(latency_ms, 0.95) AS p95_latency_ms
            FROM e GROUP BY ALL),
        grid AS (
            SELECT service, unnest(generate_series(min(ws), max(ws), {iv})) AS ws FROM agg GROUP BY service)
        SELECT g.service, g.ws AS window_start,
               coalesce(a.line_count, 0) AS line_count, coalesce(a.error_count, 0) AS error_count,
               coalesce(a.error_count / nullif(a.line_count, 0), 0.0) AS error_rate,
               coalesce(a.timeout_count, 0) AS timeout_count, coalesce(a.restart_count, 0) AS restart_count,
               coalesce(a.n_templates, 0) AS n_templates, a.p95_latency_ms
        FROM grid g LEFT JOIN agg a USING (service, ws)
        ORDER BY g.service, window_start""").df()
    con.close()
    df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
    for c in ("line_count", "error_count", "timeout_count", "restart_count", "n_templates"):
        df[c] = df[c].astype("int64")
    return df


def baselines(metrics: pd.DataFrame) -> pd.DataFrame:
    """Per service x metric: median, MAD, mean, p95 (the 'normal' a z-score is measured against)."""
    rows = []
    for svc, g in metrics.groupby("service"):
        for m in METRICS:
            v = g[m].dropna()
            if v.empty:
                continue
            med = float(v.median())
            rows.append({"service": svc, "metric": m, "median": med, "mad": float((v - med).abs().median()),
                         "mean": float(v.mean()), "p95": float(v.quantile(0.95)), "windows": len(v)})
    return pd.DataFrame(rows, columns=["service", "metric", "median", "mad", "mean", "p95", "windows"])
