"""Phase 6 — Day 1 checkpoint findings, computed only from artifacts.

Usage: python -m logpulse.eval.findings  ->  artifacts/findings.json + reports/checkpoint_day1.md
Prefers full datasets, falls back to the 2k sample when a full run is missing.
"""
import json
from pathlib import Path

import duckdb
import pandas as pd

from logpulse.core import config

ROOT = config.ROOT
FAMILIES = {"hdfs": ["hdfs", "hdfs_2k"], "openstack": ["openstack", "openstack_2k"], "apache": ["apache", "apache_2k"]}


def _has_run(name: str) -> bool:
    return (ROOT / "artifacts" / name / "run_summary.json").exists()


def pick(family: str) -> str | None:
    return next((n for n in FAMILIES[family] if _has_run(n)), None)


def _read(name: str, f: str):
    return json.loads((config.artifacts(name) / f).read_text())


def _ev(name: str) -> str:
    return (config.artifacts(name) / "events.parquet").as_posix()


def explored(name: str) -> dict:
    s, p = _read(name, "run_summary.json"), _read(name, "profile.json")
    return {"dataset": name, "lines": p["lines"], "parse_failures": p["parse_failures"], "start": p["start"],
            "end": p["end"], "hours": p["duration_hours"], "services": p["services"], "levels": p["levels"],
            "templates": p["templates"], "sessions": p["sessions"], "window": s["window"],
            "grouping_accuracy": s["grouping_accuracy"], "ms": s["ms"],
            "top_templates": [{"template": t["template"], "count": t["count"]} for t in p["top_templates"][:5]]}


def found(name: str, k: int = 5) -> dict:
    s, an = _read(name, "run_summary.json"), _read(name, "anomalies.json")
    wins = [a for a in an if a["kind"] == "window"]
    # Quality signals (errors, latency) first; pure volume bursts listed apart: often benign (e.g. batch deletes
    # after a quiet minute give z in the 100,000s on a zero baseline). Spike filter = phase 14.
    win = sorted((a for a in wins if a["signal"] != "line_count"), key=lambda a: -a["z"])[:k]
    vol = sorted((a for a in wins if a["signal"] == "line_count"), key=lambda a: -a["z"])[:k]
    ses = sorted((a for a in an if a["kind"] == "session"), key=lambda a: -a["score"])[:k]
    by_svc = pd.Series([a["service"] for a in an if a["kind"] == "window"]).value_counts()

    def brief(a):
        return {"id": a["id"], "service": a["service"], "signal": a["signal"], "window_start": a["window_start"],
                "value": a["value"], "baseline_median": a["baseline_median"], "z": a["z"], "score": a["score"],
                "entity": a["entity"], "severity": a["severity"],
                "evidence": a["evidence"]["lines"][0] if a["evidence"]["lines"] else None}

    return {"dataset": name, "window_alerts": s["anomalies_window"], "sessions_flagged": s["anomalies_session_flagged"],
            "top_window": [brief(a) for a in win], "top_volume": [brief(a) for a in vol],
            "top_sessions": [brief(a) for a in ses],
            "alerts_by_service": by_svc.to_dict(), "eval": s["eval"]}


def precursors(name: str, lookback: int = 5) -> dict:
    """Share of high-severity window alerts preceded by a lower alert on the same service within `lookback` windows."""
    an = [a for a in _read(name, "anomalies.json") if a["kind"] == "window"]
    if not an:
        return {"high_alerts": 0, "with_precursor": 0, "share": None, "examples": []}
    df = pd.DataFrame(an)
    df["ws"] = pd.to_datetime(df["window_start"])
    step = pd.Timedelta(_read(name, "run_summary.json")["window"])
    high, hits = df[df["severity"] == "high"], []
    for h in high.itertuples():
        prev = df[(df["service"] == h.service) & (df["severity"] != "high") & (df["ws"] < h.ws)
                  & (df["ws"] >= h.ws - lookback * step)]
        if not prev.empty:
            p = prev.sort_values("ws").iloc[0]
            hits.append({"service": h.service, "high_at": h.window_start, "high_signal": h.signal, "high_z": h.z,
                         "precursor_at": p["window_start"], "precursor_signal": p["signal"], "precursor_z": p["z"],
                         "lead_minutes": round((h.ws - p["ws"]).total_seconds() / 60, 1)})
    return {"high_alerts": len(high), "with_precursor": len(hits),
            "share": round(len(hits) / len(high), 3) if len(high) else None,
            "examples": sorted(hits, key=lambda x: -x["lead_minutes"])[:3]}


def risk_templates(name: str, labels: set[str], min_support: float = 0.01, k: int = 5) -> list[dict]:
    """Templates over-represented in labelled-anomalous sessions (analysis with labels; detection never sees them)."""
    con = duckdb.connect()
    con.register("bad", pd.DataFrame({"session_id": sorted(labels)}))
    df = con.execute(f"""
        WITH s AS (SELECT DISTINCT session_id, template_id, template FROM read_parquet('{_ev(name)}')
                   WHERE session_id IS NOT NULL),
             tag AS (SELECT s.*, b.session_id IS NOT NULL AS is_bad FROM s LEFT JOIN bad b USING (session_id)),
             tot AS (SELECT count(DISTINCT session_id) FILTER (WHERE is_bad) AS nb,
                            count(DISTINCT session_id) FILTER (WHERE NOT is_bad) AS nn FROM tag)
        SELECT template_id, any_value(template) AS template,
               count(*) FILTER (WHERE is_bad) / any_value(tot.nb) AS in_anomalous,
               count(*) FILTER (WHERE NOT is_bad) / any_value(tot.nn) AS in_normal
        FROM tag, tot GROUP BY template_id""").df()
    con.close()
    df = df[df["in_anomalous"] >= min_support]
    df["lift"] = df["in_anomalous"] / df["in_normal"].clip(lower=1e-6)
    df = df.sort_values(["lift", "in_anomalous"], ascending=False).head(k)
    return df.round({"in_anomalous": 4, "lift": 1}).to_dict("records")  # in_normal unrounded: 0 must mean 0


def early_signal(name: str, labels: set[str], template_ids: list[int]) -> dict:
    """In anomalous sessions: time from the first risk-template line to the session's last line."""
    if not template_ids:
        return {}
    con = duckdb.connect()
    con.register("bad", pd.DataFrame({"session_id": sorted(labels)}))
    ids = ",".join(str(int(t)) for t in template_ids)
    lead = con.execute(f"""
        SELECT session_id,
               epoch(max(timestamp)) - epoch(min(timestamp) FILTER (WHERE template_id IN ({ids}))) AS lead_s
        FROM read_parquet('{_ev(name)}') JOIN bad USING (session_id) GROUP BY session_id""").df()["lead_s"].dropna()
    con.close()
    if lead.empty:
        return {}
    return {"sessions": len(lead), "median_lead_s": float(lead.median()), "p90_lead_s": float(lead.quantile(0.9)),
            "share_with_lead_over_60s": round(float((lead > 60).mean()), 3)}


def spawn_times(name: str, labels: set[str]) -> dict:
    """OpenStack: 'Took <x> seconds to spawn the instance' for labelled vs other instances."""
    con = duckdb.connect()
    df = con.execute(f"""
        SELECT session_id, max(CAST(regexp_extract(message, 'Took ([0-9.]+) seconds to spawn', 1) AS DOUBLE)) AS s
        FROM read_parquet('{_ev(name)}') WHERE regexp_matches(message, 'seconds to spawn')
        GROUP BY session_id""").df()
    con.close()
    bad = df[df["session_id"].isin(labels)]
    ok = df[~df["session_id"].isin(labels)]["s"]
    if ok.empty:
        return {}
    return {"normal_instances": len(ok), "normal_median_s": float(ok.median()), "normal_p99_s": float(ok.quantile(0.99)),
            "labelled": {r.session_id: float(r.s) for r in bad.itertuples()}}


def build() -> dict:
    from logpulse.eval.run_eval import load_labels
    out = {"explored": {}, "found": {}, "risk": {}}
    for fam in FAMILIES:
        name = pick(fam)
        if not name:
            continue
        out["explored"][fam] = explored(name)
        out["found"][fam] = found(name)
        risk = {"precursors": precursors(name)}
        cfg = config.dataset(name)
        if "labels" in cfg and Path(cfg["labels"]["file"]).exists():
            labels = load_labels(cfg["labels"])
            if fam == "hdfs":
                rt = risk_templates(name, labels)
                risk["risk_templates"] = rt
                risk["early_signal"] = early_signal(name, labels, [r["template_id"] for r in rt])
            if fam == "openstack":
                risk["spawn_times"] = spawn_times(name, labels)
        out["risk"][fam] = risk
    (ROOT / "artifacts").mkdir(exist_ok=True)
    (ROOT / "artifacts" / "findings.json").write_text(json.dumps(out, indent=2, default=str))
    return out


# --- report ---------------------------------------------------------------------------------------------
def _fmt(x) -> str:
    return f"{x:,}" if isinstance(x, int) else str(x)


def _ga(name: str) -> str:
    """Grouping accuracy needs Loghub ground-truth templates, which exist only for the 2k samples."""
    for n in (name, name if name.endswith("_2k") else f"{name}_2k"):
        if _has_run(n) and _read(n, "run_summary.json")["grouping_accuracy"] is not None:
            return f"{_read(n, 'run_summary.json')['grouping_accuracy']}" + ("" if n == name else " (2k)")
    return "—"


def report(f: dict) -> str:
    L = ["# LogPulse — Day 1 checkpoint", "",
         ("_Generated by `python -m logpulse.eval.findings` from pipeline artifacts. No number in this file is typed "
         "by hand._"), "", "## 1. How we explored the logs", "",
         ("| dataset | lines | parse failures | span (h) | services | templates | sessions | window | grouping acc. "
         "| pipeline ms |"), "|---|---|---|---|---|---|---|---|---|---|"]
    for e in f["explored"].values():
        L.append(f"| {e['dataset']} | {_fmt(e['lines'])} | {_fmt(e['parse_failures'])} | {e['hours']} | "
                 f"{len(e['services'])} | {e['templates']} | {_fmt(e['sessions'])} | {e['window']} | "
                 f"{_ga(e['dataset'])} | {_fmt(round(e['ms']['total']))} |")
    L += ["", ("Method: per-format regex → mask ids/IPs/numbers → Drain3 templates → UTC → Parquet; DuckDB windows "
          "(volume, error rate, timeouts, restarts, p95 latency); rolling robust z-score per service window; "
          "Isolation Forest per session."), ""]
    for fam, e in f["explored"].items():
        top = "; ".join(f"`{t['template'][:60]}` ×{_fmt(t['count'])}" for t in e["top_templates"][:3])
        L.append(f"- **{e['dataset']}** {e['start'][:16]} → {e['end'][:16]} UTC · levels {e['levels']} · top: {top}")
    L += ["", "## 2. What we found", ""]
    for fam, d in f["found"].items():
        L.append(f"### {d['dataset']}: {d['window_alerts']} window alerts, {_fmt(d['sessions_flagged'])} sessions flagged")
        if d["eval"]:
            e = d["eval"]
            L.append(f"- Detection ({e['split']}): **precision {e['precision']}, recall {e['recall']}, F1 {e['f1']}**, "
                     f"false-alarm rate {e['false_alarm_rate']} (TP {_fmt(e['tp'])} · FP {_fmt(e['fp'])} · "
                     f"FN {_fmt(e['fn'])} · TN {_fmt(e['tn'])})")
        svc = ", ".join(f"{k} {v}" for k, v in list(d["alerts_by_service"].items())[:5])
        L.append(f"- Affected services (window alerts): {svc or 'none'}")
        for a in d["top_window"][:3]:
            L.append(f"- `{a['id']}` {a['window_start'][:16]} **{a['service']}** {a['signal']}={a['value']:g} vs "
                     f"baseline {a['baseline_median']:g} (z={a['z']}) — `{(a['evidence'] or '')[:110]}`")
        for a in d["top_volume"][:2]:
            L.append(f"- volume burst (often benign) `{a['id']}` {a['window_start'][:16]} {a['service']} "
                     f"{a['value']:g} lines vs baseline {a['baseline_median']:g} — `{(a['evidence'] or '')[:90]}`")
        for a in d["top_sessions"][:2]:
            L.append(f"- `{a['id']}` session {a['entity']} ({a['service']}, score {a['score']}) — "
                     f"`{(a['evidence'] or '')[:110]}`")
        L.append("")
    L += ["## 3. What signals risk", ""]
    for fam, r in f["risk"].items():
        p = r["precursors"]
        if p["high_alerts"]:
            L.append(f"- **{fam} precursors:** {p['with_precursor']} of {p['high_alerts']} high-severity window alerts "
                     f"had a lower alert on the same service up to 5 windows earlier (share {p['share']}).")
            for x in p["examples"][:2]:
                L.append(f"  - {x['service']}: {x['precursor_signal']} (z={x['precursor_z']}) at {x['precursor_at'][:16]} → "
                         f"{x['high_signal']} (z={x['high_z']}) at {x['high_at'][:16]}, **{x['lead_minutes']} min earlier**")
        if r.get("risk_templates"):
            L.append(f"- **{fam} risk templates** (presence in labelled-anomalous vs normal blocks; labels used for "
                     "analysis only):")
            for t in r["risk_templates"]:
                ratio = "never in normal blocks" if t["in_normal"] == 0 else f"lift {t['lift']:,.0f}×"
                L.append(f"  - `{t['template'][:80]}` — in {t['in_anomalous']:.1%} of anomalous vs "
                         f"{t['in_normal']:.3%} of normal blocks ({ratio})")
        es = r.get("early_signal")
        if es:
            L.append(f"- **{fam} early signal:** in {_fmt(es['sessions'])} anomalous blocks the first risk-template line "
                     f"comes a median **{es['median_lead_s']:.0f} s** (p90 {es['p90_lead_s']:.0f} s) before the block's "
                     f"last line; {es['share_with_lead_over_60s']:.0%} give more than a minute of warning.")
        sp = r.get("spawn_times")
        if sp:
            lab = ", ".join(f"{v:.1f} s" for v in sp["labelled"].values()) or "not in this sample"
            L.append(f"- **{fam} timing:** normal instances spawn in a median {sp['normal_median_s']:.1f} s "
                     f"(p99 {sp['normal_p99_s']:.1f} s, n={_fmt(sp['normal_instances'])}); the labelled faulty "
                     f"instances: {lab}. Template counts alone miss these faults → latency features go into CP3.")
    L += ["", "## 4. Next (CP3)", "",
          ("Correlation across services (±5 min, root cause), trend-based prediction with lead time, explainer with "
          "runbook fallback, LangGraph orchestrator, Docker.")]
    return "\n".join(L) + "\n"


def main() -> None:
    f = build()
    p = ROOT / "reports" / "checkpoint_day1.md"
    p.parent.mkdir(exist_ok=True)
    p.write_text(report(f), encoding="utf-8")
    print(f"wrote {p} and artifacts/findings.json")


if __name__ == "__main__":
    main()
