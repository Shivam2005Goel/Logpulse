"""Pipeline (agents 1-2 + metrics + eval). Usage: python -m logpulse.run --dataset hdfs_2k"""
import argparse
import json
import time

import pandas as pd

from logpulse.agents.correlator import correlate
from logpulse.agents.detector import detect
from logpulse.agents.parser import parse_to_parquet, profile
from logpulse.core import config
from logpulse.core.schemas import RunSummary
from logpulse.core.windows import baselines, compute_metrics
from logpulse.eval.metrics import grouping_accuracy
from logpulse.eval.run_eval import evaluate


def run(name: str, verbose: bool = False) -> RunSummary:
    cfg, det = config.dataset(name), config.detection()
    missing = [str(p) for p in cfg["files"] if not p.exists()]
    if missing:
        raise FileNotFoundError(f"missing {missing}: run `python scripts/download_data.py`")
    out, ms = config.artifacts(name), {}

    def step(label, fn):
        t = time.perf_counter()
        r = fn()
        ms[label] = round((time.perf_counter() - t) * 1000, 1)
        if verbose:
            print(f"[{label}] {ms[label]:.0f} ms")
        return r

    stats = step("parse", lambda: parse_to_parquet(cfg["files"], cfg["format"], out))
    prof = step("profile", lambda: profile(out, name, cfg["files"]))
    (out / "profile.json").write_text(prof.model_dump_json(indent=2))
    if verbose:
        print(prof.model_dump_json(indent=2))
    ev = out / "events.parquet"
    metrics = step("metrics", lambda: compute_metrics(ev, cfg["window"]))
    metrics.to_parquet(out / "metrics.parquet", index=False)
    baselines(metrics).to_parquet(out / "baselines.parquet", index=False)
    anomalies, scores = step("detect", lambda: detect(ev, metrics, cfg["window"], det))
    (out / "anomalies.json").write_text(json.dumps([a.model_dump(mode="json") for a in anomalies], indent=1))
    scores.to_parquet(out / "session_scores.parquet", index=False)
    result = step("eval", lambda: evaluate(name, scores))
    incidents, corr = step("correlate", lambda: correlate(name, anomalies))

    ga = None
    if "templates_truth" in cfg and cfg["templates_truth"].exists():  # Loghub truth: scoring only, never input
        truth = pd.read_csv(cfg["templates_truth"])["EventId"]
        pred = pd.read_parquet(ev, columns=["template_id"])["template_id"]
        ga = round(grouping_accuracy(pred, truth), 4) if len(pred) == len(truth) else None

    summary = RunSummary(
        dataset=name, rows=stats["rows"], parse_failures=stats["parse_failures"], templates=stats["templates"],
        windows=len(metrics), window=cfg["window"],
        anomalies_window=sum(a.kind == "window" for a in anomalies),
        anomalies_session_flagged=int(scores["is_anomaly"].sum()) if not scores.empty else 0,
        anomalies_in_json=len(anomalies), grouping_accuracy=ga, eval=result,
        incidents=len(incidents), graph_backend=corr["backend"],
        ms=ms | {"total": round(sum(ms.values()), 1)})
    (out / "run_summary.json").write_text(summary.model_dump_json(indent=2))
    return summary


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default="hdfs_2k", choices=sorted(config.datasets()))
    s = run(ap.parse_args().dataset, verbose=True)
    print(s.model_dump_json(indent=2))
