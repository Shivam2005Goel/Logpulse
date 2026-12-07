"""Pipeline (CP1): parse -> metrics -> detect -> artifacts/<dataset>/. Logs real ms per stage."""
import argparse
import json
import time
from pathlib import Path

import pandas as pd

from logpulse.detector import detect, warn_coverage
from logpulse.parser import grouping_accuracy, parse, to_metrics

ROOT = Path(__file__).resolve().parent.parent
DATASETS = {"hdfs": ROOT / "data" / "raw" / "HDFS_2k.log"}
FREQ = "30min"


def run(dataset: str = "hdfs", log_path: str | Path | None = None, out_dir: str | Path | None = None) -> dict:
    log_path = Path(log_path or DATASETS[dataset])
    out = Path(out_dir or ROOT / "artifacts" / dataset)
    out.mkdir(parents=True, exist_ok=True)
    ms = {}

    t = time.perf_counter()
    events, n_failed = parse(log_path)
    ms["parse"] = (time.perf_counter() - t) * 1000

    t = time.perf_counter()
    metrics = to_metrics(events, FREQ)
    ms["metrics"] = (time.perf_counter() - t) * 1000

    t = time.perf_counter()
    alerts = detect(metrics, events, FREQ)
    ms["detect"] = (time.perf_counter() - t) * 1000

    events.to_parquet(out / "events.parquet", index=False)
    metrics.to_parquet(out / "metrics.parquet", index=False)
    (out / "anomalies.json").write_text(json.dumps(alerts, indent=2))

    summary = {
        "dataset": dataset, "log_path": str(log_path), "rows": len(events), "parse_failures": n_failed,
        "templates": int(events["template_id"].nunique()), "windows": len(metrics), "window": FREQ,
        "alerts": len(alerts),
        "alerts_by_signal": {s: sum(a["signal"] == s for a in alerts) for s in ("line_count", "warn_count")},
        "warn_lines": int((events["level"] != "INFO").sum() - n_failed),
        "warn_coverage": round(warn_coverage(events, alerts), 3),
        "ms": {k: round(v, 1) for k, v in ms.items()} | {"total": round(sum(ms.values()), 1)},
    }
    truth = log_path.with_name(log_path.name + "_structured.csv")
    if truth.exists():  # Loghub ground-truth templates: used only to score Drain3, never as input
        true_ids = pd.read_csv(truth)["EventId"]
        ok = events[events["parse_ok"]]
        # Line-aligned only when every line parsed; otherwise skip rather than report a wrong number.
        summary["drain3_grouping_accuracy"] = (
            round(grouping_accuracy(ok["template_id"], true_ids), 3) if len(ok) == len(true_ids) else None)
    (out / "run_summary.json").write_text(json.dumps(summary, indent=2))
    return summary


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default="hdfs", choices=sorted(DATASETS))
    ap.add_argument("--log", help="override log path (e.g. organiser data)")
    args = ap.parse_args()
    print(json.dumps(run(args.dataset, args.log), indent=2))
