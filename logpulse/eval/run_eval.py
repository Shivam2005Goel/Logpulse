"""Session-level evaluation on the held-out test split. Usage: python -m logpulse.eval --dataset hdfs"""
import argparse
import json
import re
from pathlib import Path

import pandas as pd

from logpulse.core import config
from logpulse.core.schemas import EvalResult
from logpulse.eval.metrics import prf

UUID_RE = re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b")


def load_labels(labels: dict) -> set[str]:
    """-> set of anomalous session ids."""
    f, kind = Path(labels["file"]), labels["kind"]
    if kind == "hdfs_blocks":  # BlockId,Label (Anomaly|Normal)
        df = pd.read_csv(f)
        return set(df.loc[df["Label"] == "Anomaly", "BlockId"])
    if kind == "instance_list":  # instance uuids, one per line (the Loghub file opens with a prose sentence)
        return set(UUID_RE.findall(f.read_text()))
    raise ValueError(f"unknown label kind {kind}")


def evaluate(name: str, scores: pd.DataFrame | None = None) -> EvalResult | None:
    """None when the dataset has no labels or no session scores (UI then says 'no labels')."""
    cfg = config.dataset(name)
    out = config.artifacts(name)
    if "labels" not in cfg or not Path(cfg["labels"]["file"]).exists():
        return None
    if scores is None:
        p = out / "session_scores.parquet"
        if not p.exists():
            return None
        scores = pd.read_parquet(p)
    if scores.empty:
        return None
    bad = load_labels(cfg["labels"])
    split_kind = config.detection()["session"]["split"]
    test, split = scores[scores["split"] == "test"], f"held-out test half ({split_kind} split)"
    if not test["session_id"].isin(bad).any():
        # e.g. OpenStack: all 4 labelled instances fall in the first half. Score every session (labels were
        # still never used for training) and say so, rather than print a meaningless 0.0.
        test, split = scores, "all sessions (held-out half has no labelled anomalies)"
    m = prf(test["session_id"].isin(bad), test["is_anomaly"])
    res = EvalResult(dataset=name, unit="session", split=split,
                     n_test=len(test), labelled_anomalies_test=int(test["session_id"].isin(bad).sum()), **m)
    (out / "eval.json").write_text(res.model_dump_json(indent=2))
    return res


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, choices=sorted(config.datasets()))
    r = evaluate(ap.parse_args().dataset)
    print(json.dumps(r.model_dump(), indent=2) if r else "no labels or no session scores for this dataset")


if __name__ == "__main__":
    main()
