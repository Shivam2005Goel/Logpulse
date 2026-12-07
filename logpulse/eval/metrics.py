"""Evaluation metrics: detection P/R/F1/false-alarm rate, Loghub parsing grouping accuracy."""
import numpy as np
import pandas as pd


def prf(y_true, y_pred) -> dict:
    """Binary detection metrics. Zero-division -> 0.0 (reported, never hidden)."""
    t, p = np.asarray(y_true, bool), np.asarray(y_pred, bool)
    tp, fp = int((t & p).sum()), int((~t & p).sum())
    fn, tn = int((t & ~p).sum()), int((~t & ~p).sum())
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"precision": round(precision, 4), "recall": round(recall, 4), "f1": round(f1, 4),
            "false_alarm_rate": round(fp / (fp + tn), 4) if fp + tn else 0.0,
            "tp": tp, "fp": fp, "fn": fn, "tn": tn}


def grouping_accuracy(pred, truth) -> float:
    """Loghub parsing metric: share of lines whose predicted group equals their true group exactly."""
    df = pd.DataFrame({"p": list(pred), "t": list(truth)})
    if df.empty:
        return 0.0
    t_sizes = df.groupby("t").size()
    correct = sum(len(g) for _, g in df.groupby("p")
                  if g["t"].nunique() == 1 and t_sizes[g["t"].iloc[0]] == len(g))
    return correct / len(df)
