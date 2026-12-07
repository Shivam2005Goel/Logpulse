"""Evaluation metrics and label loading."""
import pytest

from logpulse.eval.metrics import grouping_accuracy, prf
from logpulse.eval.run_eval import load_labels


def test_prf():
    m = prf([1, 1, 0, 0, 0], [1, 0, 1, 0, 0])
    assert (m["tp"], m["fp"], m["fn"], m["tn"]) == (1, 1, 1, 2)
    assert m["precision"] == 0.5 and m["recall"] == 0.5 and m["f1"] == 0.5
    assert m["false_alarm_rate"] == pytest.approx(1 / 3, abs=1e-4)


def test_prf_no_predictions_is_zero_not_crash():
    m = prf([1, 0], [0, 0])
    assert m["precision"] == 0.0 and m["f1"] == 0.0


def test_grouping_accuracy():
    assert grouping_accuracy([1, 1, 2], ["a", "a", "b"]) == 1.0
    assert grouping_accuracy([1, 1, 1], ["a", "a", "b"]) == 0.0
    assert grouping_accuracy([1, 2, 3], ["a", "a", "b"]) == pytest.approx(1 / 3)
    assert grouping_accuracy([], []) == 0.0


def test_load_labels(tmp_path):
    f = tmp_path / "l.csv"
    f.write_text("BlockId,Label\nblk_1,Normal\nblk_2,Anomaly\n")
    assert load_labels({"file": f, "kind": "hdfs_blocks"}) == {"blk_2"}
    g = tmp_path / "l.txt"
    u1, u2 = "544fd51c-4edc-4780-baae-ba1d80a0acfc", "ae651dff-c7ad-43d6-ac96-bbcd820ccca8"
    g.write_text(f"The following VM instances have injected anomalies.\n\n{u1}\n{u2}")  # real file's shape
    assert load_labels({"file": g, "kind": "instance_list"}) == {u1, u2}
    with pytest.raises(ValueError):
        load_labels({"file": g, "kind": "nope"})


def test_evaluate_falls_back_when_test_half_has_no_positives(tmp_path, monkeypatch):
    import pandas as pd

    from logpulse.core import config
    from logpulse.eval import run_eval
    lab = tmp_path / "l.txt"
    u = "544fd51c-4edc-4780-baae-ba1d80a0acfc"
    lab.write_text(f"header sentence\n{u}\n")
    monkeypatch.setattr(config, "dataset", lambda n: {"labels": {"file": lab, "kind": "instance_list"}})
    monkeypatch.setattr(config, "artifacts", lambda n: tmp_path)
    scores = pd.DataFrame({"session_id": [u, "a", "b", "c"], "split": ["train", "train", "test", "test"],
                           "is_anomaly": [True, False, False, True]})
    r = run_eval.evaluate("x", scores)
    assert r.split.startswith("all sessions") and r.n_test == 4 and r.labelled_anomalies_test == 1
    assert (r.tp, r.fp, r.fn, r.tn) == (1, 1, 0, 2)
