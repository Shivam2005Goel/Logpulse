"""Phase 5 — rolling z-score, Isolation Forest sessions, evidence."""
import random

import numpy as np
import pandas as pd
from conftest import write_log

from logpulse.agents.detector import detect, rolling_z, window_alerts
from logpulse.agents.parser import parse_to_parquet
from logpulse.core import config
from logpulse.core.schemas import Anomaly
from logpulse.core.windows import compute_metrics

CFG = config.detection()
W = CFG["window"]


def _m(values, signal="line_count"):
    t = pd.date_range("2020-01-01", periods=len(values), freq="1min", tz="UTC")
    return pd.DataFrame({"service": "s", "window_start": t, signal: values})


def _wcfg(signal="line_count"):
    return {**W, "signals": [signal]}


def test_flat_series_no_alerts():
    assert window_alerts(_m([10] * 30), "1min", _wcfg()).empty


def test_spike_flagged_in_right_window():
    a = window_alerts(_m([10, 11, 9, 10, 10, 11, 9, 10, 40, 10, 11]), "1min", _wcfg())
    assert len(a) == 1 and a.iloc[0]["value"] == 40 and a.iloc[0]["z"] >= 3
    assert a.iloc[0]["window_start"] == pd.Timestamp("2020-01-01 00:08", tz="UTC")
    assert a.iloc[0]["baseline_median"] == 10 and a.iloc[0]["severity"] == "high"


def test_causal_baseline_ignores_future():
    z, med, _ = rolling_z(np.array([10.0] * 8 + [30] + [100] * 10), 12, 4, 1.0)
    assert med[8] == 10 and z[8] >= 3


def test_sigma_floor_on_flat_zero():
    z, _, sd = rolling_z(np.array([0.0] * 10 + [1]), 12, 4, 1.0)
    assert sd[-1] == 1.0 and z[-1] == 1.0  # one WARN on a silent baseline is not z = inf


def test_drops_are_not_alerts_and_latency_nans_skipped():
    assert window_alerts(_m([10] * 10 + [0]), "1min", _wcfg()).empty
    lat = _m([100.0, np.nan, 101, 99, 100, np.nan, 100, 500], "p95_latency_ms")
    a = window_alerts(lat, "1min", _wcfg("p95_latency_ms"))
    assert len(a) == 1 and a.iloc[0]["value"] == 500


def _session_log(tmp_path, n_normal=300, n_bad=6):
    """HDFS-format log: normal blocks = allocate, receive x3, terminate; bad blocks add serve exceptions."""
    rnd, lines = random.Random(0), []
    blocks = [(f"blk_{1000 + i}", False) for i in range(n_normal)] + [(f"blk_-{9000 + i}", True) for i in range(n_bad)]
    rnd.shuffle(blocks)
    for t, (blk, bad) in enumerate(blocks, 1):
        ts = f"081109 2{t // 3600 % 4}{t // 60 % 60:02d}{t % 60:02d}"
        lines.append(f"{ts} 1 INFO dfs.FSNamesystem: BLOCK* NameSystem.allocateBlock: /f/{t} {blk}")
        for k in range(3):
            lines.append(f"{ts} 2 INFO dfs.DataNode$DataXceiver: Receiving block {blk} src: /10.0.0.{k}:50010")
        if bad:
            lines += [f"{ts} 3 WARN dfs.DataNode$DataXceiver: Got exception while serving {blk} to /10.0.0.9:"] * 4
        lines.append(f"{ts} 4 INFO dfs.DataNode$PacketResponder: PacketResponder 1 for block {blk} terminating")
    out = tmp_path / "o"
    parse_to_parquet([write_log(tmp_path / "s.log", lines)], "hdfs", out)
    return out / "events.parquet", {b for b, bad in blocks if bad}


def test_isolation_forest_flags_odd_sessions_with_evidence(tmp_path):
    ev, bad = _session_log(tmp_path)
    metrics = compute_metrics(ev, "1min")
    anomalies, scores = detect(ev, metrics, "1min", CFG)
    assert len(scores) == 306 and (scores["split"] == "train").sum() == 153
    flagged = set(scores.loc[scores["is_anomaly"], "session_id"])
    assert bad <= flagged  # every injected bad block caught
    sess = [a for a in anomalies if a.kind == "session"]
    top = sess[0]
    assert top.entity in bad and "Got exception while serving" in top.evidence.lines[0]  # WARN first
    assert top.evidence.line_count_in_scope == 9 and len(top.evidence.lines) == 5
    for a in anomalies:
        Anomaly.model_validate(a.model_dump())
        assert 1 <= len(a.evidence.lines) <= 5
        assert len(a.evidence.lines) >= min(3, a.evidence.line_count_in_scope)


def test_too_few_sessions_skips_forest(tmp_path):
    ev, _ = _session_log(tmp_path, n_normal=10, n_bad=1)
    _, scores = detect(ev, compute_metrics(ev, "1min"), "1min", CFG)
    assert scores.empty


def test_empty_metrics(tmp_path):
    ev, _ = _session_log(tmp_path, n_normal=5, n_bad=0)
    anomalies, _ = detect(ev, pd.DataFrame(), "1min", CFG, use_sessions=False)
    assert anomalies == []


def test_split_strategies(tmp_path):
    from logpulse.agents.detector import session_scores
    ev, _ = _session_log(tmp_path)
    s = CFG["session"]
    chrono = session_scores(ev, {**s, "split": "chronological"})
    assert (chrono["split"].iloc[:153] == "train").all() and (chrono["split"].iloc[153:] == "test").all()
    r1, r2 = session_scores(ev, {**s, "split": "random"}), session_scores(ev, {**s, "split": "random"})
    assert (r1["split"] == "train").sum() == 153 and r1["split"].iloc[:153].nunique() == 2  # interleaved
    assert r1["split"].tolist() == r2["split"].tolist()  # seeded -> reproducible
    import pytest
    with pytest.raises(ValueError):
        session_scores(ev, {**s, "split": "nope"})
