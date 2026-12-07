"""Role 2 contract tests on the hand-built mock fixture (data/mock/mock_50.log)."""
import pandas as pd
import pytest

from logpulse.detector import detect, events_to_df
from logpulse.evaluate import evaluate
from logpulse.parser import parse_file


@pytest.fixture(scope="module", params=[True, False], ids=["rolling", "global"])
def run(request):
    df, _ = parse_file("data/mock/mock_50.log")
    events, feats = detect(df, causal=request.param)
    return df, events_to_df(events), feats


def _at(ev, service, start):
    hit = ev[(ev["service"] == service) & (pd.to_datetime(ev["window_start"]) == pd.Timestamp(start, tz="UTC"))]
    assert len(hit) == 1, f"expected one event for {service} @ {start}, got {len(hit)}"
    return hit.iloc[0]


def test_benign_burst_is_normal_spike(run):
    _, ev, _ = run
    a = _at(ev, "nova-api", "2017-05-16 00:03:00")
    assert a.is_normal_spike and a.signal_type == ["volume"]


def test_failure_window_is_high_severity(run):
    _, ev, _ = run
    a = _at(ev, "nova-api", "2017-05-16 00:07:00")
    assert not a.is_normal_spike and a.severity == "high"
    assert {"error_rate", "latency"} <= set(a.signal_type)
    assert any("status: 500" in line for line in a.evidence_lines)


def test_upstream_compute_warning_is_real(run):
    _, ev, _ = run
    a = _at(ev, "nova-compute", "2017-05-16 00:06:00")
    assert not a.is_normal_spike and "error_rate" in a.signal_type


def test_mock_recall_and_early_warning(run):
    df, ev, _ = run
    m = evaluate(df, ev)
    assert m["recall"] == 1.0
    assert m["incidents_caught_early"] >= 1 and m["lead_time_min"] > 0


def test_gate_labels_and_reasons(run):
    _, ev, _ = run
    spike = _at(ev, "nova-api", "2017-05-16 00:03:00")
    assert spike.gate == "BENIGN_SURGE" and "error ratio stable" in spike.reason
    assert _at(ev, "nova-api", "2017-05-16 00:07:00").gate == "ANOMALY"
    assert set(ev["gate"]) <= {"BENIGN_SURGE", "EARLY_WARNING", "ANOMALY"}


MOCK_GT = [{"scenario": "mock_cascade", "type": "failure", "onset": "2017-05-16T00:06:00Z",
            "failure_time": "2017-05-16T00:07:00Z", "root_cause_service": "nova-compute",
            "affected_services": ["nova-compute", "nova-api"]},
           {"scenario": "mock_burst", "type": "benign", "start": "2017-05-16T00:03:00Z", "end": "2017-05-16T00:03:30Z"}]


def test_ground_truth_scoring_beats_naive(run):
    from logpulse.evaluate import naive_volume_events
    df, ev, feats = run
    m = evaluate(df, ev, MOCK_GT)
    assert m["label_source"] == "ground_truth.json"
    assert m["incidents_caught_early"] == 1 and m["lead_time_min"] > 0
    assert m["benign_false_alarms"] == 0          # the burst is suppressed
    naive = evaluate(df, naive_volume_events(feats), MOCK_GT)
    assert naive["benign_false_alarms"] >= 1      # a volume threshold alerts on the burst


def _synthetic(mem_values, step="30s"):
    """One OpenStack-like service, 1 INFO line per window, mem_pct per window (Fault Lab shape)."""
    from logpulse.parser import COLUMNS
    t0 = pd.Timestamp("2026-01-01", tz="UTC")
    rows = [{c: None for c in COLUMNS} | {"timestamp": t0 + i * pd.Timedelta(step), "dataset": "openstack",
             "service": "orders", "component": "orders", "level": "INFO", "event_id": "E1", "template": "ok",
             "message": "ok", "latency_ms": 250.0, "mem_pct": float(v), "raw_line": f"line {i} mem {v}"}
            for i, v in enumerate(mem_values)]
    return pd.DataFrame(rows, columns=COLUMNS)


def test_trend_detector_fires_on_memory_climb():
    df = _synthetic([50, 62, 47, 58, 44, 60, 49, 55, 58, 66, 78, 92])
    ev = events_to_df(detect(df, causal=True)[0])
    trend = ev[ev["signal_type"].map(lambda s: "trend" in s)]
    assert not trend.empty, "monotonic memory climb must raise a trend signal"
    assert not trend["is_normal_spike"].any()
    assert "mem_mean" in trend.iloc[0]["reason"]


def test_flat_memory_raises_no_trend():
    ev = events_to_df(detect(_synthetic([50, 62, 47, 58, 44, 60, 49, 55, 51, 57, 48, 56]), causal=True)[0])
    assert ev.empty or not ev["signal_type"].map(lambda s: "trend" in s).any()


def test_schema_contract_for_teammates(run):
    _, ev, _ = run
    assert {"event_id", "dataset", "service", "window_start", "window_end", "signal_type", "severity",
            "score", "is_normal_spike", "corr_keys", "evidence_lines", "gate", "reason"} <= set(ev.columns)
    assert ev["evidence_lines"].map(len).between(1, 5).all()
