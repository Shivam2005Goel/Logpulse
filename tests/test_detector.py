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


def test_schema_contract_for_teammates(run):
    _, ev, _ = run
    assert {"event_id", "dataset", "service", "window_start", "window_end", "signal_type", "severity",
            "score", "is_normal_spike", "corr_keys", "evidence_lines"} <= set(ev.columns)
    assert ev["evidence_lines"].map(len).between(1, 5).all()
