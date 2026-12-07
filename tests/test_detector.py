import pandas as pd

from logpulse.detector import detect, warn_coverage

T0 = pd.Timestamp("2008-11-09 20:00", tz="UTC")
STEP = pd.Timedelta("30min")


def make(counts, warns=None, comp="svc"):
    """Build matching metrics + events for one component from per-window counts."""
    warns = warns or [0] * len(counts)
    ev = []
    for i, (c, w) in enumerate(zip(counts, warns)):
        for j in range(c):
            ev.append({"timestamp": T0 + i * STEP + pd.Timedelta(seconds=j), "component": comp,
                       "level": "WARN" if j < w else "INFO", "raw_line": f"w{i} l{j}", "parse_ok": True})
    events = pd.DataFrame(ev)
    metrics = pd.DataFrame({"component": comp, "window_start": [T0 + i * STEP for i in range(len(counts))],
                            "line_count": counts, "warn_count": warns})
    return metrics, events


def test_flat_series_no_alerts():
    m, e = make([10] * 20)
    assert detect(m, e) == []


def test_injected_spike_flagged_in_right_window():
    counts = [10, 11, 9, 10, 10, 11, 9, 10, 40, 10, 11]
    m, e = make(counts)
    alerts = detect(m, e)
    assert len(alerts) == 1
    a = alerts[0]
    assert a["signal"] == "line_count" and a["value"] == 40 and a["z"] >= 3
    assert pd.Timestamp(a["window_start"]) == T0 + 8 * STEP
    assert a["baseline_median"] == 10.0 and a["id"] == "A001"


def test_warn_burst_evidence_puts_warn_first():
    counts = [10] * 10
    warns = [0] * 9 + [4]
    m, e = make(counts, warns)
    alerts = [a for a in detect(m, e) if a["signal"] == "warn_count"]
    assert len(alerts) == 1
    ev = alerts[0]["evidence"]
    assert 3 <= len(ev) <= 5 and ev[0] == "w9 l0"
    assert warn_coverage(e, alerts) == 1.0


def test_causal_baseline_ignores_future():
    # A later regime change must not raise the baseline used for an earlier window.
    m, e = make([10] * 8 + [30] + [100] * 10)
    first = detect(m, e)[0]
    assert pd.Timestamp(first["window_start"]) == T0 + 8 * STEP and first["baseline_median"] == 10.0


def test_empty_input():
    empty_m = pd.DataFrame(columns=["component", "window_start", "line_count", "warn_count"])
    assert detect(empty_m, pd.DataFrame()) == []
    assert warn_coverage(pd.DataFrame(columns=["parse_ok", "level"]), []) == 0.0
