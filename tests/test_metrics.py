"""Phase 4 — windows, metrics, baselines."""
import pandas as pd
from conftest import needs, write_log

from logpulse.agents.parser import parse_to_parquet
from logpulse.core import config
from logpulse.core.windows import METRICS, baselines, compute_metrics


def _metrics(tmp_path, lines, fmt="apache", window="1min"):
    parse_to_parquet([write_log(tmp_path / "x.log", lines)], fmt, tmp_path / "o")
    return compute_metrics(tmp_path / "o" / "events.parquet", window)


def test_counts_rates_and_empty_windows(tmp_path):
    m = _metrics(tmp_path, [
        "[Sun Dec 04 04:00:05 2005] [notice] child 1 started",
        "[Sun Dec 04 04:00:40 2005] [error] connection timed out for 10.0.0.1",
        "[Sun Dec 04 04:00:50 2005] [error] Restarting worker 3",
        "[Sun Dec 04 04:00:55 2005] [notice] ok",
        "[Sun Dec 04 04:03:10 2005] [notice] ok",  # 04:01 and 04:02 are empty
    ])
    assert list(m["window_start"].dt.strftime("%H:%M")) == ["04:00", "04:01", "04:02", "04:03"]
    assert list(m["line_count"]) == [4, 0, 0, 1]
    first = m.iloc[0]
    assert first["error_count"] == 2 and first["error_rate"] == 0.5
    assert first["timeout_count"] == 1 and first["restart_count"] == 1
    assert m.iloc[1][["line_count", "error_count", "error_rate", "n_templates"]].tolist() == [0, 0, 0.0, 0]
    assert m["p95_latency_ms"].isna().all()  # apache has no latency
    assert str(m["window_start"].dt.tz) == "UTC"


def test_window_size_respected(tmp_path):
    m = _metrics(tmp_path, ["[Sun Dec 04 04:00:05 2005] [notice] a 1",
                            "[Sun Dec 04 04:29:00 2005] [notice] a 2",
                            "[Sun Dec 04 04:31:00 2005] [notice] a 3"], window="30min")
    assert list(m["line_count"]) == [2, 1]


def test_unparsed_lines_excluded_from_metrics(tmp_path):
    m = _metrics(tmp_path, ["garbage", "[Sun Dec 04 04:00:05 2005] [notice] a 1"])
    assert m["line_count"].sum() == 1


@needs("openstack_2k")
def test_openstack_latency_p95(tmp_path):
    c = config.dataset("openstack_2k")
    parse_to_parquet(c["files"], c["format"], tmp_path)
    m = compute_metrics(tmp_path / "events.parquet", c["window"])
    api = m[m["service"] == "nova-api"]
    assert api["p95_latency_ms"].notna().all() and (api["p95_latency_ms"] > 100).all()
    assert m.loc[m["service"] == "nova-scheduler", "p95_latency_ms"].isna().all()
    ev = pd.read_parquet(tmp_path / "events.parquet")
    assert m["line_count"].sum() == len(ev)  # every parsed line lands in exactly one window


def test_baselines_table():
    t = pd.date_range("2020-01-01", periods=5, freq="1min", tz="UTC")
    m = pd.DataFrame({"service": "s", "window_start": t, "line_count": [10, 10, 10, 10, 50],
                      "error_count": 0, "error_rate": 0.0, "timeout_count": 0, "restart_count": 0,
                      "n_templates": 1, "p95_latency_ms": float("nan")})
    b = baselines(m).set_index("metric")
    assert b.loc["line_count", "median"] == 10 and b.loc["line_count", "mad"] == 0
    assert "p95_latency_ms" not in b.index  # all-null metric skipped, not reported as 0
    assert set(b.index) == set(METRICS) - {"p95_latency_ms"}
