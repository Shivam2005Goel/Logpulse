"""Phase 6 — checkpoint findings + report, on the 2k samples."""
import pandas as pd
import pytest
from conftest import SAMPLES, needs

from logpulse.core import config
from logpulse.eval import findings as F


@pytest.fixture
def only_samples(monkeypatch, sample_runs):
    monkeypatch.setattr(F, "FAMILIES", {"hdfs": ["hdfs_2k"], "openstack": ["openstack_2k"], "apache": ["apache_2k"]})


@needs(*SAMPLES)
def test_build_and_report(only_samples):
    f = F.build()
    assert set(f["explored"]) == {"hdfs", "openstack", "apache"}
    e = f["explored"]["hdfs"]
    assert e["lines"] == 2000 and e["parse_failures"] == 0 and e["grouping_accuracy"] > 0.99
    d = f["found"]["hdfs"]
    assert d["window_alerts"] > 0 and d["top_window"][0]["z"] >= d["top_window"][-1]["z"]
    assert all(a["evidence"] for a in d["top_window"])
    assert all(a["signal"] != "line_count" for a in d["top_window"])  # volume bursts listed apart
    assert all(a["signal"] == "line_count" for a in d["top_volume"])
    md = F.report(f)
    for section in ["## 1. How we explored", "## 2. What we found", "## 3. What signals risk"]:
        assert section in md
    assert "hdfs_2k" in md and "precision" not in md.split("## 2.")[1].split("### openstack")[0]  # no labels -> no P/R


@needs("hdfs_2k")
def test_precursors_lead_is_positive(sample_runs):
    p = F.precursors("hdfs_2k")
    assert p["high_alerts"] >= p["with_precursor"] >= 0
    for x in p["examples"]:
        assert 0 < x["lead_minutes"] <= 5 * 30


@needs("hdfs_2k")
def test_risk_templates_and_early_signal(sample_runs):
    ev = pd.read_parquet(config.artifacts("hdfs_2k") / "events.parquet")
    bad = set(ev.loc[ev["level"] == "WARN", "session_id"].dropna())  # stand-in labels for the test
    rt = F.risk_templates("hdfs_2k", bad)
    assert "Got exception while serving" in rt[0]["template"] and rt[0]["lift"] > 1
    md = F.report({"explored": {}, "found": {}, "risk": {"hdfs": {"precursors": {"high_alerts": 0},
                                                                 "risk_templates": rt}}})
    assert ("never in normal blocks" in md) == (rt[0]["in_normal"] == 0)
    es = F.early_signal("hdfs_2k", bad, [rt[0]["template_id"]])
    assert es["sessions"] > 0 and es["median_lead_s"] >= 0


@needs("openstack_2k")
def test_spawn_times(sample_runs):
    ev = pd.read_parquet(config.artifacts("openstack_2k") / "events.parquet")
    some = set(ev.loc[ev["message"].str.contains("seconds to spawn"), "session_id"].head(1))
    sp = F.spawn_times("openstack_2k", some)
    assert sp["normal_instances"] > 0 and len(sp["labelled"]) == 1 and sp["normal_median_s"] > 0
