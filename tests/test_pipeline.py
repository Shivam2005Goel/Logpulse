"""End-to-end: pipeline on each 2k sample, CLI, dashboard."""
import json
import subprocess
import sys

import pytest
from conftest import ROOT, SAMPLES, needs
from streamlit.testing.v1 import AppTest

from logpulse.core import config
from logpulse.core.schemas import Anomaly, DatasetProfile

ARTIFACTS = ["events.parquet", "templates.parquet", "profile.json", "metrics.parquet", "baselines.parquet",
             "anomalies.json", "session_scores.parquet", "run_summary.json"]


@needs(*SAMPLES)
@pytest.mark.parametrize("name", SAMPLES)
def test_pipeline_artifacts(sample_runs, name):
    s, out = sample_runs[name], config.artifacts(name)
    for f in ARTIFACTS:
        assert (out / f).exists(), f
    assert s.rows == 2000 and s.parse_failures == 0 and s.grouping_accuracy >= 0.9
    DatasetProfile.model_validate_json((out / "profile.json").read_text())
    anomalies = [Anomaly.model_validate(a) for a in json.loads((out / "anomalies.json").read_text())]
    assert len(anomalies) == s.anomalies_in_json
    for a in anomalies:
        n = a.evidence.line_count_in_scope
        assert n > 0 and min(3, n) <= len(a.evidence.lines) <= 5
    assert s.eval is None  # 2k samples have no labels -> no P/R/F1 (never faked)
    assert all(v >= 0 for v in s.ms.values()) and s.ms["total"] > 0


@needs("hdfs_2k")
def test_hdfs_2k_warn_lines_reach_evidence(sample_runs):
    anomalies = json.loads((config.artifacts("hdfs_2k") / "anomalies.json").read_text())
    err = [a for a in anomalies if a["signal"] == "error_count"]
    assert err and all("Got exception while serving" in a["evidence"]["lines"][0] for a in err)


@needs("hdfs_2k")
def test_cli_run_and_eval():
    r = subprocess.run([sys.executable, "-m", "logpulse.run", "--dataset", "hdfs_2k"], cwd=ROOT, check=False,
                       capture_output=True, text=True, timeout=300)
    assert r.returncode == 0, r.stderr
    assert '"dataset": "hdfs_2k"' in r.stdout and "[parse]" in r.stdout
    r = subprocess.run([sys.executable, "-m", "logpulse.eval", "--dataset", "hdfs_2k"], cwd=ROOT, check=False,
                       capture_output=True, text=True, timeout=120)
    assert r.returncode == 0 and "no labels" in r.stdout


def test_unknown_dataset_rejected():
    r = subprocess.run([sys.executable, "-m", "logpulse.run", "--dataset", "nope"], cwd=ROOT, check=False,
                       capture_output=True, text=True, timeout=60)
    assert r.returncode != 0 and "invalid choice" in r.stderr


@needs(*SAMPLES)
@pytest.mark.parametrize("name", SAMPLES)
def test_dashboard_renders(sample_runs, name):
    at = AppTest.from_file(str(ROOT / "app" / "streamlit_app.py"), default_timeout=180).run()
    at.sidebar.selectbox[0].set_value(name).run()
    assert not at.exception and not at.error
    charts = [e for e in at.main if getattr(e, "type", "") == "vega_lite_chart"]
    assert len(charts) >= 3  # phase 4: 3 charts per dataset (+ latency when present)
    if name == "openstack_2k":
        assert len(charts) == 4
    assert len(at.tabs) == 4 and len(at.dataframe) >= 1  # baseline table
    assert len(at.expander) > 0  # anomalies with evidence


@needs("hdfs_2k")
def test_dashboard_checkpoint_tab(sample_runs):
    at = AppTest.from_file(str(ROOT / "app" / "streamlit_app.py"), default_timeout=180).run()
    assert len(at.tabs) == 4 and at.tabs[3].label == "Checkpoint"
    assert not at.exception
