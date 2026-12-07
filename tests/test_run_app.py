import json
from pathlib import Path

import pytest

from logpulse.run import DATASETS, run

ROOT = Path(__file__).resolve().parent.parent
needs_hdfs = pytest.mark.skipif(not DATASETS["hdfs"].exists(), reason="run scripts/download_data.py")


@needs_hdfs
def test_pipeline_end_to_end(tmp_path):
    s = run("hdfs", out_dir=tmp_path)
    for f in ("events.parquet", "metrics.parquet", "anomalies.json", "run_summary.json"):
        assert (tmp_path / f).exists(), f
    alerts = json.loads((tmp_path / "anomalies.json").read_text())
    assert s["rows"] == 2000 and s["parse_failures"] == 0 and s["alerts"] == len(alerts) > 0
    assert any("Got exception while serving" in line for a in alerts for line in a["evidence"])
    assert all(3 <= len(a["evidence"]) <= 5 for a in alerts)
    assert s["drain3_grouping_accuracy"] >= 0.9
    assert all(v >= 0 for v in s["ms"].values())


def test_malformed_log_does_not_crash(tmp_path):
    log = tmp_path / "bad.log"
    log.write_text("garbage\n081109 203615 148 INFO dfs.X: hello 1\nmore garbage\n")
    s = run("hdfs", log_path=log, out_dir=tmp_path / "out")
    assert s["rows"] == 3 and s["parse_failures"] == 2 and s["alerts"] == 0


@needs_hdfs
def test_streamlit_app_renders():
    from streamlit.testing.v1 import AppTest
    at = AppTest.from_file(str(ROOT / "app" / "streamlit_app.py"), default_timeout=120).run()
    assert not at.exception
    assert not at.error
    assert len(at.metric) == 5 and len(at.expander) > 0
