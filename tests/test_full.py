"""Full Loghub datasets (minutes). Run: make test-slow  (pytest -m slow)."""
import json

import pytest
from conftest import needs

from logpulse.core import config
from logpulse.core.schemas import Anomaly
from logpulse.run import run

pytestmark = pytest.mark.slow


@pytest.fixture(scope="module")
def full_runs():
    return {}


def _run(full_runs, name):
    if name not in full_runs:
        full_runs[name] = run(name)
    return full_runs[name]


@needs("hdfs")
def test_hdfs_v1_per_block_f1(full_runs):
    s = _run(full_runs, "hdfs")
    assert s.rows == 11_175_629 and s.parse_failures == 0
    p = json.loads((config.artifacts("hdfs") / "profile.json").read_text())
    assert p["sessions"] == 575_061  # every labelled block found
    e = s.eval
    print(f"HDFS_v1 held-out per-block: P={e.precision} R={e.recall} F1={e.f1} FAR={e.false_alarm_rate}")
    assert e.split.startswith("held-out") and e.n_test == 287_531  # random seeded split
    assert e.f1 >= 0.75  # phase 5 target (loglizer IF ~0.80, PCA ~0.77)


@needs("openstack", "apache")
@pytest.mark.parametrize("name", ["openstack", "apache"])
def test_full_datasets_parse_and_detect(full_runs, name):
    s = _run(full_runs, name)
    expected = {"openstack": (207_820, 0), "apache": (56_482, 4_478)}[name]  # apache: real orphan lines; last line has no newline
    assert (s.rows, s.parse_failures) == expected
    out = config.artifacts(name)
    for a in json.loads((out / "anomalies.json").read_text()):
        a = Anomaly.model_validate(a)
        assert 1 <= len(a.evidence.lines) <= 5
