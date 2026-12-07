import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from logpulse.core import config

SAMPLES = ["hdfs_2k", "openstack_2k", "apache_2k"]


def needs(*names):
    missing = [n for n in names if n not in config.available()]
    return pytest.mark.skipif(bool(missing), reason=f"data missing for {missing}: run scripts/download_data.py")


@pytest.fixture(scope="session")
def sample_runs():
    """Run the pipeline once per 2k sample for the whole test session."""
    from logpulse.run import run
    return {n: run(n) for n in SAMPLES if n in config.available()}


def write_log(path: Path, lines: list[str]) -> Path:
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path
