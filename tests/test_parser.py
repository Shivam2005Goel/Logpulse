from pathlib import Path

import pandas as pd
import pytest

from logpulse.parser import grouping_accuracy, parse, to_metrics

RAW = Path(__file__).resolve().parent.parent / "data" / "raw"
HDFS = RAW / "HDFS_2k.log"
needs_hdfs = pytest.mark.skipif(not HDFS.exists(), reason="run scripts/download_data.py")


@pytest.fixture(scope="module")
def hdfs():
    return parse(HDFS)


@needs_hdfs
def test_hdfs_parses_fully(hdfs):
    ev, failed = hdfs
    assert len(ev) == 2000 and failed == 0
    assert str(ev["timestamp"].dt.tz) == "UTC"
    assert (ev["level"] == "WARN").sum() == 80
    dx = ev[ev["component"] == "dfs.DataNode$DataXceiver"]
    assert dx["block_id"].notna().all()


@needs_hdfs
def test_drain3_grouping_accuracy(hdfs):
    ev, _ = hdfs
    truth = pd.read_csv(RAW / "HDFS_2k.log_structured.csv")["EventId"]
    ga = grouping_accuracy(ev["template_id"], truth)
    print(f"Drain3 grouping accuracy on HDFS_2k: {ga:.3f}")
    assert ga >= 0.9


def test_malformed_line_kept_and_counted(tmp_path):
    f = tmp_path / "x.log"
    f.write_text(
        "081109 203615 148 INFO dfs.DataNode$PacketResponder: PacketResponder 1 for block blk_1 terminating\n"
        "this is garbage\n\n"
        "081109 203807 222 WARN dfs.DataNode$DataXceiver: Got exception while serving blk_2 to /10.0.0.1:\n"
    )
    ev, failed = parse(f)
    assert len(ev) == 3 and failed == 1
    bad = ev[~ev["parse_ok"]].iloc[0]
    assert bad["raw_line"] == "this is garbage" and pd.isna(bad["timestamp"])


def test_metrics_fill_empty_windows(tmp_path):
    f = tmp_path / "x.log"
    f.write_text(
        "081109 200000 1 INFO a.B: hello 1\n"
        "081109 220000 1 WARN a.B: oops 2\n"  # 2 h later -> 3 empty 30-min windows between
    )
    m = to_metrics(parse(f)[0])
    assert list(m["line_count"]) == [1, 0, 0, 0, 1]
    assert list(m["warn_count"]) == [0, 0, 0, 0, 1]


def test_grouping_accuracy_math():
    assert grouping_accuracy([1, 1, 2], ["a", "a", "b"]) == 1.0
    assert grouping_accuracy([1, 1, 1], ["a", "a", "b"]) == 0.0  # merged groups -> all wrong
    assert grouping_accuracy([], []) == 0.0
