"""Phases 2-3 — ingestion, profile, Parser Agent on all three formats."""
import pandas as pd
import pytest
from conftest import needs, write_log

from logpulse.agents.parser import parse_to_parquet, profile
from logpulse.core import config
from logpulse.eval.metrics import grouping_accuracy

CASES = [("hdfs_2k", 0.99), ("openstack_2k", 0.90), ("apache_2k", 0.99)]
REQUIRED = ["timestamp", "ts_original", "service", "component", "level", "pid", "session_id", "request_id",
            "template_id", "template", "params", "message", "latency_ms", "http_status", "raw_line", "parse_ok"]


@pytest.fixture(scope="module")
def parsed(tmp_path_factory):
    out = {}
    for name, _ in CASES:
        if name in config.available():
            c = config.dataset(name)
            d = tmp_path_factory.mktemp(name)
            stats = parse_to_parquet(c["files"], c["format"], d)
            out[name] = (stats, pd.read_parquet(d / "events.parquet"), d, c)
    return out


@pytest.mark.parametrize(("name", "min_ga"), CASES)
def test_sample_parses_fully(parsed, name, min_ga):
    if name not in parsed:
        pytest.skip("sample missing")
    stats, ev, _, c = parsed[name]
    assert stats["rows"] == len(ev) == 2000 and stats["parse_failures"] == 0
    assert set(REQUIRED) <= set(ev.columns)
    assert str(ev["timestamp"].dt.tz) == "UTC" and ev["timestamp"].notna().all()
    assert ev["ts_original"].notna().all() and ev["template"].notna().all()
    ga = grouping_accuracy(ev["template_id"], pd.read_csv(c["templates_truth"])["EventId"])
    print(f"{name}: grouping accuracy {ga:.3f}")
    assert ga >= min_ga


@needs("hdfs_2k")
def test_hdfs_fields(parsed):
    _, ev, _, _ = parsed["hdfs_2k"]
    dx = ev[ev["service"] == "dfs.DataNode$DataXceiver"]
    assert dx["session_id"].str.match(r"blk_-?\d+").all()
    assert (ev["level"] == "WARN").sum() == 80
    row = ev.iloc[0]
    assert row["ts_original"] == "081109 203615" and str(row["timestamp"]) == "2008-11-09 20:36:15+00:00"
    assert row["session_id"] in list(row["params"])  # masked values are kept as params


@needs("openstack_2k")
def test_openstack_fields(parsed):
    _, ev, _, _ = parsed["openstack_2k"]
    assert set(ev["service"]) == {"nova-api", "nova-compute", "nova-scheduler"}
    wsgi = ev[ev["message"].str.contains("time: ")]
    assert len(wsgi) > 900 and wsgi["latency_ms"].notna().all() and wsgi["http_status"].notna().all()
    assert ev["request_id"].str.startswith("req-").sum() > 1500
    assert ev["session_id"].dropna().str.len().eq(36).all()  # instance uuids
    assert (ev["level"] == "WARN").sum() == 31  # WARNING normalised


@needs("apache_2k")
def test_apache_fields(parsed):
    _, ev, _, _ = parsed["apache_2k"]
    assert (ev["service"] == "apache").all()
    assert ev["level"].value_counts().to_dict() == {"INFO": 1405, "ERROR": 595}  # notice->INFO, error->ERROR


def test_malformed_and_impossible_lines_kept(tmp_path):
    f = write_log(tmp_path / "x.log", [
        "081109 203615 148 INFO dfs.DataNode$PacketResponder: PacketResponder 1 for block blk_1 terminating",
        "this is garbage",
        "",
        "081399 203807 222 WARN dfs.DataNode$DataXceiver: month 13 is impossible blk_2",
    ])
    stats = parse_to_parquet([f], "hdfs", tmp_path / "o")
    ev = pd.read_parquet(tmp_path / "o" / "events.parquet")
    assert stats == {"rows": 3, "parse_failures": 1, "templates": 2}
    bad = ev[~ev["parse_ok"]].iloc[0]
    assert bad["raw_line"] == "this is garbage" and pd.isna(bad["timestamp"])
    assert ev.iloc[2]["parse_ok"] and pd.isna(ev.iloc[2]["timestamp"])  # regex ok, date impossible -> NaT


def test_empty_file(tmp_path):
    f = write_log(tmp_path / "e.log", [""])
    stats = parse_to_parquet([f], "apache", tmp_path / "o")
    assert stats["rows"] == 0 and len(pd.read_parquet(tmp_path / "o" / "events.parquet")) == 0


@needs("hdfs_2k")
def test_chunked_equals_single_batch(tmp_path):
    files = config.dataset("hdfs_2k")["files"]
    parse_to_parquet(files, "hdfs", tmp_path / "a", chunk_size=10_000)
    parse_to_parquet(files, "hdfs", tmp_path / "b", chunk_size=137)
    a, b = (pd.read_parquet(tmp_path / x / "events.parquet") for x in "ab")
    pd.testing.assert_frame_equal(a, b)


def test_multiple_files_continue_line_numbers(tmp_path):
    f1 = write_log(tmp_path / "a.log", ["[Sun Dec 04 04:47:44 2005] [notice] hello 1"])
    f2 = write_log(tmp_path / "b.log", ["[Sun Dec 04 04:47:45 2005] [error] boom 2"])
    parse_to_parquet([f1, f2], "apache", tmp_path / "o")
    ev = pd.read_parquet(tmp_path / "o" / "events.parquet")
    assert list(ev["line_no"]) == [1, 2] and list(ev["source_file"]) == ["a.log", "b.log"]


@needs("hdfs_2k", "openstack_2k")
@pytest.mark.parametrize("name", ["hdfs_2k", "openstack_2k"])
def test_profile(parsed, name):
    _, _, d, c = parsed[name]
    p = profile(d, name, c["files"])
    assert p.lines == 2000 and p.parse_failures == 0 and p.start < p.end and p.duration_hours > 0
    assert sum(p.services.values()) == 2000 and sum(p.levels.values()) == 2000
    assert len(p.top_templates) == 10 and p.templates >= 10


def test_openstack_traceback_line_without_context(tmp_path):
    """Real full-OpenStack lines: Python tracebacks have no [req-...] block."""
    f = write_log(tmp_path / "o.log", [
        ('nova-compute.log.1.2017-05-16_13:55:31 2017-05-16 03:19:45.356 2931 ERROR oslo_service.periodic_task   '
        'File "/usr/lib/python2.7/dist-packages/nova/virt/libvirt/driver.py", line 7089, in update'),
        ("nova-api.log.1.2017-05-16_13:53:08 2017-05-16 00:00:00.008 25746 INFO nova.osapi_compute.wsgi.server "
        '[req-38101a0b-2096-447d-96ea-a692162415ae 113d - - -] 10.11.10.1 "GET /v2/x HTTP/1.1" status: 200 len: 1 '
        "time: 0.2477829"),
        "nova-compute.log.1.2017-05-17_12:02:35 2017-05-16 16:30:35.360 2931 ERROR oslo_service.periodic_task",
    ])
    stats = parse_to_parquet([f], "openstack", tmp_path / "o")
    ev = pd.read_parquet(tmp_path / "o" / "events.parquet")
    assert stats["parse_failures"] == 0
    assert ev.iloc[0]["level"] == "ERROR" and ev.iloc[0]["message"].startswith("File ")
    assert pd.isna(ev.iloc[0]["request_id"]) and ev.iloc[1]["request_id"].startswith("req-38101a0b")
    assert ev.iloc[2]["level"] == "ERROR" and ev.iloc[2]["message"] == ""


def test_orphan_apache_lines_counted_not_dropped(tmp_path):
    """Real full-Apache quirk: 4,478 bare 'script not found or unable to stat' lines with no header."""
    f = write_log(tmp_path / "a.log", ["[Sat Jul 02 12:46:09 2005] [error] [client 1.2.3.4] Directory index forbidden",
                                       "script not found or unable to stat"])
    stats = parse_to_parquet([f], "apache", tmp_path / "o")
    assert stats["rows"] == 2 and stats["parse_failures"] == 1
