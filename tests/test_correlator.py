"""Phase 7 Correlator: incidents, root cause, NetworkX/Neo4j parity, fallback (specs/correlation.md)."""
import os
from datetime import UTC, datetime, timedelta

import pytest

from logpulse.agents.correlator import build_graph, to_incidents
from logpulse.core.schemas import Anomaly, Evidence
from logpulse.graph.store import NetworkXStore, get_store

CCFG = {"near_windows": 2, "entity_patterns": [r"blk_-?\d+"], "max_timeline": 50, "max_entities": 50}
T0 = datetime(2026, 1, 1, tzinfo=UTC)


def _a(id, minute, service="svcA", kind="window", entity=None, sev="med", lines=("ok",)):
    s = T0 + timedelta(minutes=minute)
    return Anomaly(id=id, kind=kind, service=service, entity=entity, signal="error_count", window_start=s,
                   window_end=s if kind == "session" else s + timedelta(minutes=1), value=1.0, severity=sev,
                   evidence=Evidence(lines=list(lines), line_count_in_scope=len(lines)))


def fixture():
    return [
        _a("W1", 0, "db", sev="med"),                                  # cascade: db at t0 ...
        _a("W2", 1, "api", sev="high"),                                # ... api a minute later
        _a("W3", 2, "api", sev="high", lines=("read blk_7 failed",)),  # mentions blk_7
        _a("S1", 300, "dn", kind="session", entity="blk_7"),           # far in time, same block -> same incident
        _a("W4", 120, "cache", sev="low"),                             # isolated -> own incident
    ]


def _run(store):
    anoms = fixture()
    nodes, edges = build_graph(anoms, "1min", CCFG)
    store.load("test_run", nodes, edges)
    try:
        return to_incidents(store.components(), anoms, edges, CCFG, store.backend)
    finally:
        store.close()


def test_incidents_root_cause_and_timeline():
    inc = _run(NetworkXStore())
    assert [i.anomaly_ids for i in inc] == [["S1", "W1", "W2", "W3"], ["W4"]]
    first = inc[0]
    assert first.root_anomaly_id == "W1" and first.root_cause_service == "db"
    assert [t.anomaly_id for t in first.timeline] == ["W1", "W2", "W3", "S1"]
    assert first.severity == "high" and "blk_7" in first.entities


def test_session_anomalies_are_not_time_linked():
    anoms = [_a("S1", 0, kind="session", entity="blk_1"), _a("S2", 0, kind="session", entity="blk_2")]
    nodes, edges = build_graph(anoms, "1min", CCFG)
    s = NetworkXStore()
    s.load("t", nodes, edges)
    assert sorted(map(sorted, s.components())) == [["S1"], ["S2"]]


def test_unreachable_neo4j_falls_back_to_networkx(monkeypatch):
    monkeypatch.setenv("NEO4J_URI", "bolt://127.0.0.1:1")  # nothing listens on port 1
    assert get_store(timeout_s=1).backend == "networkx"


def test_empty_input():
    assert to_incidents([], [], [], CCFG, "networkx") == []


def _neo4j_up():
    if not os.getenv("NEO4J_URI"):
        return False
    try:
        get_store("neo4j", 2).close()
        return True
    except Exception:  # noqa: BLE001
        return False


@pytest.mark.skipif(not _neo4j_up(), reason="Neo4j not running (NEO4J_URI unset or unreachable)")
def test_neo4j_matches_networkx():
    nx_inc, neo_inc = _run(NetworkXStore()), _run(get_store("neo4j"))
    strip = lambda incs: [i.model_dump(exclude={"backend"}) for i in incs]
    assert strip(nx_inc) == strip(neo_inc)
    assert neo_inc[0].backend == "neo4j"
