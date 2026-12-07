"""Agent 3 - Correlator (specs/correlation.md). Anomalies -> graph -> connected components -> incidents.

Usage (from existing phase-5 artifacts): python -m logpulse.agents.correlator --dataset hdfs_2k [--backend networkx]
"""
import argparse
import json
import re
import time
from pathlib import Path

import duckdb
import pandas as pd

from logpulse.core import config
from logpulse.core.schemas import Anomaly, Incident, TimelineItem
from logpulse.graph.store import LINK, get_store

SEV = {"low": 0, "med": 1, "high": 2}


def _entities(a: Anomaly, patterns: list[re.Pattern]) -> set[str]:
    if a.entity:
        return {a.entity}
    out = set()
    for line in a.evidence.lines:
        for p in patterns:
            out.update(m.group(1) if p.groups else m.group(0) for m in p.finditer(line))
    return out


def build_graph(anomalies: list[Anomaly], window: str, ccfg: dict, events_path: Path | None = None):
    """Nodes + edges for the GraphStore. Pure function, so both backends load the exact same graph."""
    patterns = [re.compile(p) for p in ccfg["entity_patterns"]]
    nodes, edges = [], []
    services = sorted({a.service for a in anomalies})
    nodes += [{"id": f"svc:{s}", "label": "Service", "name": s} for s in services]
    ents: dict[str, set[str]] = {}
    for a in anomalies:
        nodes.append({"id": a.id, "label": "Anomaly", "service": a.service, "kind": a.kind, "signal": a.signal,
                      "severity": a.severity, "window_start": a.window_start.isoformat(),
                      "window_end": a.window_end.isoformat()})
        edges.append({"src": a.id, "dst": f"svc:{a.service}", "type": "ON"})
        for e in _entities(a, patterns):
            ents.setdefault(e, set()).add(a.id)
            edges.append({"src": a.id, "dst": f"ent:{e}", "type": "ABOUT"})
    nodes += [{"id": f"ent:{e}", "label": "Entity", "key": e} for e in sorted(ents)]

    # NEAR: sweep over WINDOW anomalies sorted by start; link while the gap is <= near_windows windows.
    # Session anomalies are points in time keyed by their block/instance: they join incidents only through
    # ABOUT (a shared entity). Time-linking them too chained all of full HDFS into 1 incident (measured).
    gap = pd.Timedelta(window) * ccfg["near_windows"]
    srt = sorted((a for a in anomalies if a.kind == "window"), key=lambda a: (a.window_start, a.id))
    for i, a in enumerate(srt):
        for b in srt[i + 1:]:
            g = b.window_start - a.window_end
            if g > gap:
                break
            edges.append({"src": a.id, "dst": b.id, "type": "NEAR", "gap_s": max(g.total_seconds(), 0.0)})

    # TALKS_TO: services that share a session/entity in the parsed events (inferred dependency, context only).
    if events_path and events_path.exists() and len(services) > 1:
        q = """WITH s AS (SELECT DISTINCT session_id, service FROM read_parquet(?)
                          WHERE session_id IS NOT NULL AND service IN (SELECT unnest(?)))
               SELECT a.service, b.service, count(*) FROM s a JOIN s b USING (session_id)
               WHERE a.service < b.service GROUP BY 1, 2"""
        for s1, s2, n in duckdb.execute(q, [str(events_path), services]).fetchall():
            edges.append({"src": f"svc:{s1}", "dst": f"svc:{s2}", "type": "TALKS_TO", "shared": int(n)})
    return nodes, edges


def to_incidents(components: list[set[str]], anomalies: list[Anomaly], edges: list[dict], ccfg: dict,
                 backend: str) -> list[Incident]:
    by_id = {a.id: a for a in anomalies}
    degree: dict[str, int] = {}
    ent_of: dict[str, set[str]] = {}
    for e in edges:
        if e["type"] in LINK:
            for n in (e["src"], e["dst"]):
                degree[n] = degree.get(n, 0) + 1
        if e["type"] == "ABOUT":
            ent_of.setdefault(e["src"], set()).add(e["dst"][4:])
    out = []
    for comp in components:
        members = [by_id[i] for i in comp]
        # Root cause: earliest; ties -> higher severity, more links, smaller id (deterministic across backends).
        root = min(members, key=lambda a: (a.window_start, -SEV[a.severity], -degree.get(a.id, 0), a.id))
        tl = sorted(members, key=lambda a: (a.window_start, a.id))
        out.append({
            "anomaly_ids": sorted(comp), "services": sorted({a.service for a in members}),
            "entities": sorted(set().union(*(ent_of.get(a.id, set()) for a in members)))[:ccfg["max_entities"]],
            "start": tl[0].window_start, "end": max(a.window_end for a in members),
            "root_cause_service": root.service, "root_anomaly_id": root.id,
            "timeline": [TimelineItem(anomaly_id=a.id, service=a.service, signal=a.signal, window_start=a.window_start,
                                      severity=a.severity, evidence=a.evidence.lines[:5])
                         for a in tl[:ccfg["max_timeline"]]],
            "severity": max((a.severity for a in members), key=SEV.get), "backend": backend})
    out.sort(key=lambda d: (d["start"], d["root_anomaly_id"]))
    return [Incident(id=f"I{i + 1:04d}", **d) for i, d in enumerate(out)]


def evaluate_incidents(name: str, anomalies: list[Anomaly], incidents: list[Incident], edges: list[dict]) -> dict:
    """Compression + (HDFS only) label purity: share of an incident's labelled blocks with its majority label.
    Uses every entity of the incident (from the graph edges), not the capped list stored in incidents.json."""
    ents: dict[str, set[str]] = {}
    for e in edges:
        if e["type"] == "ABOUT":
            ents.setdefault(e["src"], set()).add(e["dst"][4:])
    sizes = [len(i.anomaly_ids) for i in incidents]
    res = {"anomalies": len(anomalies), "incidents": len(incidents),
           "compression": round(len(anomalies) / len(incidents), 2) if incidents else None,
           "largest_incident": max(sizes) if sizes else 0, "singletons": sum(s == 1 for s in sizes)}
    lab = config.dataset(name).get("labels")
    if lab and lab["kind"] == "hdfs_blocks" and lab["file"].exists():
        labels = pd.read_csv(lab["file"]).set_index("BlockId")["Label"].to_dict()
        hit, tot = 0, 0
        for inc in incidents:
            all_ents = set().union(*(ents.get(i, set()) for i in inc.anomaly_ids))
            ls = [labels[e] for e in all_ents if e in labels]
            if ls:
                hit += max(ls.count("Anomaly"), ls.count("Normal"))
                tot += len(ls)
        res["label_purity"] = round(hit / tot, 4) if tot else None
        # Reference: purity if every labelled block were lumped into ONE incident (= majority-label share).
        pool = [labels[e] for i in anomalies for e in ents.get(i.id, set()) if e in labels]
        res["label_purity_one_incident"] = round(max(pool.count("Anomaly"), pool.count("Normal")) / len(pool), 4) if pool else None
        res["labelled_blocks_in_incidents"] = tot
    return res


def correlate(name: str, anomalies: list[Anomaly] | None = None, prefer: str = "auto") -> tuple[list[Incident], dict]:
    cfg, ccfg, out = config.dataset(name), config.correlation(), config.artifacts(name)
    if anomalies is None:
        anomalies = [Anomaly(**a) for a in json.loads((out / "anomalies.json").read_text())]
    ms = {}
    t = time.perf_counter()
    nodes, edges = build_graph(anomalies, cfg["window"], ccfg, out / "events.parquet")
    ms["build"] = round((time.perf_counter() - t) * 1000, 1)
    store = get_store(prefer, ccfg["neo4j_timeout_s"])
    try:
        t = time.perf_counter()
        store.load(name, nodes, edges)
        comps = store.components() if anomalies else []
        ms[store.backend] = round((time.perf_counter() - t) * 1000, 1)
    finally:
        store.close()
    incidents = to_incidents(comps, anomalies, edges, ccfg, store.backend)
    stats = {"dataset": name, "backend": store.backend, "nodes": len(nodes), "edges": len(edges),
             **evaluate_incidents(name, anomalies, incidents, edges), "ms": ms}
    (out / "incidents.json").write_text(json.dumps([i.model_dump(mode="json") for i in incidents], indent=1))
    (out / "correlation.json").write_text(json.dumps(stats, indent=2))
    return incidents, stats


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default="hdfs_2k", choices=sorted(config.datasets()))
    ap.add_argument("--backend", default="auto", choices=["auto", "neo4j", "networkx"])
    a = ap.parse_args()
    print(json.dumps(correlate(a.dataset, prefer=a.backend)[1], indent=2))
