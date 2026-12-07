"""GraphStore: one interface, two backends (specs/correlation.md section 2).

Neo4j is used when NEO4J_URI is set and the server answers within the timeout; otherwise NetworkX
(in-process, always available). Both compute components over the same LINK edge types, so the
Correlator gets identical incidents from either backend (pinned by tests/test_correlator.py).

nodes: [{"id", "label", **props}]   edges: [{"src", "dst", "type", **props}]
"""
import logging
import os
import time

import networkx as nx

LINK = ("ABOUT", "NEAR")  # edge types that join anomalies into one incident (ON / TALKS_TO are context only)
log = logging.getLogger(__name__)


class NetworkXStore:
    backend = "networkx"

    def load(self, run: str, nodes: list[dict], edges: list[dict]) -> None:
        self.g = nx.MultiDiGraph()
        for n in nodes:
            self.g.add_node(n["id"], **n)
        for e in edges:
            self.g.add_edge(e["src"], e["dst"], **e)
        self.link = nx.Graph()
        self.link.add_nodes_from(n["id"] for n in nodes if n["label"] in ("Anomaly", "Entity"))
        self.link.add_edges_from((e["src"], e["dst"]) for e in edges if e["type"] in LINK)

    def _anomalies(self, ids) -> set[str]:
        return {i for i in ids if self.g.nodes[i]["label"] == "Anomaly"}

    def components(self) -> list[set[str]]:
        return [a for c in nx.connected_components(self.link) if (a := self._anomalies(c))]

    def subgraph(self, anomaly_id: str) -> set[str]:
        return self._anomalies(nx.node_connected_component(self.link, anomaly_id))

    def close(self) -> None:
        pass


class Neo4jStore:
    backend = "neo4j"

    def __init__(self, uri: str, user: str, password: str, timeout_s: float = 3.0):
        from neo4j import GraphDatabase
        self.driver = GraphDatabase.driver(uri, auth=(user, password), connection_timeout=timeout_s,
                                           connection_acquisition_timeout=timeout_s, max_transaction_retry_time=timeout_s)
        self.driver.verify_connectivity()
        for label in ("Anomaly", "Entity", "Service"):
            self._q(f"CREATE INDEX {label.lower()}_run_id IF NOT EXISTS FOR (n:{label}) ON (n.run, n.id)")

    def _q(self, cypher: str, **params):
        return self.driver.execute_query(cypher, params).records

    def load(self, run: str, nodes: list[dict], edges: list[dict]) -> None:
        self.run = run
        self._q("MATCH (n {run: $run}) DETACH DELETE n", run=run)  # a re-run replaces the previous one
        labels = {n["id"]: n["label"] for n in nodes}
        for label in sorted(set(labels.values())):
            rows = [{k: v for k, v in n.items() if k != "label"} for n in nodes if n["label"] == label]
            self._q(f"UNWIND $rows AS r CREATE (n:{label}) SET n = r, n.run = $run", rows=rows, run=run)
        groups: dict[tuple, list] = {}
        for e in edges:
            groups.setdefault((labels[e["src"]], e["type"], labels[e["dst"]]), []).append(
                {"s": e["src"], "d": e["dst"], "p": {k: v for k, v in e.items() if k not in ("src", "dst", "type")}})
        for (ls, t, ld), rows in groups.items():
            self._q(f"UNWIND $rows AS r MATCH (a:{ls} {{run: $run, id: r.s}}), (b:{ld} {{run: $run, id: r.d}}) "
                    f"CREATE (a)-[e:{t}]->(b) SET e = r.p", rows=rows, run=run)

    def components(self) -> list[set[str]]:
        """Connected components in Cypher, no plugins: min-id label propagation over LINK edges."""
        self._q("MATCH (n {run: $run}) WHERE n:Anomaly OR n:Entity SET n.comp = n.id", run=self.run)
        rel = "|".join(LINK)
        while self._q(f"MATCH (a {{run: $run}})-[:{rel}]-(b {{run: $run}}) WITH a, min(b.comp) AS m "
                      "WHERE m < a.comp SET a.comp = m RETURN count(a) AS c", run=self.run)[0]["c"]:
            pass
        rows = self._q("MATCH (a:Anomaly {run: $run}) RETURN a.comp AS c, collect(a.id) AS ids", run=self.run)
        return [set(r["ids"]) for r in rows]

    def subgraph(self, anomaly_id: str) -> set[str]:
        rows = self._q("MATCH (x:Anomaly {run: $run, id: $id}), (a:Anomaly {run: $run}) WHERE a.comp = x.comp "
                       "RETURN collect(a.id) AS ids", run=self.run, id=anomaly_id)
        return set(rows[0]["ids"]) if rows else set()

    def close(self) -> None:
        self.driver.close()


def get_store(prefer: str = "auto", timeout_s: float = 3.0):
    """Neo4j if configured and reachable, else NetworkX. Never raises for a missing/unreachable server."""
    uri = os.getenv("NEO4J_URI")
    if prefer != "networkx" and uri:
        t = time.perf_counter()
        try:
            store = Neo4jStore(uri, os.getenv("NEO4J_USER", "neo4j"), os.getenv("NEO4J_PASSWORD", ""), timeout_s)
            log.info("graph backend: neo4j (%s)", uri)
            return store
        except Exception as e:
            log.warning("neo4j unavailable after %.0f ms (%s): falling back to networkx",
                        (time.perf_counter() - t) * 1000, type(e).__name__)
            if prefer == "neo4j":
                raise
    return NetworkXStore()
