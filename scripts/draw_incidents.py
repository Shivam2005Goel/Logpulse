"""Draw the correlation graph as PNGs (NetworkX + matplotlib), from existing artifacts.
Usage: python scripts/draw_incidents.py --dataset hdfs  ->  reports/<ds>_service_map.png, reports/<ds>_incident.png
"""
import argparse
import json
import sys
from collections import Counter
from pathlib import Path

import matplotlib
import networkx as nx

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from logpulse.agents.correlator import build_graph  # noqa: E402
from logpulse.core import config  # noqa: E402
from logpulse.core.schemas import Anomaly  # noqa: E402

SEV_COLOR = {"high": "#d62728", "med": "#ff7f0e", "low": "#f2c14e"}


def short(s: str) -> str:
    return s.replace("dfs.", "").replace("DataNode$", "DN.")


def main(name: str):
    out, rep = config.artifacts(name), config.ROOT / "reports"
    anoms = [Anomaly(**a) for a in json.loads((out / "anomalies.json").read_text())]
    incs = json.loads((out / "incidents.json").read_text())
    nodes, edges = build_graph(anoms, config.dataset(name)["window"], config.correlation(), out / "events.parquet")

    # 1) Service map: node size = anomalies on that service, red ring = root cause of >= 1 incident.
    g = nx.Graph()
    count = Counter(a.service for a in anoms)
    roots = Counter(i["root_cause_service"] for i in incs)
    for s, n in count.items():
        g.add_node(s, n=n)
    for e in edges:
        if e["type"] == "TALKS_TO":
            g.add_edge(e["src"][4:], e["dst"][4:], w=e["shared"])
    pos = nx.circular_layout(g)
    plt.figure(figsize=(11, 8))
    ws = [g[u][v]["w"] for u, v in g.edges]
    mx = max(ws) if ws else 1
    nx.draw_networkx_edges(g, pos, width=[1 + 6 * w / mx for w in ws], edge_color="#9aa5b1", alpha=0.7)
    nx.draw_networkx_nodes(g, pos, node_size=[300 + 25 * g.nodes[s]["n"] for s in g],
                           node_color=["#d62728" if roots[s] else "#4c78a8" for s in g], alpha=0.9)
    nx.draw_networkx_labels(g, pos, {s: f"{short(s)}\n{count[s]} anomalies\n{roots[s]} root causes" for s in g},
                            font_size=8)
    plt.title(f"{name}: service map — edge width = shared blocks/sessions, red = root cause of an incident\n"
              f"{len(anoms)} anomalies → {len(incs)} incidents")
    plt.axis("off")
    p1 = rep / f"{name}_service_map.png"
    plt.savefig(p1, dpi=130, bbox_inches="tight")
    plt.close()

    # 2) One incident: the largest with 2+ services and <= 40 anomalies (readable).
    cand = [i for i in incs if len(i["services"]) >= 2 and len(i["anomaly_ids"]) <= 40] or incs
    inc = max(cand, key=lambda i: len(i["anomaly_ids"]))
    ids = set(inc["anomaly_ids"])
    by = {a.id: a for a in anoms}
    h = nx.Graph()
    for e in edges:
        if e["type"] in ("NEAR", "ABOUT") and e["src"] in ids:
            h.add_edge(e["src"], e["dst"], t=e["type"])
    h.add_nodes_from(ids)
    pos = nx.spring_layout(h, seed=42, k=0.6)
    plt.figure(figsize=(12, 9))
    near = [(u, v) for u, v, d in h.edges(data=True) if d["t"] == "NEAR"]
    about = [(u, v) for u, v, d in h.edges(data=True) if d["t"] == "ABOUT"]
    nx.draw_networkx_edges(h, pos, edgelist=near, edge_color="#4c78a8", width=1.5, label="NEAR (≤2 windows apart)")
    nx.draw_networkx_edges(h, pos, edgelist=about, edge_color="#9aa5b1", style="dashed", label="ABOUT (same block)")
    an = [n for n in h if n in ids]
    ent = [n for n in h if n not in ids]
    nx.draw_networkx_nodes(h, pos, nodelist=ent, node_size=60, node_color="#cfd8e3", node_shape="s")
    nx.draw_networkx_nodes(h, pos, nodelist=an, node_size=[900 if n == inc["root_anomaly_id"] else 350 for n in an],
                           node_color=[SEV_COLOR[by[n].severity] for n in an],
                           edgecolors=["black" if n == inc["root_anomaly_id"] else "white" for n in an], linewidths=3)
    nx.draw_networkx_labels(h, pos, {n: f"{n}\n{short(by[n].service)}" for n in an}, font_size=7)
    plt.legend(loc="lower left")
    plt.title(f"Incident {inc['id']}: {len(ids)} anomalies across {len(inc['services'])} services — "
              f"root cause {short(inc['root_cause_service'])} ({inc['root_anomaly_id']}, black ring)\n"
              f"colour = severity (red high, orange med, yellow low); grey squares = blocks")
    plt.axis("off")
    p2 = rep / f"{name}_incident.png"
    plt.savefig(p2, dpi=130, bbox_inches="tight")
    plt.close()
    print(p1, p2, sep="\n")
    return p1, p2


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default="hdfs")
    main(ap.parse_args().dataset)
