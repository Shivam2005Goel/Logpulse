# Phase 7 — Correlation Agent (Agent 3)

Groups related anomalies across services and time into **incidents**, each with a root cause and a timeline. Graph backend: **Neo4j when reachable, NetworkX otherwise**, behind one interface, so the demo never depends on a running server. Thresholds in `configs/correlation.yaml` (ask before changing).

**Input:** `artifacts/<ds>/anomalies.json` (phase 5, `Anomaly` schema) + `events.parquet` for entity keys (HDFS `block_id`, OpenStack `instance_id` / `request_id`).

**1. Graph model**
- Nodes: `Anomaly` (id, service, kind, window_start/end, severity, z/score), `Service`, `Entity` (block / instance / request id).
- Edges:
  - `(Anomaly)-[:ON]->(Service)`
  - `(Anomaly)-[:ABOUT]->(Entity)`: the session key of a session anomaly, or the entities named in a window anomaly's evidence lines.
  - `(Anomaly)-[:NEAR {gap_s}]->(Anomaly)`: two **window** anomalies whose windows overlap or are ≤ `near_windows` (default 2) windows apart, on any service. Session anomalies join only through `ABOUT` (decided 2026-12-07: time-linking them chained all 1,586 full-HDFS anomalies into 1 incident; window-only gives 249).
  - `(Service)-[:TALKS_TO {shared}]->(Service)`: the two services share ≥ 1 entity in `events.parquet` (inferred dependency = the "enrich with context" step).

**2. `GraphStore` interface** (`logpulse/graph/store.py`)
- `load(nodes, edges)`, `components() -> list[set[str]]` (anomaly ids linked through `ABOUT`/`NEAR`), `subgraph(anomaly_id)` for the dashboard.
- `Neo4jStore`: official `neo4j` driver, `connection_timeout=3s`, batched `UNWIND … MERGE`, every node tagged with `run_id` (a re-run deletes the old run first), components found in Cypher.
- `NetworkXStore`: in-process, `nx.connected_components()` on the same edges.
- `get_store()`: uses Neo4j if `NEO4J_URI` is set in `.env` **and** the server answers within the timeout; otherwise NetworkX. Logs the backend and its ms; both are stored in each incident and shown in the UI.

**3. Correlator** (`logpulse/agents/correlator.py`)
- Incident = one connected component.
- Root cause = the earliest anomaly in the component; ties broken by severity (high > med > low), then node degree, then id (deterministic, so both backends agree).
- Timeline = the component's anomalies sorted by `window_start`, keeping each one's evidence (≤ 5 lines).
- Incident severity = the highest member severity.
- Output: `Incident` (Pydantic, `core/schemas.py`) → `artifacts/<ds>/incidents.json`. Fields: `id, anomaly_ids, services, entities, start, end, root_cause_service, root_anomaly_id, timeline, severity, backend`.
- Wired into `logpulse/run.py` as a stage after detection, timed in `run_summary.json` `ms`.

**4. Evaluation** (computed from artifacts, never typed by hand)
- Compression: number of anomalies → number of incidents.
- HDFS: label purity per incident (share of an incident's blocks that have the majority label).
- OpenStack: are the 4 labelled faulty instances in incidents of their own, not merged with normal ones?
- Latency per backend (ms).

**5. Tests** (`tests/test_correlator.py`)
- A hand-built set of anomalies gives the expected incidents, root cause and timeline order.
- Parity: NetworkX and Neo4j give identical incidents (skips when Neo4j is not running).
- Fallback: an unreachable `NEO4J_URI` falls back to NetworkX within the timeout and never raises.

**Setup:** pin `neo4j` and `networkx` in `requirements.txt`; add `NEO4J_URI`, `NEO4J_USER`, `NEO4J_PASSWORD` to `.env.example`; README command: `docker run -p 7474:7474 -p 7687:7687 -e NEO4J_AUTH=neo4j/<password> neo4j:5`.

**Acceptance:** `incidents.json` for hdfs_2k, openstack_2k and apache_2k (plus full HDFS), using NetworkX with no Neo4j running and Neo4j when it is; the parity test passes; compression and purity numbers reported.
**Results (NetworkX, 2026-12-07):** hdfs_2k 88 anomalies → 30 incidents; apache_2k 37 → 6; openstack_2k 2 → 1; full HDFS 1,586 → 249 (largest 216, 171 singletons), label purity **0.696** vs 0.573 if everything were one incident; correlation 60 ms + 570 ms graph build. Neo4j parity: not yet run (Docker engine was not starting).
**Risks:** backend disagreement on tie-breaks (pinned by the parity test); a too-wide `near_windows` merging unrelated incidents (purity number shows it).
**Owner:** Role 3 (Shivam). **Out of phase 7:** prediction / risk scores (8), LLM explanations (9).
