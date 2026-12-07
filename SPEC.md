# SPEC — LogPulse: Predictive Incident Intelligence

> All later work is checked against this file. If something drifts from it, call it out.

## 1. Problem & Scope
- **Goal:** A 5-agent system over historical application and infrastructure logs: understand → detect anomalies → correlate → predict failures → recommend actions. It ships with a Streamlit dashboard and a pitch of 5 minutes or less.
- **Out of scope:** a full monitoring platform (Dynatrace/Grafana), live production integration, Kubernetes or multi-cluster setups, and anything that touches shared infrastructure.
- **Team:** 5 devs (names TBD). Ownership is in §10.

## 2. Datasets (Loghub, inspected 2026-12-07)
| | **HDFS_2k** (Milestone 1, primary) | **OpenStack_2k** (Milestone 2 + Day 2) |
|---|---|---|
| File | `data/raw/HDFS_2k.log` (+ `_structured.csv`) | `data/raw/OpenStack_2k.log` (+ `_structured.csv`) |
| Line format | `081109 203615 148 INFO dfs.FSNamesystem: <msg>` | `nova-api.log.1.2017-05-16_13:53:08 2017-05-16 00:00:00.008 25746 INFO nova.osapi_compute.wsgi.server [req-… user tenant - - -] <msg>` |
| Time span | ~38 h (2008-11-09 20:36 → 11-11 10:20), sparse | ~15 min (2017-05-16 00:00 → 00:14:47), dense |
| Levels | INFO 1920, WARN 80 | INFO 1969, WARNING 31 |
| "Service" | Component (6): `dfs.FSNamesystem`, `dfs.DataNode$PacketResponder`, `$DataXceiver`, `dfs.FSDataset`, `dfs.DataBlockScanner`, `dfs.DataNode` | Log source (3): `nova-api` 1060, `nova-compute` 933, `nova-scheduler` 7, plus 10 components |
| Correlation key | `block_id` (`blk_-?\d+`), node IP | `request_id` (`req-<uuid>`), `instance_id` (`[instance: <uuid>]`) |
| Latency | **none** | `time: 0.2477829` in s (wsgi lines) → `latency_ms`, plus `status:` HTTP code |
| CPU / memory | **none** | **none** (resource_tracker lines hold claims, not usage %) |
| Event templates | `EventId`/`EventTemplate` in `_structured.csv` (Drain output) | same |

**Labels:** **neither 2k sample ships a label file** (`anomaly_label.csv` / `anomaly_labels.txt` came back 404 from the repo). Validation plan:
- **HDFS ground truth (weak label):** the 80 WARN lines, all template `Got exception while serving blk_<*> to /<*>`, mark their `block_id`s as *failed blocks*. This is the "known failure scenario". The evaluator holds these labels out, and the detector only sees counts and rates. That keeps it from simply learning "level == WARN".
- **Optional upgrade:** the official HDFS block labels (`anomaly_label.csv` in Loghub's full HDFS_v1 release on Zenodo, a large download). Use only if time allows.
- **OpenStack:** the 30 `Unknown base file` warnings from `imagecache` and the 1 power-state sync mismatch from `compute.manager` serve as known events. Latency outliers (`time:` > p99) are a second, metric-based signal.
- We report precision/recall against these labels **and say clearly in the UI that the labels are weak**. No metric is faked.

## 3. Unified schema → `data/processed/<dataset>.parquet`
| column | type | HDFS source | OpenStack source |
|---|---|---|---|
| `timestamp` | datetime64[UTC] | `yyMMdd HHmmss` | `yyyy-MM-dd HH:mm:ss.fff` |
| `dataset` | str | `"hdfs"` | `"openstack"` |
| `service` | str | Component (e.g. `dfs.FSNamesystem`) | log source (`nova-api`/`nova-compute`/`nova-scheduler`) |
| `component` | str | same as service | Python logger (e.g. `nova.compute.manager`) |
| `level` | str | INFO/WARN → normalised `INFO`/`WARN`/`ERROR` | INFO/WARNING → same |
| `pid` | int | col 3 | col 4 |
| `event_id` | str | Drain `EventId` (join on LineId), else a regex template | same |
| `message` | str | content after `: ` | content after `]` |
| `corr_key` | str | `block_id` | `request_id` |
| `entity_id` | str? | node IP if present | `instance_id` if present |
| `latency_ms` | float? | **null** | `time:` × 1000 |
| `http_status` | int? | **null** | `status:` |
| `cpu_pct`, `mem_pct` | float? | **null (absent)** | **null (absent)** |
| `raw_line` | str | full line | full line |

The parser picks a regex by dataset (`hdfs`, `openstack`) and falls back to a generic `timestamp level rest` regex. Lines that fail to parse are counted and shown, never dropped silently.

## 4. Mock fixture (`data/mock/mock_50.log`, Checkpoint 1)
50 lines **in OpenStack line format** (so it covers latency + multi-service), hand-built:
- ~30 normal `nova-api` GETs (`status: 200`, time 0.25–0.30 s) and `nova-compute` lifecycle INFO.
- **Benign spike:** 8 GETs inside 2 s, all 200 and normal latency → must come out `is_normal_spike: true`.
- **Cascading failure:** `nova-compute` `imagecache` WARNINGs → `nova-api` latency climbing to 2–5 s → `status: 500` lines that share `req-`/`instance` IDs → root cause = `nova-compute`.
- A 15-line HDFS-format block where one `block_id` gets the `Got exception while serving` WARN, so Dev B can test both parsers.

## 5. `AnomalyEvent` (locked)
`event_id, dataset, service, time_window (start,end), signal_type ∈ {volume, error_rate, latency, rare_template}, severity ∈ {low,med,high}, score: float, is_normal_spike: bool, corr_keys: list[str], evidence_lines: list[str] (≤5 raw lines)`

**Detection:** per-service windowed features (HDFS 30 min windows, because it's sparse; OpenStack 30 s windows). Features are line count, WARN+ rate, p95 latency and rare-template count. Then a rolling z-score (|z| ≥ 3) **plus** IsolationForest over the feature vectors.

**Causal baseline (M2):** z-scores use the median/MAD of the **previous 12 windows only** (`detector.CAUSAL=True`), so no window is judged with future data. Windows with fewer than 4 prior windows are in warm-up and use the global baseline. Lead time is measured **per incident** (a run of labelled windows per service), against real anomalies whose window *ended* up to 3 windows earlier. Comparison: `python -m logpulse.evaluate`.

**Spike-vs-anomaly filter (revised at CP1, see DEFENSE #2):** volume / IsolationForest signals on their own are **always** `is_normal_spike: true`. That covers a one-window burst, and a persistent one is a load shift. A *real* anomaly needs a **quality signal**: error/WARN rate, latency or rare template. Persistence (≥ 2 consecutive windows) and multiple signals raise severity. Sparse-baseline rule: if WARN or rare-template lines show up in ≤ 20% of a service's windows, any non-zero value fires.
*Why the change:* the original "persists OR second signal" rule promoted 69 volume-only windows in HDFS_2k to "real". The Loghub sample is unevenly sampled in time, so it has long dense stretches that look like sustained volume.

**Gate labels (M2, hybrid upgrade):** each AnomalyEvent also carries `gate` and `reason` (additive fields, nothing renamed):
- `BENIGN_SURGE`: the volume is high, but **all** of these hold: error ratio stable, p95 latency stable, no rare/novel template, no rising trend. It is suppressed (`is_normal_spike: true`), and `reason` lists each check that passed.
- `EARLY_WARNING`: only a **trend** signal fires. Over the last 5 windows, error rate / p95 latency / cpu / mem rise monotonically (≥ 4 of 4 steps up) by ≥ 50% over the start of the run. This is "rising before degradation".
- `ANOMALY`: a quality signal fires (error rate, latency, rare template).

## 6. LangGraph state & 5 agents
`LogPulseState(TypedDict)`: `dataset, dataset_path, offline_mode, logs_path, baseline_metrics, anomalies: list[AnomalyEvent], graph_payload, predictions, recommendations, telemetry: list[{agent, ms, provider}]`
1. **Ingest/Parser:** raw → parquet + baselines per service.
2. **Anomaly Detector:** §5.
3. **Correlator:** links anomalies that share a `corr_key`/`entity_id` or fall within ±1 window across services. Edge direction = the earlier event points to the later one. The root-cause candidate is the earliest upstream node with the highest out-degree.
4. **Predictor:** linear trend on WARN rate / p95 latency → time-to-failure (when the trend crosses a threshold), risk High/Med/Low, and confidence (R² × persistence).
5. **Advisor:** ranked remediation (template map keyed on `signal_type` × `service`, for example imagecache → "clean `_base` cache / check shared storage", HDFS serve exception → "check DataNode health / re-replicate block"), with confidence and expected impact. It answers natural-language questions and cites evidence lines.

## 7. GraphStore
Interface: `upsert_events()`, `get_root_cause_subgraph()`, `export_for_viz()`. Default: **NetworkX**. Optional Day 2: Neo4j in Docker behind the same interface (two-strike rule). Rendered with `pyvis` through `st.components.v1.html`.

## 8. LLM routing
Groq handles natural-language Q&A and short explanations. Gemini handles the root-cause summary over a log window. Each provider gets a **6 s timeout**, then the chain is: the other provider → Ollama (if it's running) → a deterministic rule template. A sidebar **"Force Offline / Rule-Fallback"** toggle skips the network calls entirely. Every call logs `{provider, ms}` to telemetry. Keys live only in `.env`.

## 9. UI, metrics & milestones
- **Sidebar:** dataset dropdown (HDFS / OpenStack / Mock), the Offline toggle, and a metrics bar (precision, recall, lead time in minutes, per-agent ms).
- **Day 1 tabs:** (1) Log EDA & Baselines, (2) Anomalies + Raw Evidence, with a toggle to show or hide normal spikes.
- **Day 2 tabs:** (3) pyvis root-cause graph, (4) risk & time-to-failure, (5) Advisor chat.
- **Metrics:** precision/recall against the §2 labels; lead time = first flagged window vs. the first labelled failure line; per-agent latency.
- **Milestone 1 (by 15:00 Day 1):** HDFS + mock → parquet → anomalies with evidence in Tabs 1–2. Commit to `main`.
- **Milestone 2 (Day 1 elimination):** add OpenStack via the dropdown, the spike filter shown live, and metrics in the UI.
- **Day 2:** agents 3–5, Tabs 3–5, optional Neo4j, a 60 s backup video, and the README architecture diagram.

## 10. Ownership (names TBD)
A: parser + parquet + mock fixture → integration/Docker · B: detector + spike filter + evaluator · C: GraphStore + correlator (+ Neo4j) · D: LLM router + fallback + telemetry → Predictor + Advisor · E: Streamlit tabs + Offline toggle → pitch.

## 11. Hybrid upgrades (adopted from `Problem Statement/diffplan.md`, 2026-12-07)
Stack unchanged: Streamlit, pandas/Parquet, regex templates, LangGraph, NetworkX-first `GraphStore` with optional Neo4j. **No** React / FastAPI / DuckDB / Drain3. All 5 role branches stay as they are. The 15:00 M1 freeze is unaffected: everything below lands after M1.

**11.1 Fault Lab** (`data/faultlab/`, owner TBD, suggest Dev A/C). This is a synthetic multi-service log + metric generator in **OpenStack line format**, so `parser.py` ingests it unchanged. Metrics go inline: `cpu: 41.2 mem: 63.0 time: 0.25`. The parser needs a 2-line addition for `cpu:`/`mem:`. It has 4 scenarios, one file each: `data/faultlab/<scenario>.log` plus `data/faultlab/<scenario>.ground_truth.json`. The evaluator picks both up automatically.
| scenario | type | signal before failure |
|---|---|---|
| `memory_leak` | failure | mem climbs over ~20 min → GC WARNs → OOM ERROR |
| `db_pool_cascade` | failure | db WARN timeouts → payments → orders → gateway 5xx (root cause = db) |
| `slow_dependency` | failure | p95 latency climbs → timeouts → outage |
| `flash_sale` | **benign** | 5× volume, flat error ratio, flat latency → **must not alert** |

`ground_truth.json` contract (Role 2's evaluator reads it):
```json
[{"scenario": "memory_leak", "type": "failure", "onset": "<ISO UTC>", "failure_time": "<ISO UTC>",
  "root_cause_service": "orders", "affected_services": ["orders", "gateway"]},
 {"scenario": "flash_sale", "type": "benign", "start": "<ISO UTC>", "end": "<ISO UTC>"}]
```

**11.2 Role 2 Scorecard** (`python -m logpulse.evaluate`). Rows: Causal vs Global baseline, and **LogPulse vs a Naive Volume Threshold** (alert when the line count is > mean + 3σ). Columns: precision, recall, incidents caught early, median lead time, **benign-surge false alarms**, suppression rate. If a `ground_truth.json` sits next to the log, it is used; otherwise the weak labels from §2.

**11.3 Day 2 Verifier + runbooks** (Dev D). A deterministic Verifier node: every Advisor claim must cite `event_id`s that exist in state → UI badge **"Verified: N/N claims grounded"**. Uncited claims are dropped or rewritten (max 2 retries). `runbooks/*.md` are structured as Investigate / Mitigate / Monitor and keyed by signal × service. They are used directly in Offline Mode. We recommend actions only; nothing is executed.

**11.4 UI polish** (Dev E, post-M1): a dark ops-room theme (`.streamlit/config.toml` + CSS), KPI cards (Alert Compression = lines → real anomalies, Benign Spikes Suppressed, Lead Time, Pipeline Latency), a horizontal Glass-Box Agent Trace bar from `telemetry`, Plotly shaded baseline bands, and on Day 2 a Time-Machine Replay slider that re-runs detection up to time T.

## Judge moment
Load HDFS (then OpenStack) live. The dashboard flags anomalous windows **before** the labelled failure lines, with the exact evidence lines, while the benign spike is marked "normal". The pyvis graph points to `nova-compute` as the root cause. The Advisor answers *"Why did nova-api slow down and what should I do?"*. Then we flip **Force Offline** and it still answers cleanly through the rule fallback.
