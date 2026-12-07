# SPEC — LogPulse: Predictive Incident Intelligence

> Kickoff answers + Judge moment. All work is checked against this file and `specs/` (feature specs, source of truth for behaviour). Rules: `CLAUDE.md`.

## Kickoff answers (2026-12-07)
| Question | Answer |
|---|---|
| Team | Solo (default; names TBD in CLAUDE.md) |
| Organiser dataset | None yet → Loghub: 2k samples, full HDFS_v1, OpenStack, Apache (`configs/datasets.yaml`) |
| LLM | Ollama install **deferred by the user**; nothing in phases 1–5 needs an LLM. Revisit before phase 9 |
| Dependencies | approved: pydantic, PyYAML, python-dotenv, requests (+ drain3, ruff from the stack) |
| Metric | HDFS per-block F1 on a held-out half (target ≥ 0.75); parsing grouping accuracy; ms per stage |
| Out of scope | monitoring platform, Grafana/Dynatrace, live systems, Kubernetes, Kafka, user accounts |

## Agents
| # | Agent | Status | Output |
|---|---|---|---|
| 1 | Parser | ✅ phase 3 | `events.parquet`, `templates.parquet`, `profile.json` |
| — | Metrics | ✅ phase 4 | `metrics.parquet`, `baselines.parquet` |
| 2 | Anomaly Detector | ✅ phase 5 | `anomalies.json` (with evidence), `session_scores.parquet` |
| 3 | Correlator | phase 7 | `incidents.json` |
| 4 | Predictor | phase 8 | `risk.json` |
| 5 | Explainer | phase 9 | `report.md` |
| — | Orchestrator (LangGraph) | phase 10 | — |

## Assumptions (documented, not hidden)
- Log timestamps carry no timezone → read as **UTC**; the original string is kept in `ts_original`.
- HDFS_2k / Apache samples are sparse → 30-min / 60-min windows instead of the 1-min default (`configs/datasets.yaml`).
- Isolation Forest uses `contamination = 0.03` as a fixed prior (loglizer's HDFS setting), never tuned on test labels.
- Session split = seeded random 50/50 (HDFS_v1 is cut off mid-lifecycle; chronological gives F1 0.084 — DEFENSE #4).
- If a held-out half has no labelled anomalies, evaluation scores all sessions and says so.

## Results (real runs, laptop CPU; details `DEFENSE.md` #4–5, `reports/checkpoint_day1.md`)
| dataset | lines | parse failures | detection (held-out) | pipeline |
|---|---|---|---|---|
| HDFS_v1 | 11,175,629 | 0 | per block P 0.773 · R 0.765 · **F1 0.769** · FAR 0.67 % | ≈ 6.7 min |
| OpenStack | 207,820 | 0 | IF finds 0 of 4 labelled VMs (timing faults) | 12.5 s |
| Apache | 56,482 | 4,478 orphan lines (kept, counted) | no labels | 3.0 s |
| 2k samples | 2,000 each | 0 | no labels · grouping acc. 0.998 / 0.902 / 1.000 | < 1 s |

## Judge moment (phases 1–6)
`streamlit run app/streamlit_app.py` → pick **hdfs** → Overview shows 11.2M lines parsed with 0 failures, volume / error-rate / top-template charts and the baseline table. Anomalies shows flagged windows and blocks, each with value vs baseline and 3–5 real "Got exception while serving" lines. Evaluation shows the held-out per-block precision / recall / F1 next to the loglizer baselines. The Checkpoint tab is the Day 1 slide: how we explored, what we found, what signals risk. Then switch to **openstack_2k** and press **Run pipeline**: it re-parses live in well under a second and shows the real ms per stage.
