# Phase 5 — Anomaly Detection Agent

Two deterministic detectors; thresholds in `configs/detection.yaml` (ask before changing).

**1. Window detector — rolling robust z-score** (every dataset)
- Signals: `line_count`, `error_count`, `p95_latency_ms` (if present).
- Baseline = median & MAD of the **previous 12 windows** (causal; global baseline if < 4 prior) — CP1 values, unchanged. σ = max(1.4826·MAD, σ_floor=1). Alert if z ≥ 3 (upward only). Severity: z ≥ 6 high, ≥ 4 med, else low.
- Evidence: 3–5 real lines from that service + window, WARN+/ERROR first (DuckDB query; no full scan per alert).

**2. Session detector — Isolation Forest** (datasets with a session key: HDFS `block_id`, OpenStack `instance_id`)
- Features: session × template count matrix (the standard loglizer "event count matrix").
- Split: **seeded random 50/50 split of sessions** (`split: random`; labels never used for training); `chronological` is available. Why not chronological on HDFS_v1: the trace is cut off mid-lifecycle, so blocks first seen late lack their final `NameSystem.delete` step (98 % of early blocks have it, 14 % in decile 8). A chronological split puts every truncated block in test and the forest flags truncation, not faults: held-out F1 **0.084** (flag rate 37 % in test vs 3 % in train). The random split gives train and test the same mix: F1 **0.796**. Labels are per block, not per time, so this is the standard Loghub protocol.
- `IsolationForest(n_estimators=100, max_samples=0.9999, contamination=0.03, random_state=42)` — loglizer's HDFS setting. Contamination is a fixed prior, not tuned on test labels.
- Flagged sessions → `session_scores.parquet` (all) + `anomalies.json` (top `max_session_alerts` by score, each with 3–5 evidence lines from that session).

**Acceptance:** `anomalies.json` with evidence; HDFS per-block F1 on the held-out half reported (target ≥ 0.75; loglizer IF ≈ 0.80, PCA ≈ 0.77).
**Out of phase 5:** harmless-spike filter / health states (phase 14), correlation (7).
