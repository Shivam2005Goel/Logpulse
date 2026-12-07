# DEFENSE — interview prep log

One entry per major decision/milestone: what & data flow · why over the alternative · one trade-off/failure mode · one hard question + 2-sentence answer.

## #1 Parser — regex + Drain3 templates (CP1)
- **What / flow:** `HDFS_2k.log` → regex splits date, time, pid, level, component, message → timestamps to UTC, `block_id` extracted → Drain3 clusters messages into templates → `events.parquet`; then 30-min windows per component → `metrics.parquet` (empty windows = 0).
- **Why Drain3 over Loghub's ready-made `_structured.csv`:** the full HDFS_v1 and organiser logs come with no templates, so we must mine them ourselves. We use the CSV only to *score* Drain3: grouping accuracy **0.998** on HDFS_2k (16 clusters vs 14 true templates).
- **Trade-off:** Drain3 0.9.11 pins `cachetools==4.2.1`, which breaks Streamlit; we install it `--no-deps` on cachetools 5.5 (it only uses `LRUCache`). Malformed lines are kept with `parse_ok=False` and counted, never dropped silently.
- **Hard question:** *"HDFS logs have no timezone — how do you know it's UTC?"* We don't; it's a documented assumption in SPEC.md. Because all data comes from one cluster, a fixed offset shifts every window equally and doesn't change which windows are anomalous.

## #2 Detector — causal rolling robust z-score (CP1)
- **What / flow:** for each component and signal (`line_count`, `warn_count`): baseline = median and MAD of the **previous 12 windows only** (global baseline if fewer than 4) → z = (value − median) / max(1.4826·MAD, 1) → alert if z ≥ 3, with 3–5 real evidence lines (WARN first) → `anomalies.json`.
- **Why median/MAD over mean/std:** one burst inflates the std and hides itself; median/MAD ignore outliers. Causal = no future data in the baseline, so it behaves the same in a live stream (tested).
- **Trade-off / failure mode:** the 2k sample is unevenly sampled in time, so 50 of 61 alerts are volume bursts, not failures. We label every alert with its signal and don't call them incidents; a harmless-spike filter + Isolation Forest come in CP2. The σ floor of 1 stops a flat-zero baseline from turning a single WARN into an infinite z, which costs some sensitivity: WARN coverage is **73.8%**, and windows with 1–2 WARNs are missed.
- **Hard question:** *"Isn't warn_count just detecting `level == WARN`?"* On HDFS_2k, largely yes, and we say so; there are no labels, so we report coverage, not precision/recall. CP2 evaluates per block against HDFS_v1 labels, where many anomalies have no WARN line. That's where template-count features and Isolation Forest have to prove themselves against the F1 ≈ 0.80 baseline.
