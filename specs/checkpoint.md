# Phase 6 — Day 1 checkpoint

**Deliverables** (no new dependencies, decided 2026-12-07):
- `python -m logpulse.eval.findings` → `artifacts/findings.json` + `reports/checkpoint_day1.md` (the "notebook answer"; every number computed from artifacts, nothing typed by hand).
- Dashboard **Checkpoint** tab = the live slide: how we explored · what we found · what signals risk.

**Content**
1. *How we explored:* per dataset — lines, span, services, levels, templates, parse failures, grouping accuracy, ms per stage.
2. *What we found:* top window anomalies (highest z) and top sessions (highest IF score), each with one evidence line; affected services (alert counts); detection results (P/R/F1 vs loglizer baselines).
3. *What signals risk:*
   - **Risk templates (HDFS, uses labels for analysis only):** templates whose presence rate in labelled-anomalous blocks is far above normal blocks (lift, min support 1 % of anomalous blocks).
   - **Early signal (HDFS):** in anomalous blocks, time between the first risk-template line and the block's last line (median / p90 lead time).
   - **Precursors (window alerts):** share of high-severity window alerts preceded by a lower alert on the same service within 5 windows, with examples.
   - **OpenStack:** spawn time (`Took <x> seconds to spawn the instance`) of the 4 labelled instances vs all others — the faults show up as timing, which template counts miss.

**Acceptance:** report + tab generated from real artifacts for hdfs, openstack, apache (2k samples used when full data is absent); tests pass on the 2k samples.
