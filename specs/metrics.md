# Phase 4 — Key events & metrics

Computed with DuckDB over `events.parquet` (out-of-core; works on full HDFS).
- **Window:** 1 min default (`configs/datasets.yaml: window`). Override: `hdfs_2k` and `apache_2k` use 30 min, `apache` 60 min — those samples are sparse, so 1-min windows would be almost all empty.
- **Per service × window:** `line_count`, `error_count` (WARN or worse), `error_rate`, `timeout_count` (`timeout|timed out`), `restart_count` (`restart|starting|shutdown|terminat`), `n_templates`, `p95_latency_ms` (OpenStack wsgi `time:`; null elsewhere). CPU/memory: not present in these datasets (columns appear only for datasets that have them — synthetic in CP3).
- **Empty windows** inside each service's span are filled with zeros (a silent service is a signal, not a gap).
- **Baselines** (`baselines.parquet`): per service × metric: median, MAD, mean, p95.
- **Top templates:** `templates.parquet` sorted by count.

**Acceptance:** baseline metrics table + 3 charts per dataset → dashboard Overview tab: (1) lines per service over time, (2) error rate over time, (3) top-10 templates bar (+ p95 latency chart when latency exists).
