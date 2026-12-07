# Data model — artifacts in `artifacts/<dataset>/` (git-ignored)

| file | writer | content |
|---|---|---|
| `events.parquet` | Parser | one row per input line (see below) |
| `templates.parquet` | Parser | `template_id, template, count` |
| `profile.json` | Parser | `DatasetProfile` |
| `metrics.parquet` | Metrics | per `service × window`: `line_count, error_count, error_rate, timeout_count, restart_count, n_templates, p95_latency_ms` (null if no latency) |
| `baselines.parquet` | Metrics | per `service × metric`: `median, mad, p95, mean` |
| `anomalies.json` | Detector | `list[Anomaly]` |
| `session_scores.parquet` | Detector | per session: `session_id, first_seen, split, score, is_anomaly` (IF) |
| `eval.json` | Eval | `EvalResult` |
| `run_summary.json` | run | `RunSummary` (rows, ms per stage, counts) |

**events.parquet columns:** `timestamp` (UTC), `ts_original` (as written in the log), `service`, `component`, `level` (normalised: DEBUG/INFO/WARN/ERROR/FATAL), `pid`, `session_id`, `request_id`, `template_id`, `template`, `params` (list of masked values), `message`, `latency_ms`, `http_status`, `raw_line`, `parse_ok`, `source_file`.
Unparsed lines: `parse_ok=False`, `raw_line` kept, other fields null. Never dropped.

**Pydantic models** (`logpulse/core/schemas.py`): `DatasetProfile`, `Evidence`, `Anomaly`, `EvalResult`, `RunSummary`. Every JSON artifact is written through `model_dump_json`, so a schema break fails loudly.

**Anomaly:** `id, kind ∈ {window, session}, service, entity (session id or null), signal, window_start, window_end, value, baseline_median, baseline_sigma, z (window) | score (session), severity ∈ {low, med, high}, evidence: Evidence`. `Evidence` = `lines` (3–5 real raw lines, WARN+/ERROR first; fewer only if the window/session has fewer) + `line_count_in_scope`.
