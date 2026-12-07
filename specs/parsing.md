# Phase 3 — Parser Agent

**Per-format regex** (`logpulse/agents/parser.py::FORMATS`):
- `hdfs`: `081109 203615 148 INFO dfs.DataNode$PacketResponder: <msg>` → service = component.
- `openstack`: `nova-api.log.1.2017-05-16_13:53:08 2017-05-16 00:00:00.008 25746 INFO nova.osapi_compute.wsgi.server [req-… …] <msg>` → service = file prefix (`nova-api`), component = logger. Extracts `request_id`, `instance_id` (session), `latency_ms` (`time: s` × 1000), `http_status`.
- `apache`: `[Sun Dec 04 04:47:44 2005] [notice] <msg>` → service = `apache`.

**Masking** before template mining (one combined regex, values kept in `params`): `blk_-?\d+`, IPv4(:port), UUIDs/`req-<uuid>`, hex ids, paths with digits, numbers → `<*>`.
**Drain3** (depth 6, sim_th 0.5 — swept on the 2k samples; default 4/0.4 gave OpenStack GA 0.298) runs on the masked message. Cache: identical masked messages map to the same cluster, so Drain3 runs once per *distinct* masked message — this is what makes 11M HDFS lines feasible on a laptop.
**Chunked:** lines are streamed and written to Parquet in batches (default 500k) — memory stays flat. Final `template` text is joined in with DuckDB at the end (a Drain3 template can generalise after earlier lines were written).
**Levels:** `WARNING→WARN`, `notice/info→INFO`, `error/err→ERROR`, `crit/critical/fatal/emerg/alert→FATAL`.

**Acceptance:** `events.parquet` with timestamp, service, level, template_id, template, params on HDFS, OpenStack and Apache.
**Quality check:** Loghub grouping accuracy vs `*_2k.log_structured.csv` `EventId` (reported, tested).
