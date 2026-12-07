# Phase 2 — Datasets, ingestion & exploration

| name | files | format | session key | labels |
|---|---|---|---|---|
| `hdfs_2k` | `data/samples/HDFS_2k.log` | hdfs | `block_id` | none (Loghub `_structured.csv` = template truth only) |
| `openstack_2k` | `data/samples/OpenStack_2k.log` | openstack | `instance_id` | none |
| `apache_2k` | `data/samples/Apache_2k.log` | apache | — | none |
| `hdfs` | `data/raw/HDFS_v1/HDFS.log` (11.2M lines) | hdfs | `block_id` | `preprocessed/anomaly_label.csv` (per block) |
| `openstack` | `data/raw/OpenStack/openstack_{normal1,normal2,abnormal}.log` | openstack | `instance_id` | `anomaly_labels.txt` (abnormal instance ids) |
| `apache` | `data/raw/Apache/Apache.log` | apache | — | none |

All defined in `configs/datasets.yaml`. Timestamps carry no timezone in any of these → **assumed UTC** (documented; one source per dataset, so an offset shifts all windows equally).

**Profile** (`artifacts/<ds>/profile.json`, printed by the pipeline): line count, parse failures, time range (UTC), duration, services + line counts, components, level counts, number of sessions, number of templates, top 10 templates. Computed with DuckDB over `events.parquet`, so it works on full HDFS without loading it into pandas.

**Acceptance:** profile printed and saved for HDFS and OpenStack (2k and full).

## Findings from the full data (2026-12-07)
- **OpenStack** (207,820 lines, 0 parse failures after handling traceback lines): 3 services (nova-compute 103,902 · nova-api 102,868 · nova-scheduler 866 parsed), 2017-05-14 19:39 → 05-17 12:02. `openstack_abnormal.log` covers 05-14 19:39–21:56, the normal logs 05-16/17. The 4 labelled instances all appear in the first half by time.
- **Apache** (56,482 lines): 4,478 orphan lines `script not found or unable to stat` with no header → counted as parse failures (8 %), kept in `events.parquet`. 2005-06-09 → 2006-02-28, ERROR 38,081 · INFO 13,755 · WARN 168.
- **HDFS_v1**: see `artifacts/hdfs/profile.json` (DEFENSE.md #4).
