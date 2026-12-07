# LogPulse — Predictive Incident Intelligence

Multi-agent system that reads historical logs, detects anomalies, correlates events across services, predicts failures and recommends actions, with evidence. Bosch BGSW hackathon entry.

**Status:** phases 1–6 done — setup, ingestion & profiling, Parser Agent, metrics, Anomaly Detection Agent, Day 1 checkpoint (`reports/checkpoint_day1.md`). Full HDFS_v1 held-out per-block F1 **0.769**. Phases 7–15 next. See `specs/README.md`.

```text
raw logs ──► Parser Agent ──► events.parquet / templates.parquet / profile.json
             (regex per format, masking, Drain3, UTC)
                    │
                    ▼
             Metrics (DuckDB) ──► metrics.parquet / baselines.parquet
                    │
                    ▼
             Anomaly Detector ──► anomalies.json (evidence: window, service, value vs baseline, 3–5 real lines)
             (rolling robust z-score per service window + Isolation Forest per session)   session_scores.parquet
                    │
                    ▼
             Eval ──► eval.json (P/R/F1 on held-out sessions)      Dashboard: app/streamlit_app.py
```

## Setup

```bash
make setup        # venv + requirements + drain3 (--no-deps, see requirements.txt) + .env from .env.example
make data         # Loghub 2k samples -> data/samples/, full HDFS_v1 / OpenStack / Apache -> data/raw/
make pipeline DATASET=hdfs_2k
python -m logpulse.eval.findings   # Day 1 checkpoint report from artifacts
make dashboard    # http://localhost:8501
make lint; make test          # fast suite; `make test-slow` adds full-dataset checks (minutes)
```

**Windows without `make`:**

```powershell
python -m venv .venv; .venv\Scripts\activate
pip install -r requirements.txt; pip install --no-deps drain3==0.9.11; copy .env.example .env
python scripts/download_data.py
python -m logpulse.run --dataset hdfs_2k        # hdfs_2k | openstack_2k | apache_2k | hdfs | openstack | apache
python -m logpulse.eval --dataset hdfs
streamlit run app/streamlit_app.py
ruff check .; pytest -q; pytest -q -m slow
```

Datasets, thresholds and windows live in `configs/`. Data and artifacts are never committed.

## Layout

```text
logpulse/agents/   parser.py (Agent 1), detector.py (Agent 2)
logpulse/core/     config.py, schemas.py (Pydantic), timeutils.py, windows.py (metrics), evidence.py
logpulse/eval/     metrics.py (P/R/F1, grouping accuracy), run_eval.py (python -m logpulse.eval)
logpulse/run.py    pipeline entry point (python -m logpulse.run)
app/               Streamlit dashboard
scripts/           download_data.py
configs/           datasets.yaml, detection.yaml
specs/             feature specs (source of truth)
tests/             pytest (fast + `slow` full-dataset tests)
```
