# CLAUDE.md

## Mission & stakes

Bosch BGSW placement hackathon (Dec 7–8), with elimination rounds on **Day 1 and Day 2** and a **technical interview on Day 3**.
Judges are Bosch engineers. They score (1) end-to-end reliability, (2) engineering judgment and trade-offs, and (3) whether I really understand every part I built.

## Project overview

**LogPulse** (Predictive Incident Intelligence) is a multi-agent AI system that reads historical application and infrastructure logs, finds abnormal behaviour, connects related problems across services, predicts failures before they happen and recommends what to do. It is our entry for the Bosch LogPulse hackathon (2 days).

**Problem:** Modern systems write huge volumes of logs full of events, errors and performance signals. Engineers usually read them only *after* an outage, and it is hard to spot patterns or see how a problem in one service spreads to others. LogPulse reads the logs continuously and warns early: *what is going wrong, why, how sure we are, and what to do next.*

**This app is for an engineer or SRE reviewing a system's health.** It works on historical log files on a laptop. It never connects to live production systems.

The user can:

- Load a log dataset (organiser-provided, Loghub HDFS / OpenStack / Apache, MSDS / RCAEval, or our synthetic dataset)
- See a parsed overview: time range, services, log levels, top event templates, log volume and error rate over time
- See each service's health: **Healthy · Warning · Anomalous · At risk · Failed**
- See detected anomalies, each with evidence (time window, service, numbers, real log lines)
- See incidents: grouped anomalies, the likely root-cause service and an evidence graph
- See predictions: risk level and estimated time to failure
- Read a plain-English explanation and recommended actions ("why & what next")
- Ask questions in natural language ("Why is payment-service failing?")
- See evaluation results (precision / recall / F1, root-cause accuracy, lead time)

**Agents (minimum 5):**

| # | Agent | Input | Output |
| --- | --- | --- | --- |
| 1 | Parser Agent ("the reader") | Raw log files + metrics CSVs | `events.parquet`, `templates.parquet`, `metrics.parquet` |
| 2 | Anomaly Detection Agent ("the watchman") | Per-window counts, error rate, latency, CPU/memory | `anomalies.json` with evidence |
| 3 | Correlation / Root-Cause Agent ("the detective") | Anomalies + service dependency map | `incidents.json`, root-cause candidate, evidence graph |
| 4 | Prediction Agent ("the forecaster") | Metric and error-rate trends, incident history | `risk.json` (risk level, time to failure, confidence) |
| 5 | Explainer & Recommendation Agent ("the advisor") | Incident + prediction + evidence package | `report.md` (what, why, confidence, what next) |
| — | Orchestrator | User trigger | Runs agents 1–5 in order with shared state |
| — | Chat / Query Agent (stretch) | User question | Answer backed by DuckDB queries and log lines |

**Out of scope:** building a full monitoring platform, Dynatrace or Grafana integration, live integration with production systems, Kubernetes or multi-cluster setups, streaming ingestion (Kafka etc.), user accounts, and anything that affects other teams or shared infrastructure.

## Environment & constraints

- Problem statement: LogPulse (see above); paste any new organiser details into `SPEC.md`
- Team & roles: [SOLO / NAMES + OWNERSHIP]
- Machine: [Windows / GPU / RAM], Python 3.11
- Allowed APIs / models / rules: [PASTE RULES]

## Tech stack

- **Python 3.11**: the whole project
- **pandas + Parquet + DuckDB**: structured log storage and SQL queries on files
- **Drain3**: log template mining (parsing)
- **scikit-learn**: z-score baselines, Isolation Forest, PCA, Random Forest
- **Prophet / scikit-learn linear regression**: trend forecasting and time to failure
- **NetworkX + Plotly / pyvis**: correlation and root-cause evidence graph
- **LangGraph**: agent orchestration (shared state, nodes, edges)
- **Ollama** (`llama3.2` local) as the default LLM; **Groq** or **Google Gemini** free tier as an optional fallback (only if the rules allow it)
- **Streamlit**: dashboard UI
- **Docker + docker compose**: packaging (deliverable: "Web or Docker")
- **pytest + ruff**: tests and linting

We are on free plans and laptops. Do not add paid services, cloud infrastructure or new external services without asking.

## Datasets

| Dataset | Use | Notes |
| --- | --- | --- |
| Organiser-provided dataset | **Primary** if given | Keep the parser flexible for its format |
| Loghub **HDFS_v1** | Day 1 anomaly detection and scoring | 11.2M lines; labels are per block (`blk_...`), evaluate per block |
| Loghub **OpenStack** | Multi-service correlation story | 207,820 lines; only 4 abnormal VM instances |
| Loghub **Apache** | Parser generality demo | Error log, no labels, single service |
| **MSDS** or **RCAEval RE2** | Logs + CPU/memory + known root cause | MSDS logs/metrics are CEST, traces UTC |
| **Synthetic** (`data/synthetic/`) | Final demo | 4 services, CPU/memory/latency, one harmless spike, one injected failure, `ground_truth.json` |

Raw data lives in `data/raw/` and is never committed. Download it with `make data`.

## Key principles

- **Code detects, the LLM explains.** Parsing, detection, correlation and prediction are deterministic Python. The LLM only explains and recommends.
- **Evidence first.** Every anomaly, incident and prediction carries its time window, service, the numbers that changed (value vs baseline, z-score) and 3–5 real log lines. No alert without proof.
- **The data is the truth.** The LLM never invents numbers, times or services. It reads only from agent outputs and tool queries, and every claim it makes must point to evidence.
- **Small LLM inputs.** Send compact evidence packages, never raw log files. Never send secrets or sensitive log content to a cloud LLM.
- **Normal vs real.** The system must show that it ignores harmless spikes (seasonal or short bursts) and flags sustained or spreading anomalies.
- **One clock.** Convert every timestamp to UTC at parse time and keep the original in a separate column.
- **Clear agent boundaries.** Each agent has one job, a typed input and output (Pydantic models) and writes its own artifact in `artifacts/<dataset>/`. Hand-offs are visible in the UI.
- **Laptop-scale and offline-first.** Runs on a laptop with no internet using Ollama. Large datasets are sampled or processed in chunks.
- **Reproducible.** Fixed random seeds, versioned configs in `configs/`, and a ground-truth file for every validation scenario.
- **Demo never crashes.** Every LLM/model call has a timeout, error handling and a deterministic fallback (e.g. a template-based explanation with no LLM). Pre-computed artifacts can be loaded if the LLM or network fails. Keep a recorded backup demo.
- **Real numbers only.** Log latency (ms) and evaluation metrics on real or held-out inputs. Never hardcode or fake metrics.

## Project structure

```text
logpulse/
  agents/        parser.py, detector.py, correlator.py, predictor.py, explainer.py, chat.py
  orchestrator/  graph.py (LangGraph), state.py
  core/          schemas.py (Pydantic), windows.py, evidence.py, timeutils.py
  eval/          metrics.py (P/R/F1, AC@k, lead time), run_eval.py
  llm/           client.py (Ollama / Groq / Gemini, with timeout + fallback), prompts/
app/             streamlit_app.py, pages/
data/            raw/ (git-ignored), samples/ (Loghub 2k), synthetic/
scripts/         download_data.py, make_synthetic.py
configs/         datasets.yaml, detection.yaml, runbook.yaml
artifacts/       per-dataset pipeline outputs (git-ignored)
specs/           feature specs (source of truth)
tests/
SPEC.md          kickoff answers + "Judge moment"
DEFENSE.md       interview-prep log
```

## Commands

```bash
make setup                       # Create venv and install requirements
make data                        # Download Loghub HDFS_v1, OpenStack, Apache (+ 2k samples)
make synth                       # Generate the synthetic multi-service dataset with an injected failure
make pipeline DATASET=hdfs       # Run all agents end to end (hdfs | openstack | apache | msds | rcaeval | synthetic | bosch)
make eval DATASET=hdfs           # Precision / recall / F1, AC@1, lead time, false alarms
make dashboard                   # Streamlit dashboard (localhost:8501)
make lint                        # ruff
make test                        # pytest
docker compose up --build        # Run the full app in Docker (localhost:8501)
ollama pull llama3.2             # Download the local LLM
```

**Windows without `make`:** each target maps to `python scripts/download_data.py`, `python scripts/make_synthetic.py`, `python -m logpulse.run --dataset <name>`, `python -m logpulse.eval --dataset <name>`, `streamlit run app/streamlit_app.py`, `ruff check .` and `pytest -q`.

Env vars: copy `.env.example` to `.env` (`LLM_PROVIDER`, `OLLAMA_HOST`, `GROQ_API_KEY`, `GEMINI_API_KEY`, `DATA_DIR`, `LLM_TIMEOUT_S`).

## Build plan

Build features in the order below. Each phase must meet its acceptance criteria before the next one starts, and each needs a spec in `specs/` before work begins. Phases 1–11 form the core product; phases 12–14 are stretch goals.

**Exception for eliminations:** reach **Checkpoint 1** (a thin end-to-end slice through phases 2–5 on the HDFS 2k sample) before polishing any single phase. Then improve phase by phase.

| # | Phase | Day | Scope | Acceptance criteria |
| --- | --- | --- | --- | --- |
| 1 | Setup | 1 | Repo, venv, Makefile, env vars, Ollama, folder structure, data download | `make setup`, `make data` and `make test` run; Ollama answers a test prompt |
| 2 | Ingestion & exploration | 1 | Load each dataset; profile time range, services, levels, line counts | Dataset profile printed and saved for HDFS and OpenStack |
| 3 | Parser Agent | 1 | Regex per format, masking (IPs, IDs, numbers), Drain3 templates, UTC timestamps, Parquet output | `events.parquet` with timestamp, service, level, template_id, template, params; works on HDFS, OpenStack and Apache |
| 4 | Key events & metrics | 1 | Time windows (1 min default), log volume, error rate, top templates, restarts/timeouts, latency and CPU/memory if available | Baseline metrics table and 3 charts per dataset |
| 5 | Anomaly Detection Agent | 1 | Rolling z-score thresholds + Isolation Forest; evidence builder | `anomalies.json` with evidence; HDFS per-block F1 reported (target ≥ 0.75) |
| 6 | Day 1 checkpoint | 1 | Summary of findings, top anomalies, affected services, early-signal examples | Checkpoint slide and notebook answer: how we explored, what we found, what signals risk |
| 7 | Correlation Agent | 2 | Group anomalies within ±5 min, order by first occurrence, service dependency graph, root-cause ranking | `incidents.json`; correct root cause ranked #1 (AC@1) on synthetic and one MSDS/RCAEval case |
| 8 | Prediction Agent | 2 | Trend fit to threshold (linear / Prophet), risk score, time to failure, confidence | Warning raised before the known failure; lead time reported |
| 9 | Explainer Agent | 2 | Evidence package → LLM prompt → What / Why / Confidence / What next; runbook rules in `configs/runbook.yaml`; template fallback without LLM | Every claim in `report.md` cites evidence; no invented numbers; works with the LLM switched off |
| 10 | Orchestrator | 2 | LangGraph graph running agents 1–5 with shared state and per-agent logs | `make pipeline` runs end to end; agent hand-offs visible |
| 11 | Dashboard & packaging | 2 | Streamlit pages: Overview, Anomalies, Incidents & Root cause, Prediction, Report; Dockerfile | `docker compose up` shows the full flow on the synthetic dataset |
| 12 | Evaluation | 2 | `make eval` for P/R/F1, AC@1/AC@3, lead time, false alarms per hour, normal-spike test | Results table generated for the presentation |
| 13 | Chat Agent (stretch) | 2 | Natural-language questions answered with DuckDB tools and log lines | 5 demo questions answered correctly with evidence |
| 14 | Evidence graph & health view (stretch) | 2 | Interactive root-cause graph, service health tiles (green / yellow / red) | Graph and tiles render for every incident |
| 15 | Demo & presentation | 2 | 5-minute pitch, architecture diagram, demo script, 60-second backup video, pre-computed artifacts | Demo rehearsed twice within 5 minutes |

## Elimination checkpoints

- **Checkpoint 1 (Day 1 midday, survival):** ugly UI is fine. HDFS 2k sample → parse → z-score anomalies → evidence shown in a basic Streamlit page. Freeze a working commit before adding anything else.
- **Checkpoint 2 (Day 1 elimination):** phases 1–6 done. Core pipeline solid, 1–2 edge cases handled gracefully (malformed lines, empty windows), latency and precision/recall/F1 shown in the UI.
- **Checkpoint 3 (Day 2 elimination):** phases 7–12 done, plus 15. Clean demo UI, Docker, results table, architecture diagram in the README, 60-second backup video recorded.

## Deliverables

- Working prototype (Streamlit web app, runnable with Docker)
- Multi-agent implementation (5 agents + orchestrator)
- Dashboard showing events, anomalies, predictions and risks
- Prediction results with explanation (why & what next)
- Short presentation (5 minutes or less) with architecture diagram and results table

## Evaluation

| Stage | Metric | Dataset |
| --- | --- | --- |
| Anomaly detection | Precision, recall, F1, false alarm rate | HDFS (per block), BGL optional |
| Parsing (optional) | Grouping accuracy | Loghub 2k samples |
| Root cause | AC@1, AC@3, Avg@5 | Synthetic, MSDS / RCAEval |
| Prediction | Lead time, time-to-failure MAE, early detection rate, false alarms per hour | Synthetic, MSDS / RCAEval |
| Explanation | Grounded, correct, actionable; normal spike ignored | Manual checklist |
| System | Processing time, end-to-end latency (ms) | All |

Baseline to beat on HDFS (loglizer): Isolation Forest F1 ≈ 0.80, PCA F1 ≈ 0.77.

## Specs

Feature specs live in [`specs/`](specs/README.md) and are the source of truth for behaviour: `datasets.md`, `data-model.md`, `parsing.md`, `anomaly-detection.md`, `correlation.md`, `prediction.md`, `agents-and-prompts.md`, `dashboard.md`, `evaluation.md` and `demo-script.md`. Read the relevant spec before building a feature, and update it when a decision changes. `SPEC.md` holds the kickoff answers and the "Judge moment".

## Kickoff & session rules

1. When I paste the problem statement or new rules, write no code. Ask up to 5 sharp clarifying questions (inputs, outputs, metric, constraints, out of scope), each with a suggested default I can confirm or override.
2. Save the answers in `SPEC.md`, including one line: **"Judge moment"** = what the judge sees working live that proves reliability.
3. Check all later work against `SPEC.md` and tell me if something drifts from it.
4. At the start of every new session, read `SPEC.md` and `DEFENSE.md` before making changes.

## Working rules

- **Plan before editing.** For any new feature or architecture change, give a plan of at most 5 lines (files to touch, approach, biggest risk) and wait for my "go".
- **Protect my Claude Pro limits.** Make minimal, targeted edits. Never refactor untouched files, never rewrite a module when a 10-line patch works, and avoid long exploratory loops.
- **Two-strike rule.** If a library, model or API fails twice, stop debugging it and propose the simplest reliable fallback (smaller model, heuristic or local mock).
- Keep changes small and explain what changed.
- Ask before adding dependencies, changing the LLM provider, or changing detection thresholds and agent prompts.
- Never send raw logs or secrets to a cloud LLM; send evidence packages only.
- Test every agent on the Loghub 2k samples first, then on the full dataset.
- Run the full pipeline on the synthetic dataset and check `ground_truth.json` before saying a detection, correlation or prediction task is done.
- Make sure `make lint`, `make test` and `make pipeline DATASET=synthetic` pass before saying a task is done.
- Pin dependencies in `requirements.txt`. Secrets only in `.env`.
- Commit to `main` after every working milestone; use feature branches for risky additions.
- Never commit raw datasets, artifacts, `.env` or API keys.
- Stay within scope: no Kubernetes, Grafana, Dynatrace, Kafka or live systems.

## Teach as we build

- After every code change, give 3 plain-English bullets: (1) what changed, (2) why this approach, (3) how data flows through it. For tiny fixes, one line is enough.
- Flag any non-obvious library, pattern or trade-off in one sentence so I can explain it to the judges.
- Wait for my confirmation before moving to the next major component.

## Interview prep (`DEFENSE.md`)

After every major architectural decision or completed milestone, add up to 5 bullets to `DEFENSE.md`:

- What we built and how data flows
- Why this model or approach over the obvious alternative
- One real trade-off or failure mode, and how we mitigated it
- One hard question a Bosch senior engineer would ask about this part, with a 2-sentence answer

Keep it updated as we build, not at the end.

## Demo & pitch

- Live demo on real input, with the recorded backup ready.
- Use short, plain sentences and define any jargon.
- Pitch (5 minutes or less): problem (30 s) → architecture (45 s) → live demo (2.5 min) → results (45 s) → next steps (30 s).
