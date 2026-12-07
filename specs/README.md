# specs/ — feature specs (source of truth)

Read the relevant spec before building a feature; update it when a decision changes. `SPEC.md` (root) holds kickoff answers and the Judge moment.

| Spec | Phase | Status |
|---|---|---|
| [setup.md](setup.md) | 1 Setup | done (Ollama check deferred by user) |
| [datasets.md](datasets.md) | 2 Ingestion & exploration | done |
| [data-model.md](data-model.md) | 3–5 artifacts & schemas | done |
| [parsing.md](parsing.md) | 3 Parser Agent | done |
| [metrics.md](metrics.md) | 4 Key events & metrics | done |
| [anomaly-detection.md](anomaly-detection.md) | 5 Anomaly Detection Agent | done |
| [evaluation.md](evaluation.md) | 5 (detection part) / 12 | detection part done |
| [checkpoint.md](checkpoint.md) | 6 Day 1 checkpoint | done |
| [correlation.md](correlation.md) | 7 Correlation Agent (Neo4j + NetworkX fallback) | done on NetworkX; Neo4j parity test pending |
| prediction.md, agents-and-prompts.md, dashboard.md, demo-script.md | 7–15 | todo |
