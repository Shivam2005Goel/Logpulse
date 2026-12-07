# Phase 1 — Setup

**Scope:** repo, venv, Makefile, env vars, folder structure, data download, Ollama.

- `make setup` → `.venv` + `pip install -r requirements.txt` + `pip install --no-deps drain3==0.9.11` (drain3 pins `cachetools==4.2.1`, which breaks Streamlit; it only uses `LRUCache`, fine on 5.x).
- `make data` → `scripts/download_data.py`: Loghub 2k samples → `data/samples/`; full HDFS_v1, OpenStack, Apache (Zenodo record 8196385) → `data/raw/<name>/`. Retries ×3 (Zenodo gives sporadic 500s), size check, skips what exists. Nothing under `data/` is committed.
- `make test` → `pytest -q` (fast tests); `make test-slow` adds the full HDFS_v1 F1 test.
- Env vars: `.env.example` → `.env` (`LLM_PROVIDER, OLLAMA_HOST, GROQ_API_KEY, GEMINI_API_KEY, DATA_DIR, LLM_TIMEOUT_S`), loaded with python-dotenv.
- Configs: `configs/datasets.yaml` (paths, format, window, session key, labels), `configs/detection.yaml` (thresholds, IF params, seed).
- Windows has no `make`: every target maps to a plain command (see README).

**Acceptance:** `make setup`, `make data`, `make test` run; Ollama answers a test prompt.
**Status:** Ollama install deferred by the user (2026-12-07) → `tests/test_setup.py::test_ollama_answers` skips until `OLLAMA_HOST` responds. Needed from phase 9.
