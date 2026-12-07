# Windows without make: see README "Commands" for the plain equivalents.
PY ?= python
DATASET ?= hdfs_2k
VENV_PY = .venv/bin/python
ifeq ($(OS),Windows_NT)
  VENV_PY = .venv/Scripts/python
endif

.PHONY: setup data pipeline eval dashboard lint test test-slow

setup:
	$(PY) -m venv .venv
	$(VENV_PY) -m pip install -r requirements.txt
	$(VENV_PY) -m pip install --no-deps drain3==0.9.11
	@[ -f .env ] || cp .env.example .env

data:
	$(PY) scripts/download_data.py

pipeline:
	$(PY) -m logpulse.run --dataset $(DATASET)

eval:
	$(PY) -m logpulse.eval --dataset $(DATASET)

dashboard:
	$(PY) -m streamlit run app/streamlit_app.py

lint:
	$(PY) -m ruff check .

test:
	$(PY) -m pytest -q

test-slow:
	$(PY) -m pytest -q -m slow
