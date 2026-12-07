"""Phase 1 — setup: structure, configs, env, Makefile, download robustness, Ollama."""
import io
import re
import urllib.request

import pytest
import requests
from conftest import ROOT

from logpulse.core import config


def test_folder_structure():
    for p in ["logpulse/agents/parser.py", "logpulse/agents/detector.py", "logpulse/core/schemas.py",
              "logpulse/core/windows.py", "logpulse/core/evidence.py", "logpulse/core/timeutils.py",
              "logpulse/eval/metrics.py", "logpulse/eval/run_eval.py", "app/streamlit_app.py",
              "scripts/download_data.py", "configs/datasets.yaml", "configs/detection.yaml", "specs/README.md",
              "SPEC.md", "DEFENSE.md", "Makefile", ".env.example", "requirements.txt"]:
        assert (ROOT / p).exists(), p


def test_makefile_targets():
    text = (ROOT / "Makefile").read_text()
    for t in ["setup", "data", "pipeline", "eval", "dashboard", "lint", "test"]:
        assert re.search(rf"^{t}:", text, re.MULTILINE), t


def test_env_example_and_gitignore():
    env = (ROOT / ".env.example").read_text()
    for k in ["LLM_PROVIDER", "OLLAMA_HOST", "GROQ_API_KEY", "GEMINI_API_KEY", "DATA_DIR", "LLM_TIMEOUT_S"]:
        assert f"{k}=" in env
    gi = (ROOT / ".gitignore").read_text().split()
    for p in [".env", "data/raw/", "artifacts/"]:
        assert p in gi


def test_requirements_pinned():
    reqs = [ln for ln in (ROOT / "requirements.txt").read_text().splitlines() if ln and not ln.startswith("#")]
    assert reqs and all("==" in r for r in reqs)


def test_configs_load():
    ds = config.datasets()
    for name in ds:
        c = config.dataset(name)
        assert c["format"] in ("hdfs", "openstack", "apache") and c["files"] and c["window"]
    det = config.detection()
    assert det["window"]["z_threshold"] == 3.0 and 0 < det["session"]["contamination"] < 0.5


class _Resp(io.BytesIO):
    """Fake urlopen response: BytesIO is already a context manager."""

    def __init__(self, data: bytes, length: int):
        super().__init__(data)
        self.headers = {"Content-Length": str(length)}


def test_download_retries_then_succeeds(tmp_path, monkeypatch):
    import scripts.download_data as dl
    calls = {"n": 0}

    def fake(url, timeout):
        calls["n"] += 1
        if calls["n"] < 3:
            raise OSError("HTTP 500")
        return _Resp(b"hello", 5)

    monkeypatch.setattr(urllib.request, "urlopen", fake)
    monkeypatch.setattr(dl.time, "sleep", lambda s: None)
    dest = tmp_path / "f.log"
    dl.fetch("http://x", dest)
    assert dest.read_bytes() == b"hello" and calls["n"] == 3


def test_download_detects_truncation(tmp_path, monkeypatch):
    import scripts.download_data as dl

    monkeypatch.setattr(urllib.request, "urlopen", lambda url, timeout: _Resp(b"abc", 100))
    monkeypatch.setattr(dl.time, "sleep", lambda s: None)
    with pytest.raises(OSError, match="giving up"):
        dl.fetch("http://x", tmp_path / "f.log")
    assert not (tmp_path / "f.log").exists()


def test_ollama_answers():
    import os
    host = os.getenv("OLLAMA_HOST", "http://localhost:11434")
    try:
        requests.get(f"{host}/api/tags", timeout=2)
    except requests.RequestException:
        pytest.skip("Ollama not running (install deferred by user; needed from phase 9)")
    r = requests.post(f"{host}/api/generate", json={"model": "llama3.2", "prompt": "Reply with OK.", "stream": False},
                      timeout=60)
    assert r.ok and r.json().get("response")
