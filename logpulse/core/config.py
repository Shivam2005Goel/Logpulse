"""Configs (configs/*.yaml) and env (.env). One place to resolve dataset paths."""
import os
from functools import cache
from pathlib import Path

import yaml
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")


def data_dir() -> Path:
    d = Path(os.getenv("DATA_DIR", "./data"))
    return d if d.is_absolute() else ROOT / d


@cache
def _yaml(name: str) -> dict:
    return yaml.safe_load((ROOT / "configs" / name).read_text())


def datasets() -> dict:
    return _yaml("datasets.yaml")


def dataset(name: str) -> dict:
    """Dataset config with absolute paths. Raises KeyError for unknown names."""
    cfg = dict(datasets()[name])
    cfg["name"] = name
    cfg["files"] = [data_dir() / f for f in cfg["files"]]
    for key in ("templates_truth",):
        if key in cfg:
            cfg[key] = data_dir() / cfg[key]
    if "labels" in cfg:
        cfg["labels"] = {**cfg["labels"], "file": data_dir() / cfg["labels"]["file"]}
    return cfg


def available() -> list[str]:
    """Datasets whose log files exist on disk."""
    return [n for n in datasets() if all(p.exists() for p in dataset(n)["files"])]


def detection() -> dict:
    return _yaml("detection.yaml")


def correlation() -> dict:
    return _yaml("correlation.yaml")


def artifacts(name: str) -> Path:
    p = ROOT / "artifacts" / name
    p.mkdir(parents=True, exist_ok=True)
    return p
