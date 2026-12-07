"""Typed agent outputs (Pydantic). Every JSON artifact is written through these models."""
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field


class DatasetProfile(BaseModel):
    dataset: str
    files: list[str]
    lines: int
    parse_failures: int
    start: datetime | None
    end: datetime | None
    duration_hours: float | None
    services: dict[str, int]
    components: int
    levels: dict[str, int]
    sessions: int
    templates: int
    top_templates: list[dict]


class Evidence(BaseModel):
    lines: list[str] = Field(max_length=5)
    line_count_in_scope: int


class Anomaly(BaseModel):
    id: str
    kind: Literal["window", "session"]
    service: str
    entity: str | None = None
    signal: str
    window_start: datetime
    window_end: datetime
    value: float
    baseline_median: float | None = None
    baseline_sigma: float | None = None
    z: float | None = None
    score: float | None = None
    severity: Literal["low", "med", "high"]
    evidence: Evidence


class TimelineItem(BaseModel):
    anomaly_id: str
    service: str
    signal: str
    window_start: datetime
    severity: Literal["low", "med", "high"]
    evidence: list[str] = Field(max_length=5)


class Incident(BaseModel):
    id: str
    anomaly_ids: list[str]
    services: list[str]
    entities: list[str]
    start: datetime
    end: datetime
    root_cause_service: str
    root_anomaly_id: str
    timeline: list[TimelineItem]
    severity: Literal["low", "med", "high"]
    backend: Literal["neo4j", "networkx"]


class EvalResult(BaseModel):
    dataset: str
    unit: str
    split: str
    precision: float
    recall: float
    f1: float
    false_alarm_rate: float
    tp: int
    fp: int
    fn: int
    tn: int
    n_test: int
    labelled_anomalies_test: int


class RunSummary(BaseModel):
    dataset: str
    rows: int
    parse_failures: int
    templates: int
    windows: int
    window: str
    anomalies_window: int
    anomalies_session_flagged: int
    anomalies_in_json: int
    grouping_accuracy: float | None = None
    eval: EvalResult | None = None
    incidents: int | None = None
    graph_backend: str | None = None
    ms: dict[str, float]
