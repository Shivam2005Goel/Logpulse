"""Agent 1 — Parser: raw HDFS log -> events DataFrame (UTC, Drain3 templates) -> per-window metrics."""
import re
from pathlib import Path

import pandas as pd
from drain3 import TemplateMiner
from drain3.masking import MaskingInstruction
from drain3.template_miner_config import TemplateMinerConfig

HDFS_RE = re.compile(r"^(\d{6}) (\d{6}) (\d+) (\w+) ([^:]+): (.*)$")
BLOCK_RE = re.compile(r"blk_-?\d+")
COLUMNS = ["timestamp", "component", "level", "pid", "block_id",
           "template_id", "template", "message", "raw_line", "parse_ok"]


def _miner() -> TemplateMiner:
    cfg = TemplateMinerConfig()
    cfg.profiling_enabled = False
    # Mask variable parts before clustering so e.g. two block ids don't split one template.
    cfg.masking_instructions = [
        MaskingInstruction(r"blk_-?\d+", "BLK"),
        MaskingInstruction(r"/?\d+\.\d+\.\d+\.\d+(:\d+)?", "IP"),
        MaskingInstruction(r"(?<![A-Za-z])-?\d+(?![A-Za-z])", "NUM"),
    ]
    return TemplateMiner(config=cfg)


def parse(path: str | Path) -> tuple[pd.DataFrame, int]:
    """Parse an HDFS log. Returns (events, n_failed). Failed lines are kept with parse_ok=False."""
    miner = _miner()
    rows = []
    with open(path, encoding="utf-8", errors="replace") as f:
        for raw in f:
            raw = raw.rstrip("\r\n")
            if not raw.strip():
                continue
            m = HDFS_RE.match(raw)
            if not m:
                rows.append({"timestamp": None, "component": None, "level": None, "pid": None,
                                 "block_id": None, "template_id": None, "template": None,
                                 "message": raw, "raw_line": raw, "parse_ok": False})
                continue
            date, time, pid, level, comp, msg = m.groups()
            r = miner.add_log_message(msg)
            blk = BLOCK_RE.search(msg)
            rows.append({
                "timestamp": date + time,
                "component": comp, "level": "WARN" if level.startswith("WARN") else level,
                "pid": int(pid), "block_id": blk.group(0) if blk else None,
                "template_id": int(r["cluster_id"]), "template": None,
                "message": msg, "raw_line": raw, "parse_ok": True})
    events = pd.DataFrame(rows, columns=COLUMNS)
    events["timestamp"] = pd.to_datetime(events["timestamp"], format="%y%m%d%H%M%S", utc=True)
    # Final templates: a cluster's template can generalise after its first line, so read them at the end.
    templates = {c.cluster_id: c.get_template() for c in miner.drain.clusters}
    events["template"] = events["template_id"].map(templates)
    events["template_id"] = events["template_id"].astype("Int64")
    events["pid"] = events["pid"].astype("Int64")
    return events, int((~events["parse_ok"]).sum())


def to_metrics(events: pd.DataFrame, freq: str = "30min") -> pd.DataFrame:
    """Per component x window: line_count, warn_count. Empty windows inside the span are 0."""
    ok = events[events["parse_ok"]]
    if ok.empty:
        return pd.DataFrame(columns=["component", "window_start", "line_count", "warn_count"])
    ok = ok.assign(is_warn=ok["level"].isin(["WARN", "ERROR", "FATAL"]).astype(int))
    start = ok["timestamp"].min().floor(freq)
    idx = pd.date_range(start, ok["timestamp"].max().floor(freq), freq=freq)
    out = []
    for comp, g in ok.groupby("component"):
        w = g.set_index("timestamp").resample(freq, origin=start)["is_warn"].agg(["count", "sum"])
        w = w.reindex(idx, fill_value=0)
        out.append(pd.DataFrame({"component": comp, "window_start": idx,
                                 "line_count": w["count"].astype(int).values,
                                 "warn_count": w["sum"].astype(int).values}))
    return pd.concat(out, ignore_index=True)


def grouping_accuracy(pred, truth) -> float:
    """Loghub parsing metric: share of lines whose predicted group equals their true group exactly."""
    df = pd.DataFrame({"p": list(pred), "t": list(truth)})
    t_sizes = df.groupby("t").size()
    correct = 0
    for _, g in df.groupby("p"):
        ts = g["t"].unique()
        if len(ts) == 1 and t_sizes[ts[0]] == len(g):
            correct += len(g)
    return correct / len(df) if len(df) else 0.0


if __name__ == "__main__":
    import sys
    ev, nf = parse(sys.argv[1] if len(sys.argv) > 1 else "data/raw/HDFS_2k.log")
    print(f"rows={len(ev)} failed={nf} templates={ev['template_id'].nunique()}")
