"""Agent 1 - Ingest/Parser: raw log lines -> unified DataFrame (SPEC.md section 3).

Each line is matched against the known format regexes (OpenStack, HDFS) and then a
generic fallback. Lines that match nothing are counted, never silently dropped.
"""
import hashlib
import re
from pathlib import Path

import pandas as pd

COLUMNS = ["timestamp", "dataset", "service", "component", "level", "pid", "event_id",
           "template", "message", "corr_key", "entity_id", "latency_ms", "http_status",
           "cpu_pct", "mem_pct", "raw_line"]

# nova-api.log.1.2017-05-16_13:53:08 2017-05-16 00:00:00.008 25746 INFO nova.x.y [req-... ] msg
OPENSTACK_RE = re.compile(
    r"^(?P<src>\S+?)\.log\S*\s+(?P<date>\d{4}-\d{2}-\d{2})\s+(?P<time>\d{2}:\d{2}:\d{2}\.\d+)\s+"
    r"(?P<pid>\d+)\s+(?P<level>[A-Z]+)\s+(?P<comp>\S+)\s+\[(?P<ctx>[^\]]*)\]\s*(?P<msg>.*)$")
# 081109 203615 148 INFO dfs.DataNode$PacketResponder: msg
HDFS_RE = re.compile(
    r"^(?P<date>\d{6})\s+(?P<time>\d{6})\s+(?P<pid>\d+)\s+(?P<level>[A-Z]+)\s+(?P<comp>[^:\s]+):\s*(?P<msg>.*)$")
# Fallback: "<ISO-ish timestamp> <LEVEL> <rest>"
GENERIC_RE = re.compile(
    r"^(?P<ts>\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?)\s+.*?\b(?P<level>DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL)\b\s*(?P<msg>.*)$")

REQ_RE = re.compile(r"req-[0-9a-zA-Z-]+")
INST_RE = re.compile(r"\[instance: ([0-9a-zA-Z-]+)\]")
BLK_RE = re.compile(r"blk_-?\d+")
IP_RE = re.compile(r"(\d{1,3}(?:\.\d{1,3}){3})")
LAT_RE = re.compile(r"time: (\d+\.\d+)")
STATUS_RE = re.compile(r"status: (\d{3})")

LEVEL_MAP = {"WARNING": "WARN", "CRITICAL": "ERROR", "FATAL": "ERROR"}


def _template(msg: str) -> str:
    """Cheap Drain-like template: mask ids, paths, numbers so similar lines share an event_id."""
    t = BLK_RE.sub("blk_<*>", msg)
    t = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>", t)
    t = re.sub(r"(/[\w.\-]+)+", "<path>", t)
    t = re.sub(r"\b[0-9a-f]{16,}\b", "<hex>", t)
    t = re.sub(r"\d+(\.\d+)?", "<*>", t)
    return t[:200]


def _row(dataset, ts, service, comp, level, pid, msg, raw, corr_key, entity_id):
    tmpl = _template(msg)
    lat = LAT_RE.search(msg)
    st = STATUS_RE.search(msg)
    return {
        "timestamp": ts, "dataset": dataset, "service": service, "component": comp,
        "level": LEVEL_MAP.get(level, level), "pid": int(pid) if pid else None,
        "event_id": "E" + hashlib.md5(tmpl.encode()).hexdigest()[:6], "template": tmpl,
        "message": msg, "corr_key": corr_key, "entity_id": entity_id,
        "latency_ms": float(lat.group(1)) * 1000 if lat else None,
        "http_status": int(st.group(1)) if st else None,
        "cpu_pct": None, "mem_pct": None,  # absent in Loghub HDFS/OpenStack -> kept null, never invented
        "raw_line": raw,
    }


def parse_line(line: str):
    line = line.rstrip("\n")
    if m := OPENSTACK_RE.match(line):
        msg, ctx = m["msg"], m["ctx"]
        req = REQ_RE.search(ctx)
        inst = INST_RE.search(msg)
        ts = pd.Timestamp(f"{m['date']} {m['time']}", tz="UTC")
        return _row("openstack", ts, m["src"], m["comp"], m["level"], m["pid"], msg, line,
                    req.group(0) if req else None, inst.group(1) if inst else None)
    if m := HDFS_RE.match(line):
        msg = m["msg"]
        blk = BLK_RE.search(msg)
        ip = IP_RE.search(msg)
        ts = pd.to_datetime(m["date"] + m["time"], format="%y%m%d%H%M%S", utc=True)
        return _row("hdfs", ts, m["comp"], m["comp"], m["level"], m["pid"], msg, line,
                    blk.group(0) if blk else None, ip.group(1) if ip else None)
    if m := GENERIC_RE.match(line):
        ts = pd.Timestamp(m["ts"].replace(",", "."), tz="UTC")
        return _row("generic", ts, "unknown", "unknown", m["level"], None, m["msg"], line, None, None)
    return None


def parse_file(path: str | Path) -> tuple[pd.DataFrame, dict]:
    """Returns (logs DataFrame sorted by time, parse stats)."""
    rows, failed = [], []
    with open(path, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            if not line.strip():
                continue
            r = parse_line(line)
            (rows.append(r) if r else failed.append(line.rstrip("\n")))
    df = pd.DataFrame(rows, columns=COLUMNS).sort_values("timestamp", kind="stable").reset_index(drop=True)
    stats = {"lines_total": len(rows) + len(failed), "lines_parsed": len(rows),
             "lines_failed": len(failed), "failed_examples": failed[:5]}
    return df, stats


def to_parquet(df: pd.DataFrame, name: str, out_dir="data/processed") -> Path:
    out = Path(out_dir) / f"{name}.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out, index=False)
    return out
