"""Agent 1 — Parser ("the reader"): raw log files -> events.parquet + templates.parquet + profile.

Per-format regex -> mask variable parts -> Drain3 template per distinct masked message -> UTC timestamps.
Streams lines and writes Parquet in chunks, so memory stays flat on 11M-line HDFS.
"""
import re
from collections import Counter
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from drain3 import TemplateMiner
from drain3.template_miner_config import TemplateMinerConfig

from logpulse.core.schemas import DatasetProfile
from logpulse.core.timeutils import to_utc

# --- per-format line regexes ------------------------------------------------------------------
FORMATS = {
    "hdfs": re.compile(r"^(?P<date>\d{6}) (?P<time>\d{6}) (?P<pid>\d+) (?P<level>\w+) (?P<component>[^:]+): (?P<msg>.*)$"),
    "openstack": re.compile(r"^(?P<file>\S+) (?P<date>\d{4}-\d{2}-\d{2}) (?P<time>\d{2}:\d{2}:\d{2}\.\d+) (?P<pid>\d+) "
                            r"(?P<level>\w+) (?P<component>\S+)(?: \[(?P<ctx>[^\]]*)\])?(?:\s+(?P<msg>.*))?$"),
    "apache": re.compile(r"^\[(?P<ts>[^\]]+)\] \[(?P<level>\w+)\] (?P<msg>.*)$"),
}
LEVELS = {"WARNING": "WARN", "NOTICE": "INFO", "ERR": "ERROR", "CRIT": "FATAL", "CRITICAL": "FATAL",
          "EMERG": "FATAL", "ALERT": "FATAL", "SEVERE": "ERROR"}
ERROR_LEVELS = ("WARN", "ERROR", "FATAL")

# Masking: one alternation, all groups non-capturing so findall() returns whole matches (= params).
MASK_RE = re.compile(
    r"req-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
    r"|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
    r"|blk_-?\d+"
    r"|/?\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?"
    r"|\b[0-9a-f]{32}\b"
    r"|0x[0-9a-fA-F]+"
    r"|(?<![A-Za-z_])-?\d+(?:\.\d+)?(?![A-Za-z_])"
)
BLOCK_RE = re.compile(r"blk_-?\d+")
INSTANCE_RE = re.compile(r"\[instance: ([0-9a-f-]{36})\]")
REQ_RE = re.compile(r"req-[0-9a-f-]{36}")
LATENCY_RE = re.compile(r"\btime: (\d+(?:\.\d+)?)")
STATUS_RE = re.compile(r"\bstatus: (\d{3})\b")

SCHEMA = pa.schema([
    ("line_no", pa.int64()), ("timestamp", pa.timestamp("us", tz="UTC")), ("ts_original", pa.string()),
    ("service", pa.string()), ("component", pa.string()), ("level", pa.string()), ("pid", pa.int64()),
    ("session_id", pa.string()), ("request_id", pa.string()), ("template_id", pa.int64()),
    ("params", pa.list_(pa.string())), ("message", pa.string()), ("latency_ms", pa.float64()),
    ("http_status", pa.int64()), ("raw_line", pa.string()), ("parse_ok", pa.bool_()), ("source_file", pa.string()),
])
FIELDS = [f.name for f in SCHEMA if f.name != "timestamp"]


def _norm_level(level: str) -> str:
    u = level.upper()
    return LEVELS.get(u, u)


def _fields(fmt: str, m: re.Match) -> tuple:
    """-> (ts_original, service, component, level, pid, session_id, request_id, msg, latency_ms, http_status)"""
    g = m.groupdict()
    msg = g["msg"] or ""  # OpenStack traceback separators: "ERROR <logger>" with no message
    if fmt == "hdfs":
        blk = BLOCK_RE.search(msg)
        return (f"{g['date']} {g['time']}", g["component"], g["component"], _norm_level(g["level"]), int(g["pid"]),
                blk.group(0) if blk else None, None, msg, None, None)
    if fmt == "openstack":
        inst, req = INSTANCE_RE.search(msg), REQ_RE.search(g["ctx"] or "")  # traceback lines have no [ctx]
        lat, st = LATENCY_RE.search(msg), STATUS_RE.search(msg)
        return (f"{g['date']} {g['time']}", g["file"].split(".log")[0], g["component"], _norm_level(g["level"]),
                int(g["pid"]), inst.group(1) if inst else None, req.group(0) if req else None, msg,
                float(lat.group(1)) * 1000 if lat else None, int(st.group(1)) if st else None)
    # apache: single service, no pid / sessions
    return (g["ts"], "apache", "apache", _norm_level(g["level"]), None, None, None, msg, None, None)


def _miner() -> TemplateMiner:
    cfg = TemplateMinerConfig()
    cfg.profiling_enabled = False  # we mask ourselves (MASK_RE) so params are kept; Drain3 masking stays off
    # Swept on the Loghub 2k samples (as the Loghub benchmark does): one setting for all formats gives
    # grouping accuracy HDFS 0.998 / OpenStack 0.902 / Apache 1.000 (default 0.4/4: OpenStack 0.298).
    cfg.drain_depth, cfg.drain_sim_th = 6, 0.5
    return TemplateMiner(config=cfg)


def parse_to_parquet(files: list[Path], fmt: str, out_dir: Path, chunk_size: int = 500_000) -> dict:
    """Parse files -> out_dir/events.parquet + templates.parquet. Returns {'rows', 'parse_failures', 'templates'}."""
    rx, miner, cache, counts = FORMATS[fmt], _miner(), {}, Counter()
    out_dir.mkdir(parents=True, exist_ok=True)
    tmp = out_dir / "events.tmp.parquet"
    cols = {k: [] for k in FIELDS}
    line_no = n_failed = 0

    def flush(writer):
        ts = to_utc(cols["ts_original"], fmt)  # a regex-valid line can still hold an impossible date -> NaT
        table = pa.table({"timestamp": pa.array(ts, type=pa.timestamp("us", tz="UTC")), **cols}).select(SCHEMA.names)
        writer.write_table(table.cast(SCHEMA))
        for v in cols.values():
            v.clear()

    with pq.ParquetWriter(tmp, SCHEMA) as writer:
        for path in files:
            with open(path, encoding="utf-8", errors="replace") as f:
                for raw in f:
                    raw = raw.rstrip("\r\n")
                    if not raw.strip():
                        continue
                    line_no += 1
                    m = rx.match(raw)
                    if m:
                        ts_o, svc, comp, lvl, pid, sess, req, msg, lat, st = _fields(fmt, m)
                        masked = MASK_RE.sub("<*>", msg)
                        tid = cache.get(masked)
                        if tid is None:  # Drain3 only sees each distinct masked message once
                            tid = cache[masked] = miner.add_log_message(masked)["cluster_id"]
                        counts[tid] += 1
                        params = MASK_RE.findall(msg)
                    else:
                        n_failed += 1
                        ts_o = svc = comp = lvl = pid = sess = req = lat = st = tid = params = None
                        msg = raw
                    for k, v in zip(FIELDS, (line_no, ts_o, svc, comp, lvl, pid, sess, req, tid, params, msg, lat,
                                             st, raw, m is not None, path.name)):
                        cols[k].append(v)
                    if len(cols["line_no"]) >= chunk_size:
                        flush(writer)
        if cols["line_no"] or line_no == 0:
            flush(writer)

    # Final template text: a Drain3 template can generalise after earlier chunks were written, so join at the end.
    tpl = {c.cluster_id: c.get_template() for c in miner.drain.clusters}
    templates = pa.table({"template_id": list(counts), "template": [tpl[t] for t in counts],
                          "count": list(counts.values())}).sort_by([("count", "descending")])
    pq.write_table(templates, out_dir / "templates.parquet")
    con = duckdb.connect()
    con.execute(f"""COPY (SELECT e.* EXCLUDE (template_id, params, message, latency_ms, http_status, raw_line,
                                              parse_ok, source_file),
                                 e.template_id, t.template, e.params, e.message, e.latency_ms, e.http_status,
                                 e.raw_line, e.parse_ok, e.source_file
                          FROM read_parquet('{tmp.as_posix()}') e
                          LEFT JOIN read_parquet('{(out_dir / "templates.parquet").as_posix()}') t USING (template_id)
                          ORDER BY e.line_no)
                    TO '{(out_dir / "events.parquet").as_posix()}' (FORMAT parquet)""")
    con.close()
    tmp.unlink()
    return {"rows": line_no, "parse_failures": n_failed, "templates": len(counts)}


def profile(out_dir: Path, name: str, files: list[Path]) -> DatasetProfile:
    """Phase 2 dataset profile, computed in DuckDB straight from events.parquet."""
    ev = (out_dir / "events.parquet").as_posix()
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    lines, failed, start, end, comps, sessions = con.execute(
        f"""SELECT count(*), count(*) FILTER (WHERE NOT parse_ok), min(timestamp), max(timestamp),
                   count(DISTINCT component), count(DISTINCT session_id) FROM read_parquet('{ev}')""").fetchone()
    services = dict(con.execute(f"SELECT service, count(*) FROM read_parquet('{ev}') WHERE parse_ok "
                                "GROUP BY 1 ORDER BY 2 DESC").fetchall())
    levels = dict(con.execute(f"SELECT level, count(*) FROM read_parquet('{ev}') WHERE parse_ok "
                              "GROUP BY 1 ORDER BY 2 DESC").fetchall())
    tdf = pq.read_table(out_dir / "templates.parquet").to_pandas()
    con.close()
    return DatasetProfile(
        dataset=name, files=[p.name for p in files], lines=lines, parse_failures=failed, start=start, end=end,
        duration_hours=round((end - start).total_seconds() / 3600, 2) if start else None,
        services=services, components=comps, levels=levels, sessions=sessions, templates=len(tdf),
        top_templates=tdf.head(10).to_dict("records"))
