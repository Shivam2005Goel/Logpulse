"""Evidence builder: 3-5 real raw lines per alert, WARN+/ERROR first. One DuckDB query per alert batch
(never a full scan per alert), so it scales to full HDFS."""
from pathlib import Path

import duckdb
import pandas as pd

_ORDER = "CASE WHEN e.level IN ('WARN', 'ERROR', 'FATAL') THEN 0 ELSE 1 END, e.line_no"


def _run(sql: str, scopes: pd.DataFrame) -> dict[str, tuple[list[str], int]]:
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.register("scopes", scopes)
    df = con.execute(sql).df()
    con.close()
    return {k: (g.sort_values("rn")["raw_line"].tolist(), int(g["n"].iloc[0])) for k, g in df.groupby("key")}


def window_evidence(events_path: Path, scopes: pd.DataFrame, k: int = 5) -> dict[str, tuple[list[str], int]]:
    """scopes: key, service, window_start, window_end -> {key: (lines, lines_in_scope)}"""
    if scopes.empty:
        return {}
    return _run(f"""
        SELECT s.key, e.raw_line,
               row_number() OVER (PARTITION BY s.key ORDER BY {_ORDER}) AS rn,
               count(*) OVER (PARTITION BY s.key) AS n
        FROM read_parquet('{Path(events_path).as_posix()}') e
        JOIN scopes s ON e.service = s.service AND e.timestamp >= s.window_start AND e.timestamp < s.window_end
        WHERE e.parse_ok QUALIFY rn <= {k}""", scopes)


def session_evidence(events_path: Path, session_ids: list[str], k: int = 5) -> dict[str, tuple[list[str], int]]:
    """-> {session_id: (lines, lines_in_session)}"""
    if not session_ids:
        return {}
    return _run(f"""
        SELECT s.key, e.raw_line,
               row_number() OVER (PARTITION BY s.key ORDER BY {_ORDER}) AS rn,
               count(*) OVER (PARTITION BY s.key) AS n
        FROM read_parquet('{Path(events_path).as_posix()}') e
        JOIN scopes s ON e.session_id = s.key
        WHERE e.parse_ok QUALIFY rn <= {k}""", pd.DataFrame({"key": session_ids}))
