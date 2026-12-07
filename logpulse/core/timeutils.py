"""One clock: every format's timestamp string -> UTC. Sources carry no zone, so they are read as UTC."""
import pandas as pd

TS_FORMATS = {
    "hdfs": "%y%m%d %H%M%S",
    "openstack": "%Y-%m-%d %H:%M:%S.%f",
    "apache": "%a %b %d %H:%M:%S %Y",
}


def to_utc(ts_original: pd.Series, fmt: str) -> pd.Series:
    """Vectorised parse; unparseable strings -> NaT (never raises)."""
    return pd.to_datetime(ts_original, format=TS_FORMATS[fmt], utc=True, errors="coerce")
