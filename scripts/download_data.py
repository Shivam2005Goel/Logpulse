"""Download Loghub data: 2k samples -> data/samples/, full HDFS_v1 / OpenStack / Apache -> data/raw/<name>/.

Usage: python scripts/download_data.py [--samples-only]. Skips anything already present.
"""
import shutil
import sys
import tarfile
import time
import urllib.request
import zipfile
from pathlib import Path

DATA = Path(__file__).resolve().parent.parent / "data"
GITHUB = "https://raw.githubusercontent.com/logpai/loghub/master"
ZENODO = "https://zenodo.org/records/8196385/files"
SAMPLES = {name: f"{GITHUB}/{folder}/{name}" for folder, names in {
    "HDFS": ["HDFS_2k.log", "HDFS_2k.log_structured.csv"],
    "OpenStack": ["OpenStack_2k.log", "OpenStack_2k.log_structured.csv"],
    "Apache": ["Apache_2k.log", "Apache_2k.log_structured.csv"],
}.items() for name in names}
FULL = {"HDFS_v1": "HDFS_v1.zip", "OpenStack": "OpenStack.tar.gz", "Apache": "Apache.tar.gz"}


def fetch(url: str, dest: Path, tries: int = 3) -> None:
    """Download to dest via a .part file, with retries (Zenodo returns sporadic 500s)."""
    part = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(1, tries + 1):
        try:
            with urllib.request.urlopen(url, timeout=60) as r, open(part, "wb") as f:
                expected = int(r.headers.get("Content-Length") or 0)
                shutil.copyfileobj(r, f, length=1 << 20)
            if expected and part.stat().st_size != expected:
                raise OSError(f"truncated: {part.stat().st_size} of {expected} bytes")
            part.replace(dest)
            return
        except OSError as e:  # URLError, HTTPError, timeouts, truncation
            print(f"  attempt {attempt}/{tries} failed: {e}")
            time.sleep(2 * attempt)
    raise OSError(f"giving up on {url}")


def safe_extract(t: tarfile.TarFile, out: Path) -> None:
    """Extract without path traversal. tarfile's filter= only exists from Python 3.11.4 / 3.12."""
    if hasattr(tarfile, "data_filter"):
        t.extractall(out, filter="data")
        return
    root = out.resolve()
    for m in t.getmembers():
        if m.issym() or m.islnk() or not (root / m.name).resolve().is_relative_to(root):
            raise tarfile.TarError(f"unsafe member in archive: {m.name}")
    t.extractall(out)  # every member checked above


def main(samples_only: bool = False) -> int:
    failed = 0
    (DATA / "samples").mkdir(parents=True, exist_ok=True)
    for name, url in SAMPLES.items():
        dest = DATA / "samples" / name
        if dest.exists():
            continue
        try:
            fetch(url, dest)
            print(f"ok    samples/{name}")
        except OSError as e:
            failed += 1
            print(f"FAIL  samples/{name}: {e}")
    if samples_only:
        return 1 if failed else 0

    for name, archive in FULL.items():
        out = DATA / "raw" / name
        if out.exists() and any(out.iterdir()):
            print(f"skip  raw/{name} (exists)")
            continue
        out.mkdir(parents=True, exist_ok=True)
        arc = DATA / "raw" / archive
        try:
            if not arc.exists():
                print(f"get   {archive} ...")
                fetch(f"{ZENODO}/{archive}?download=1", arc)
            if archive.endswith(".zip"):
                with zipfile.ZipFile(arc) as z:
                    z.extractall(out)
            else:
                with tarfile.open(arc) as t:
                    safe_extract(t, out)
            arc.unlink()
            print(f"ok    raw/{name}: {sorted(p.name for p in out.rglob('*') if p.is_file())}")
        except (OSError, zipfile.BadZipFile, tarfile.TarError) as e:
            failed += 1
            print(f"FAIL  raw/{name}: {e}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main("--samples-only" in sys.argv))
