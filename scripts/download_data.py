"""Download Loghub 2k samples into data/raw/ (skips files that already exist)."""
import sys
import urllib.request
from pathlib import Path

BASE = "https://raw.githubusercontent.com/logpai/loghub/master"
FILES = {
    "HDFS": ["HDFS_2k.log", "HDFS_2k.log_structured.csv"],
    "OpenStack": ["OpenStack_2k.log", "OpenStack_2k.log_structured.csv"],
}
RAW = Path(__file__).resolve().parent.parent / "data" / "raw"


def main() -> int:
    RAW.mkdir(parents=True, exist_ok=True)
    failed = 0
    for folder, names in FILES.items():
        for name in names:
            dest = RAW / name
            if dest.exists():
                print(f"skip  {name} (exists)")
                continue
            try:
                with urllib.request.urlopen(f"{BASE}/{folder}/{name}", timeout=30) as r:
                    dest.write_bytes(r.read())
                print(f"ok    {name}")
            except OSError as e:  # URLError, timeouts: report and keep going (flaky Wi-Fi)
                failed += 1
                print(f"FAIL  {name}: {e}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
