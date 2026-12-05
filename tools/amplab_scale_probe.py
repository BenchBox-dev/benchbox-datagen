"""Measure peak RSS per table for one amplab write at several scales (Linux only).

Each run is a child process calling benchbox_datagen.write_tables. The parent polls
/proc/<pid>/status; when a new table file appears it records the high-water mark of the
table that just finished and resets the high-water mark through /proc/<pid>/clear_refs.
"""

import argparse
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

CHILD = """
import sys, benchbox_datagen
benchbox_datagen.write_tables("amplab", float(sys.argv[1]), sys.argv[2], format=sys.argv[3])
"""
TABLES = ("rankings", "documents", "uservisits")
POLL_S = 0.02


def status_mib(pid: int) -> tuple[float, float]:
    rss = hwm = 0.0
    with open(f"/proc/{pid}/status") as handle:
        for line in handle:
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1]) / 1024
            elif line.startswith("VmHWM:"):
                hwm = int(line.split()[1]) / 1024
    return rss, hwm


def reset_hwm(pid: int) -> None:
    with open(f"/proc/{pid}/clear_refs", "w") as handle:
        handle.write("5")


def run_once(scale: float, fmt: str, workdir: Path) -> dict:
    out = Path(tempfile.mkdtemp(prefix="probe-", dir=workdir))
    try:
        started = time.monotonic()
        process = subprocess.Popen([sys.executable, "-c", CHILD, str(scale), str(out), fmt])
        pid = process.pid
        seen: list[str] = []
        peaks: dict[str, float] = {}
        ends: dict[str, float] = {}
        last_rss = 0.0
        while True:
            done, status, usage = os.wait4(pid, os.WNOHANG)
            if done:
                break
            try:
                rss, hwm = status_mib(pid)
                if rss > 0:
                    last_rss = rss
                    if seen:
                        peaks[seen[-1]] = max(peaks.get(seen[-1], 0.0), rss, hwm)
                present = [t for t in TABLES if any(p.name.startswith(t + ".") for p in out.iterdir())]
                for table in present:
                    if table not in seen:
                        if seen:
                            ends[seen[-1]] = last_rss
                        seen.append(table)
                        reset_hwm(pid)
            except (FileNotFoundError, ProcessLookupError):
                pass
            time.sleep(POLL_S)
        if seen:
            ends[seen[-1]] = last_rss
        per_table = {t: {"hwm_mib": round(peaks.get(t, 0.0), 1), "rss_at_end_mib": round(ends.get(t, 0.0), 1)} for t in seen}
        wall = time.monotonic() - started
        if status != 0:
            raise RuntimeError(f"child exited with status {status}")
        size = sum(p.stat().st_size for p in out.iterdir())
        return {
            "wall_s": round(wall, 3),
            "peak_rss_mib": max((t["hwm_mib"] for t in per_table.values()), default=0.0),
            "bytes": size,
            "per_table": per_table,
        }
    finally:
        shutil.rmtree(out, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--scales", type=float, nargs="+", required=True)
    parser.add_argument("--formats", nargs="+", default=["tbl", "parquet"])
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--label", default="")
    args = parser.parse_args()
    report = {
        "label": args.label,
        "host": {"platform": platform.platform(), "cpus": os.cpu_count()},
        "env": {k: v for k, v in os.environ.items() if k.startswith("MALLOC_")},
        "results": [],
    }
    for scale in args.scales:
        for fmt in args.formats:
            runs = [run_once(scale, fmt, Path(args.workdir)) for _ in range(args.runs)]
            tables = {t for run in runs for t in run["per_table"]}
            report["results"].append(
                {
                    "scale": scale,
                    "format": fmt,
                    "runs_wall_s": [r["wall_s"] for r in runs],
                    "runs_peak_rss_mib": [r["peak_rss_mib"] for r in runs],
                    "median_wall_s": round(statistics.median(r["wall_s"] for r in runs), 3),
                    "median_peak_rss_mib": round(statistics.median(r["peak_rss_mib"] for r in runs), 1),
                    "max_peak_rss_mib": max(r["peak_rss_mib"] for r in runs),
                    "per_table_hwm_mib": {
                        t: [r["per_table"][t]["hwm_mib"] for r in runs if t in r["per_table"]] for t in sorted(tables)
                    },
                    "per_table_rss_at_end_mib": {
                        t: [r["per_table"][t]["rss_at_end_mib"] for r in runs if t in r["per_table"]]
                        for t in sorted(tables)
                    },
                    "output_bytes": runs[0]["bytes"],
                }
            )
            print(json.dumps(report["results"][-1]), file=sys.stderr, flush=True)
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
