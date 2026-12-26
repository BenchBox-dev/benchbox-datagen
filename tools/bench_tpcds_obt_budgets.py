#!/usr/bin/env python3
"""Measures TPC-DS one-big-table generation against the approved wall-time and peak-memory budget rows.

`run` generates the OBT with the installed `benchbox_datagen` wheel (public API, default threads) `--runs` times at each
scale factor, each in a fresh process under `/usr/bin/time` (`-v` on Linux, `-l` on macOS), and writes the raw runs to a
JSON file after every run. Scale factors 1 and 10 write the Parquet file (deleted after each run); scale factor 100
streams the output to a discarding sink (`discard_output`), a diagnostic that runs generation and Parquet encoding in
full and skips only the file write. `report` turns the JSON files into a markdown table with the medians and the verdict
of each budget row.

Budget rows are the owner's approved values; a missed row is reported, never adjusted.
"""

import argparse
import json
import os
import platform
import shutil
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import bench_tpcdi_budgets as common  # noqa: E402

MIB = 1 << 20

# (host class, scale factor) -> (wall seconds, peak RSS MiB). Hosted Linux has no SF 100 row.
BUDGETS = {
    (host, int(scale)): (int(wall), int(rss))
    for host, scales in json.loads((Path(__file__).resolve().parent / "budgets.json").read_text())["tpcds_obt"].items()
    for scale, (wall, rss) in scales.items()
}
DIAGNOSTIC_SCALES = {100}

CHILD = """
import json, resource, sys, time
import benchbox_datagen
scale, out, discard = float(sys.argv[1]), sys.argv[2], sys.argv[3] == "1"
start = time.monotonic()
stats = benchbox_datagen.write_source_files("tpcds_obt", scale, out, None, {"discard_output": discard})
wall = time.monotonic() - start
peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
if sys.platform != "darwin":
    peak *= 1024
parts = [{"file": str(s.path), "rows": s.rows, "bytes": s.bytes} for s in stats if not str(s.path).endswith(".json")]
print(json.dumps({
    "api_wall_s": wall, "rusage_peak_rss_mib": peak / (1 << 20), "parts": parts,
    "rows": sum(p["rows"] for p in parts), "bytes": sum(p["bytes"] for p in parts),
}))
"""


def host_class() -> str:
    machine = platform.machine().lower()
    if sys.platform == "darwin" and machine in ("arm64", "aarch64"):
        return "macos-arm64"
    if sys.platform.startswith("linux") and machine in ("x86_64", "amd64"):
        return "linux-x86_64"
    return f"{sys.platform}-{machine}"


def wait_for_quiet_host(limit: float, minutes: int) -> None:
    """Blocks until the 5-minute load average is below `limit`, for at most `minutes`."""
    deadline = time.monotonic() + minutes * 60
    while os.getloadavg()[1] >= limit:
        if time.monotonic() > deadline:
            raise SystemExit(f"5-minute load average stayed at or above {limit}: {os.getloadavg()}")
        print(f"waiting for load5 < {limit}: {os.getloadavg()}", file=sys.stderr, flush=True)
        time.sleep(60)


def native_run(scale: int, workdir: Path) -> dict[str, object]:
    out = workdir / f"obt-sf{scale}"
    shutil.rmtree(out, ignore_errors=True)
    discard = scale in DIAGNOSTIC_SCALES
    try:
        measured, stdout = common.timed(
            [sys.executable, "-c", CHILD, str(scale), str(out), "1" if discard else "0"], workdir
        )
        child = json.loads(stdout.strip().splitlines()[-1])
        return {**measured, **child, "diagnostic_discard_sink": discard}
    finally:
        shutil.rmtree(out, ignore_errors=True)


def run_command(args: argparse.Namespace) -> int:
    workdir = Path(args.workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    import benchbox_datagen

    result: dict[str, object] = {
        "host": {
            "class": host_class(),
            "platform": platform.platform(),
            "machine": platform.machine(),
            "cpu_count": os.cpu_count(),
            "cpu_model": common.cpu_model(),
            "memory_bytes": common.memory_bytes(),
            "disk_free_bytes_at_start": shutil.disk_usage(workdir).free,
            "python": platform.python_version(),
        },
        "native": {
            "version": getattr(benchbox_datagen, "__version__", "unknown"),
            "threads": "default (available parallelism)",
        },
        "runs_requested": args.runs,
        "runs": [],
    }
    out_path = Path(args.json)
    failed = False
    for scale in args.scales:
        for index in range(1, args.runs + 1):
            # Every run starts on a quiet host: a run raises the 5-minute load, so the next one waits for it to fall.
            if args.max_load5 is not None:
                wait_for_quiet_host(args.max_load5, args.wait_minutes)
            print(f"SF {scale} run {index}", file=sys.stderr, flush=True)
            load_before = os.getloadavg()
            try:
                measured = native_run(scale, workdir)
            except Exception as error:  # noqa: BLE001 - a failed run is a result, kept for the report
                measured = {"failed": str(error)}
                failed = True
            measured.update(
                scale=scale, run=index + args.run_offset, loadavg_before=load_before, loadavg_after=os.getloadavg()
            )
            result["runs"].append(measured)
            out_path.write_text(json.dumps(result, indent=2))
            if "failed" in measured:
                print(f"  FAILED: {measured['failed']}", file=sys.stderr, flush=True)
            else:
                print(
                    f"  wall {measured['wall_s']:.2f}s, max RSS {measured['max_rss_bytes'] / MIB:.0f} MiB",
                    file=sys.stderr,
                    flush=True,
                )
    return 1 if failed else 0


def verdict(ok: bool | None, complete: bool) -> str:
    if not complete or ok is None:
        return "INCOMPLETE"
    return "PASS" if ok else "FAIL"


def merge_by_host(files: list[dict]) -> list[dict]:
    """Joins the runs of files measured on the same host class (one job per run at the largest scale)."""
    merged: dict[str, dict] = {}
    for data in files:
        klass = data["host"]["class"]
        if klass not in merged:
            merged[klass] = {**data, "runs": []}
        merged[klass]["runs"].extend(data["runs"])
    return list(merged.values())


def report_command(args: argparse.Namespace) -> int:
    files = merge_by_host([json.loads(Path(path).read_text()) for path in args.json])
    for data in files:
        data["runs_requested"] = args.runs
    lines = ["## TPC-DS OBT generation against the approved budget rows", ""]
    for data in files:
        host = data["host"]
        lines.append(
            f"- {host['class']}: {host['platform']}, {host['cpu_model']}, {host['cpu_count']} CPUs, "
            f"{host['memory_bytes'] / (1 << 30):.1f} GiB RAM; benchbox-datagen {data['native']['version']}, "
            f"threads: {data['native']['threads']}"
        )
    lines += [
        "- Wall time and max RSS are from `/usr/bin/time`; SF 100 streams output to a discarding sink (diagnostic).",
        "",
        "### Every run",
        "",
        "| Host | SF | Run | Wall s | Max RSS MiB | Load5 before / after | Rows | Parts | Output GiB |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for data in files:
        for run in sorted(data["runs"], key=lambda r: (r["scale"], r["run"])):
            if "failed" in run:
                reason = run["failed"].replace("\n", " ").replace("|", "/")[:200]
                lines.append(f"| {data['host']['class']} | {run['scale']} | {run['run']} | FAILED: {reason} | | | | | |")
                continue
            lines.append(
                f"| {data['host']['class']} | {run['scale']} | {run['run']} | {run['wall_s']:.2f} | "
                f"{run['max_rss_bytes'] / MIB:.0f} | {run['loadavg_before'][1]:.2f} / {run['loadavg_after'][1]:.2f} | "
                f"{run['rows']} | {len(run['parts'])} | {run['bytes'] / (1 << 30):.2f} |"
            )
    lines += [
        "",
        "### Medians and budget rows",
        "",
        "| Host | SF | Median wall s | Wall budget s | Wall | Median max RSS MiB | Memory budget MiB | Memory | Note |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for data in files:
        klass = data["host"]["class"]
        for scale in sorted({r["scale"] for r in data["runs"]}):
            scoped = [r for r in data["runs"] if r["scale"] == scale]
            good = [r for r in scoped if "failed" not in r]
            complete = len(good) == data["runs_requested"]
            wall = statistics.median(r["wall_s"] for r in good) if good else None
            rss = statistics.median(r["max_rss_bytes"] for r in good) / MIB if good else None
            budget = BUDGETS.get((klass, scale))
            note = "diagnostic: output streamed to a discarding sink" if scale in DIAGNOSTIC_SCALES else ""
            if budget is None:
                lines.append(
                    f"| {klass} | {scale} | {'n/a' if wall is None else f'{wall:.2f}'} | no row | | "
                    f"{'n/a' if rss is None else f'{rss:.0f}'} | no row | | {note} |"
                )
                continue
            wall_ok = None if wall is None else wall <= budget[0]
            rss_ok = None if rss is None else rss <= budget[1]
            lines.append(
                f"| {klass} | {scale} | {'n/a' if wall is None else f'{wall:.2f}'} | {budget[0]} | "
                f"{verdict(wall_ok, complete)} | {'n/a' if rss is None else f'{rss:.0f}'} | {budget[1]} | "
                f"{verdict(rss_ok, complete)} | {note} |"
            )
    text = "\n".join(lines) + "\n"
    Path(args.markdown).write_text(text)
    print(text)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run")
    run.add_argument("--workdir", required=True, help="the output disk; each output is deleted after it is measured")
    run.add_argument("--json", required=True)
    run.add_argument("--scales", type=int, nargs="+", default=[1, 10])
    run.add_argument("--runs", type=int, default=3)
    run.add_argument("--run-offset", type=int, default=0, help="added to the run number, for runs split over several jobs")
    run.add_argument("--max-load5", type=float, help="before every run, wait for the 5-minute load average to fall below this")
    run.add_argument("--wait-minutes", type=int, default=30)
    run.set_defaults(handler=run_command)
    report = sub.add_parser("report")
    report.add_argument("--json", nargs="+", required=True)
    report.add_argument("--runs", type=int, default=3, help="runs expected per scale factor and host class")
    report.add_argument("--markdown", required=True)
    report.set_defaults(handler=report_command)
    args = parser.parse_args()
    return args.handler(args)


if __name__ == "__main__":
    sys.exit(main())
