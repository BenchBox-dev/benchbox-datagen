#!/usr/bin/env python3
"""Measures TPC-DI generation (native library and DIGen 1.1.0) against the memory and wall-time budgets.

`run` generates each scale factor with the installed `benchbox_datagen` wheel (public API,
default threads) and with DIGen (the `tools/oracle_tpcdi.sh` invocation: Java 8, `-Xmx<heap>
-XX:ActiveProcessorCount=<workers>`), `--runs` times each, under `/usr/bin/time` (`-v` on
Linux, `-l` on macOS). Every output tree is deleted right after it is measured. Results go to
a JSON file after every run. `report` turns one or more such files into a markdown table of
every run plus the medians and the pass/fail of each budget row.

Budgets: native peak memory at or below the scale's limit, native wall time no slower than DIGen's
(medians of the runs). A failed row is reported, never adjusted.
"""

import argparse
import json
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import zipfile
from pathlib import Path
from typing import Any

MIB = 1 << 20
BUDGETS_FILE = Path(__file__).resolve().parent / "budgets.json"
MEMORY_BUDGET_MIB = {
    int(scale): int(limit)
    for scale, limit in json.loads(BUDGETS_FILE.read_text())["tpcdi_memory_mib"].items()
}

NATIVE_CHILD = """
import json, os, resource, sys, time
import benchbox_datagen
start = time.monotonic()
stats = benchbox_datagen.write_source_files("tpcdi", int(sys.argv[1]), sys.argv[2])
wall = time.monotonic() - start
peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
if sys.platform != "darwin":
    peak *= 1024
print(json.dumps({"api_wall_s": wall, "rusage_peak_rss_mib": peak / (1 << 20), "files": len(stats), "rows": sum(s.rows for s in stats), "bytes": sum(s.bytes for s in stats)}))
"""


def time_prefix(report: Path) -> list[str]:
    flag = "-l" if sys.platform == "darwin" else "-v"
    return ["/usr/bin/time", flag, "-o", str(report)]


def parse_time_report(text: str) -> dict[str, float]:
    """Wall seconds and max RSS bytes from `/usr/bin/time -l` (macOS) or `-v` (Linux)."""
    if sys.platform == "darwin":
        wall = re.search(r"^\s*([\d.]+)\s+real", text, re.MULTILINE)
        rss = re.search(r"^\s*(\d+)\s+maximum resident set size", text, re.MULTILINE)
        if not wall or not rss:
            raise ValueError(f"unrecognised /usr/bin/time -l report:\n{text}")
        return {"wall_s": float(wall.group(1)), "max_rss_bytes": int(rss.group(1))}
    wall = re.search(
        r"Elapsed \(wall clock\) time \(h:mm:ss or m:ss\): ([\d:.]+)", text
    )
    rss = re.search(r"Maximum resident set size \(kbytes\): (\d+)", text)
    if not wall or not rss:
        raise ValueError(f"unrecognised /usr/bin/time -v report:\n{text}")
    seconds = 0.0
    for part in wall.group(1).split(":"):
        seconds = seconds * 60 + float(part)
    return {"wall_s": seconds, "max_rss_bytes": int(rss.group(1)) * 1024}


def timed(command: list[str], workdir: Path) -> tuple[dict[str, float], str]:
    """Runs a command that prints to stdout under /usr/bin/time; raises if it fails."""
    fd, name = tempfile.mkstemp(prefix="time-", dir=workdir)
    os.close(fd)
    report = Path(name)
    try:
        started = time.monotonic()
        completed = subprocess.run(
            time_prefix(report) + command,
            stdout=subprocess.PIPE,
            text=True,
            check=False,
        )
        monotonic = time.monotonic() - started
        if completed.returncode != 0:
            raise RuntimeError(f"{command[:3]} exited {completed.returncode}")
        measured = parse_time_report(report.read_text())
        measured["monotonic_wall_s"] = monotonic
        return measured, completed.stdout
    finally:
        report.unlink(missing_ok=True)


def tree_stats(root: Path) -> dict[str, int]:
    files = [p for p in root.rglob("*") if p.is_file()]
    return {
        "output_files": len(files),
        "output_bytes": sum(p.stat().st_size for p in files),
    }


def native_run(scale: int, workdir: Path) -> dict[str, object]:
    out = workdir / f"native-sf{scale}"
    shutil.rmtree(out, ignore_errors=True)
    try:
        measured, stdout = timed(
            [sys.executable, "-c", NATIVE_CHILD, str(scale), str(out)], workdir
        )
        child = json.loads(stdout.strip().splitlines()[-1])
        return {**measured, **child, **tree_stats(out)}
    finally:
        shutil.rmtree(out, ignore_errors=True)


def digen_run(
    scale: int, workdir: Path, zip_path: Path, java: Path, workers: int, heap: str
) -> dict[str, object]:
    unpacked = workdir / f"digen-run-sf{scale}"
    out = workdir / f"digen-sf{scale}"
    shutil.rmtree(unpacked, ignore_errors=True)
    shutil.rmtree(out, ignore_errors=True)
    try:
        with zipfile.ZipFile(zip_path) as archive:
            archive.extractall(unpacked)
        tools = unpacked / "Tools"
        if not (tools / "pdgf").exists():
            (tools / "pdgf").symlink_to("PDGF")
        # DIGen asks for the licence on stdin, then relays further stdin to PDGF: keep the pipe open.
        command = [
            str(java),
            "-jar",
            "DIGen.jar",
            "-sf",
            str(scale),
            "-o",
            str(out),
            "-jvm",
            f"-Xmx{heap} -XX:ActiveProcessorCount={workers}",
        ]
        fd, name = tempfile.mkstemp(prefix="time-", dir=workdir)
        os.close(fd)
        report = Path(name)
        log = workdir / f"digen-sf{scale}.log"
        with log.open("w") as sink:
            process = subprocess.Popen(
                time_prefix(report) + command,
                cwd=tools,
                stdin=subprocess.PIPE,
                stdout=sink,
                stderr=subprocess.STDOUT,
                text=True,
            )
            started = time.monotonic()
            assert process.stdin is not None
            process.stdin.write("\nYES\n")
            process.stdin.flush()
            process.wait()
            monotonic = time.monotonic() - started
            process.stdin.close()
        measured = parse_time_report(report.read_text())
        report.unlink(missing_ok=True)
        measured["monotonic_wall_s"] = monotonic
        if process.returncode != 0:
            raise RuntimeError(
                f"DIGen failed at SF {scale}:\n"
                + "\n".join(log.read_text().splitlines()[-20:])
            )
        pdgf_log = tools / "PDGF" / "logs" / "pdgf.log"
        worker_lines = [
            line.strip()
            for path in (log, pdgf_log)
            if path.exists()
            for line in path.read_text(errors="replace").splitlines()
            if "Worker count" in line
        ]
        if not any(re.search(rf"\b{workers}\b", line) for line in worker_lines):
            raise RuntimeError(
                f"PDGF did not report Worker count {workers} at SF {scale}: {worker_lines[:3]}"
            )
        return {**measured, "worker_count_line": worker_lines[0], **tree_stats(out)}
    finally:
        shutil.rmtree(unpacked, ignore_errors=True)
        shutil.rmtree(out, ignore_errors=True)


def cpu_model() -> str:
    if sys.platform == "darwin":
        return subprocess.run(
            ["sysctl", "-n", "machdep.cpu.brand_string"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            return line.split(":", 1)[1].strip()
    return platform.processor()


def memory_bytes() -> int:
    if sys.platform == "darwin":
        return int(
            subprocess.run(
                ["sysctl", "-n", "hw.memsize"],
                capture_output=True,
                text=True,
                check=True,
            ).stdout
        )
    return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")


def run_command(args: argparse.Namespace) -> int:
    workdir = Path(args.workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    java = Path(args.java_home) / "bin" / "java"
    jvm = subprocess.run(
        [str(java), "-version"], capture_output=True, text=True, check=True
    ).stderr.strip()
    import benchbox_datagen

    usage = shutil.disk_usage(workdir)
    result: dict[str, object] = {
        "host": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "cpu_count": os.cpu_count(),
            "available_cpus": len(os.sched_getaffinity(0))
            if hasattr(os, "sched_getaffinity")
            else os.cpu_count(),
            "cpu_model": cpu_model(),
            "memory_bytes": memory_bytes(),
            "disk_free_bytes_at_start": usage.free,
            "python": platform.python_version(),
            "loadavg_start": os.getloadavg(),
        },
        "native": {
            "package": "benchbox-datagen",
            "version": getattr(benchbox_datagen, "__version__", "unknown"),
            "threads": "default (available parallelism)",
        },
        "digen": {
            "workers": args.workers,
            "heap": args.heap,
            "jvm": jvm,
            "zip": args.digen_zip,
        },
        "runs": [],
    }
    result["runs_requested"] = args.runs
    out_path = Path(args.json)
    failed = False
    for scale in args.scales:
        for index in range(1, args.runs + 1):
            for tool in ("digen", "native"):
                print(f"SF {scale} run {index}: {tool}", file=sys.stderr, flush=True)
                try:
                    if tool == "native":
                        measured = native_run(scale, workdir)
                    else:
                        measured = digen_run(
                            scale,
                            workdir,
                            Path(args.digen_zip),
                            java,
                            args.workers,
                            args.heap,
                        )
                except Exception as error:  # noqa: BLE001 - a failed run is a result, kept for the report
                    measured = {"failed": str(error)}
                    failed = True
                measured.update(
                    tool=tool, scale=scale, run=index, loadavg_after=os.getloadavg()
                )
                result["runs"].append(measured)
                out_path.write_text(json.dumps(result, indent=2))
                if "failed" in measured:
                    print(
                        f"  FAILED: {measured['failed']}", file=sys.stderr, flush=True
                    )
                else:
                    print(
                        f"  wall {measured['wall_s']:.2f}s, max RSS {measured['max_rss_bytes'] / MIB:.0f} MiB",
                        file=sys.stderr,
                        flush=True,
                    )
    return 1 if failed else 0


def median_of(runs: list[dict[str, Any]], tool: str, key: str) -> float | None:
    values = [r[key] for r in runs if r["tool"] == tool and "failed" not in r]
    return statistics.median(values) if values else None


def verdict(ok: bool | None, complete: bool) -> str:
    """A budget row is only judged on a full set of successful runs."""
    if not complete or ok is None:
        return "INCOMPLETE"
    return "PASS" if ok else "FAIL"


def host_lines(data: dict[str, Any]) -> list[str]:
    host, native, digen = data["host"], data["native"], data["digen"]
    scales = ", ".join(str(s) for s in sorted({r["scale"] for r in data["runs"]}))
    return [
        (
            f"- SF {scales} host: {host['platform']} ({host['machine']}), {host['cpu_model']}, "
            f"{host['available_cpus']} available CPUs of {host['cpu_count']}, {host['memory_bytes'] / (1 << 30):.1f} GiB RAM"
        ),
        f"  - native: benchbox-datagen {native['version']}, threads: {native['threads']} = {host['available_cpus']}",
        f"  - DIGen: {digen['workers']} workers (`-XX:ActiveProcessorCount`), `-Xmx{digen['heap']}`; "
        + digen["jvm"].replace("\n", "; "),
    ]


def report_command(args: argparse.Namespace) -> int:
    files = [json.loads(Path(path).read_text()) for path in args.json]
    runs = [run for data in files for run in data["runs"]]
    time_flag = "-l" if "macOS" in files[0]["host"]["platform"] else "-v"
    lines = ["## TPC-DI generation: native vs DIGen 1.1.0", ""]
    for data in files:
        lines += host_lines(data)
    lines += [
        f"- Wall time and max RSS are from `/usr/bin/time {time_flag}`; native also reports its own `getrusage` peak.",
        "",
        "### Every run",
        "",
        "| SF | Tool | Run | Wall s | Max RSS MiB | getrusage RSS MiB | Files | Output GiB |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for run in sorted(runs, key=lambda r: (r["scale"], r["tool"], r["run"])):
        if "failed" in run:
            reason = run["failed"].replace("\n", " ").replace("|", "/")[:200]
            lines.append(
                f"| {run['scale']} | {run['tool']} | {run['run']} | FAILED: {reason} | | | | |"
            )
            continue
        rusage = (
            f"{run['rusage_peak_rss_mib']:.0f}" if "rusage_peak_rss_mib" in run else ""
        )
        lines.append(
            f"| {run['scale']} | {run['tool']} | {run['run']} | {run['wall_s']:.2f} | {run['max_rss_bytes'] / MIB:.0f} | "
            f"{rusage} | {run['output_files']} | {run['output_bytes'] / (1 << 30):.2f} |"
        )
    lines += [
        "",
        "### Medians and budget rows",
        "",
        "| SF | Native wall s | DIGen wall s | Wall budget | Native max RSS MiB | DIGen max RSS MiB | Memory limit MiB | Memory budget |",
        "|---|---|---|---|---|---|---|---|",
    ]

    def cell(value: float | None, digits: int = 0) -> str:
        return "n/a" if value is None else f"{value:.{digits}f}"

    for data in files:
        requested = data.get("runs_requested", 3)
        for scale in sorted({r["scale"] for r in data["runs"]}):
            scoped = [r for r in data["runs"] if r["scale"] == scale]
            complete = all(
                sum(1 for r in scoped if r["tool"] == tool and "failed" not in r)
                == requested
                for tool in ("native", "digen")
            )
            native_wall = median_of(scoped, "native", "wall_s")
            digen_wall = median_of(scoped, "digen", "wall_s")
            native_rss = median_of(scoped, "native", "max_rss_bytes")
            digen_rss = median_of(scoped, "digen", "max_rss_bytes")
            native_rss = None if native_rss is None else native_rss / MIB
            digen_rss = None if digen_rss is None else digen_rss / MIB
            limit = MEMORY_BUDGET_MIB[scale]
            wall_ok = (
                None
                if native_wall is None or digen_wall is None
                else native_wall <= digen_wall
            )
            memory_ok = None if native_rss is None else native_rss <= limit
            lines.append(
                f"| {scale} | {cell(native_wall, 2)} | {cell(digen_wall, 2)} | {verdict(wall_ok, complete)} | "
                f"{cell(native_rss)} | {cell(digen_rss)} | {limit} | {verdict(memory_ok, complete)} |"
            )
    text = "\n".join(lines) + "\n"
    Path(args.markdown).write_text(text)
    print(text)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run")
    run.add_argument("--digen-zip", required=True)
    run.add_argument("--java-home", required=True, help="Java 8 home")
    run.add_argument(
        "--workdir",
        required=True,
        help="the output disk; each tree is deleted after it is measured",
    )
    run.add_argument("--json", required=True)
    run.add_argument("--scales", type=int, nargs="+", default=[3, 10, 100])
    run.add_argument("--runs", type=int, default=3)
    run.add_argument(
        "--workers",
        type=int,
        default=10,
        help="DIGen worker count (the oracle's reference)",
    )
    run.add_argument("--heap", default="1g", help="PDGF heap (the oracle's default)")
    run.set_defaults(func=run_command)
    rep = sub.add_parser("report")
    rep.add_argument("--json", nargs="+", required=True)
    rep.add_argument("--markdown", required=True)
    rep.set_defaults(func=report_command)
    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
