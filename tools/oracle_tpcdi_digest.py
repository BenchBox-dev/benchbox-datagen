#!/usr/bin/env python3
"""Digest a DIGen output directory into SHA-256 + row-count goldens (used by oracle_tpcdi.sh).

Every file is hashed as written, except digen_report.txt: its volatile lines (Start Time,
End Time, Command options used, Java version) are dropped and the records/second figure is
removed before hashing. rows counts lines.
"""

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path

REPORT = "digen_report.txt"
VOLATILE = re.compile(r"^(Start Time|End Time|Command options used|Java version):")
THROUGHPUT = re.compile(r"(TotalRecords all Batches: \d+) .*$")
PDGF_VERSION = re.compile(r"^PDGF Version: (.+?)\s*$", re.MULTILINE)
CHUNK = 1 << 20
NOTE = (
    "Goldens are for DIGen 1.1.0 with 10 PDGF workers (-XX:ActiveProcessorCount=10, confirmed by "
    "PDGF's 'Worker count' log line). Run with 1 worker, SF 3 and SF 5 gave byte-identical output to "
    "10 workers (all files); other worker counts and SF 10 at 1 worker are not checked, so the "
    "reference count is pinned. digen_report.txt is hashed with Start Time, End Time, Command options "
    "used and Java version lines removed and the records/second figure stripped. rows counts "
    "newline-terminated lines (a final unterminated line counts as one)."
)


def normalise_report(raw: bytes) -> bytes:
    lines = raw.decode("utf-8").splitlines(keepends=True)
    kept = [THROUGHPUT.sub(r"\1", line.rstrip("\r\n")) + "\n" for line in lines if not VOLATILE.match(line)]
    return "".join(kept).encode("utf-8")


def digest_file(path: Path) -> dict[str, object]:
    sha = hashlib.sha256()
    newlines = 0
    last = b"\n"
    with path.open("rb") as handle:
        while chunk := handle.read(CHUNK):
            sha.update(chunk)
            newlines += chunk.count(b"\n")
            last = chunk[-1:]
    return {"sha256": sha.hexdigest(), "rows": newlines + (0 if last == b"\n" else 1)}


def digest_report(path: Path) -> dict[str, object]:
    text = normalise_report(path.read_bytes())
    return {"sha256": hashlib.sha256(text).hexdigest(), "rows": text.count(b"\n")}


def digest_tree(root: Path) -> dict[str, dict[str, object]]:
    files = {}
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        rel = path.relative_to(root).as_posix()
        files[rel] = digest_report(path) if rel == REPORT else digest_file(path)
    return files


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--sf", required=True)
    parser.add_argument("--workers", type=int, required=True)
    parser.add_argument("--json", type=Path, required=True)
    args = parser.parse_args()

    doc = json.loads(args.json.read_text()) if args.json.exists() else {}
    if doc.get("workers", args.workers) != args.workers:
        sys.exit(f"{args.json} holds goldens for {doc['workers']} workers, not {args.workers}")
    report = (args.data / REPORT).read_text(encoding="utf-8")
    pdgf = PDGF_VERSION.search(report)
    if pdgf is None:
        sys.exit(f"no PDGF Version line in {args.data / REPORT}")
    doc = {
        "digen_version": "1.1.0",
        "pdgf_version": pdgf.group(1),
        "workers": args.workers,
        "note": NOTE,
        "scale_factors": doc.get("scale_factors", {}),
    }
    doc["scale_factors"][args.sf] = digest_tree(args.data)
    doc["scale_factors"] = dict(sorted(doc["scale_factors"].items(), key=lambda kv: int(kv[0])))
    args.json.write_text(json.dumps(doc, indent=1, sort_keys=False) + "\n")
    files = doc["scale_factors"][args.sf]
    rows = sum(int(entry["rows"]) for entry in files.values())
    print(f"SF {args.sf}: {len(files)} files, {rows} lines", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
