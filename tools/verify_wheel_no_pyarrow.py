#!/usr/bin/env python3
"""PyArrow-free wheel verification: data parity, query corpus replay, and licence notice checks.

Uses only the Python standard library plus ``benchbox_datagen`` (and nothing from
``pyarrow``, ``pytest``, or ``duckdb``) so it can run on musl Alpine containers
and Windows ARM64 runners.
"""

from __future__ import annotations

import argparse
from email.parser import BytesParser
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import tarfile
import tempfile
import time
import zipfile

ROOT = Path(__file__).resolve().parent.parent
TPCH_QUERIES = [str(number) for number in range(1, 23)] + ["15a"]
TPCDS_MULTI_PART = {"14", "23", "24", "39"}
EXPECTED_TPCDS_WRAPS: frozenset[tuple[str, float]] = frozenset(
    {
        ("46", 1.0),
        ("16", 10.0),
        ("27", 10.0),
        ("27a", 10.0),
        ("34", 10.0),
        ("36", 10.0),
        ("73", 10.0),
    }
)
TPCDS_REASON_OFFICIAL = "define REASON= dist(return_reasons, 1, 1);"
TPCDS_REASON_OVERRIDE = 'define REASON= distmember(return_reasons, random(1, rowcount("reason"), uniform), 1);'

REQUIRED_TPC_NOTICE_MARKERS = (
    "TPC LEGAL NOTICE",
    "benchmark specification maintained by the TPC.",
    "The TPC reserves all right, title, and interest to the Work",
    "TPC-DERIVED FILES in benchbox-datagen",
    "crates/benchbox-datagen-core/src/tpcds_update/columns.rs",
)


def sha256_file(path: Path | str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def clean_tpch_sql(sql: str) -> str:
    rowcount = None
    for pattern in (r"where\s+rownum\s*<=\s*(\d+)", r"set\s+rowcount\s+(\d+)", r"\bFIRST\s+(\d+)\b"):
        if match := re.search(pattern, sql, re.IGNORECASE):
            rowcount = int(match.group(1))
            break
    lines = []
    for line in sql.split("\n"):
        line = line.strip()
        if line and not line.startswith("--") and line.lower() not in ("go", ""):
            if line.lower().startswith("set rowcount") or line.lower().startswith("where rownum"):
                continue
            lines.append(line)
    cleaned = "\n".join(lines)
    cleaned = re.sub(r"interval\s+'([^']+)'\s+(day|month|year)\s*\(\d+\)", r"interval '\1' \2", cleaned)
    cleaned = re.sub(r"date\s+'([^']+)'\s*-\s*interval", r"date '\1' - interval", cleaned)
    cleaned = re.sub(r";\s*where\s+rownum\s*<=\s*-?\d+;?\s*$", ";", cleaned, flags=re.IGNORECASE | re.MULTILINE)
    if rowcount and rowcount > 0:
        cleaned = cleaned.rstrip(";").rstrip()
        cleaned = f"{cleaned}\nLIMIT {rowcount};"
    return cleaned


def split_tpcds_statements(text: str) -> list[str]:
    trimmed = text.strip()
    statements: list[str] = []
    start = 0
    at = 0
    length = len(trimmed)
    while at < length:
        if trimmed[at] == ";" and at + 1 < length and trimmed[at + 1] == "\n":
            after = at + 1
            while after < length and trimmed[after] == "\n":
                after += 1
            if after < length and not trimmed[after].isspace():
                chunk = trimmed[start : at + 1].strip()
                if chunk:
                    statements.append(chunk)
                start = after
                at = after
                continue
        at += 1
    tail = trimmed[start:].strip()
    if tail:
        statements.append(tail)
    return statements


def iter_corpus_records(corpus: Path, stem: str):
    shards = sorted(corpus.glob(f"{stem}-*.jsonl.gz"))
    if not shards:
        raise ValueError(f"no corpus shards found for {stem!r} under {corpus}")
    for shard in shards:
        with gzip.open(shard, "rt", encoding="utf-8") as handle:
            for line in handle:
                yield json.loads(line)


def verify_dist_notice(dist_path: Path, notice_path: Path) -> None:
    if not dist_path.is_file():
        raise ValueError(f"distribution archive does not exist: {dist_path}")
    if not notice_path.is_file():
        raise ValueError(f"reference notice file does not exist: {notice_path}")

    expected = notice_path.read_bytes().replace(b"\r\n", b"\n")
    name = dist_path.name
    if name.endswith(".whl"):
        with zipfile.ZipFile(dist_path) as archive:
            metadata_entries = [
                entry for entry in archive.namelist() if entry.endswith(".dist-info/METADATA") and entry.count("/") == 1
            ]
            if len(metadata_entries) != 1:
                raise ValueError(f"expected one .dist-info/METADATA in {name}, found {metadata_entries!r}")
            dist_info = metadata_entries[0].removesuffix("METADATA")
            metadata = archive.read(metadata_entries[0])
            notice_member = dist_info + "licenses/THIRD_PARTY_LICENSES"
            try:
                actual = archive.read(notice_member)
            except KeyError as exc:
                raise ValueError(f"missing {notice_member} in {name}") from exc
    elif name.endswith(".tar.gz"):
        with tarfile.open(dist_path, "r:gz") as archive:
            pkg_info_members = [
                member for member in archive.getnames() if member.endswith("/PKG-INFO") and member.count("/") == 1
            ]
            if len(pkg_info_members) != 1:
                raise ValueError(f"expected one <root>/PKG-INFO in {name}, found {pkg_info_members!r}")
            root = pkg_info_members[0].removesuffix("PKG-INFO")
            metadata_file = archive.extractfile(pkg_info_members[0])
            if metadata_file is None:
                raise ValueError(f"could not read {pkg_info_members[0]} in {name}")
            metadata = metadata_file.read()
            notice_member = root + "THIRD_PARTY_LICENSES"
            try:
                notice_file = archive.extractfile(notice_member)
            except KeyError as exc:
                raise ValueError(f"missing {notice_member} in {name}") from exc
            if notice_file is None:
                raise ValueError(f"could not read {notice_member} in {name}")
            actual = notice_file.read()
    else:
        raise ValueError(f"unsupported distribution archive format: {name}")

    fields = BytesParser().parsebytes(metadata)
    if fields.get("Name") != "benchbox-datagen" or not fields.get("Version"):
        raise ValueError(f"unexpected distribution metadata in {name}: Name={fields.get('Name')!r}, Version={fields.get('Version')!r}")

    normalized = actual.replace(b"\r\n", b"\n")
    if normalized != expected:
        raise ValueError(f"THIRD_PARTY_LICENSES in {name} does not match {notice_path}")

    decoded = normalized.decode("utf-8")
    for marker in REQUIRED_TPC_NOTICE_MARKERS:
        if marker not in decoded:
            raise ValueError(f"required TPC legal notice marker missing ({marker!r}) in {name}")


def verify_smoke() -> None:
    import benchbox_datagen

    tpch_tables = benchbox_datagen.table_names("tpch")
    expected_tpch = ["nation", "region", "part", "supplier", "partsupp", "customer", "orders", "lineitem"]
    if tpch_tables != expected_tpch:
        raise AssertionError(f"unexpected tpch tables: {tpch_tables}")
    tpcds_tables = benchbox_datagen.table_names("tpcds")
    if len(tpcds_tables) != 24:
        raise AssertionError(f"expected 24 tpcds tables, got {len(tpcds_tables)}")
    stream = benchbox_datagen.generate_table("tpch", "nation", 1.0)
    if not hasattr(stream, "__arrow_c_stream__"):
        raise AssertionError("generate_table stream is missing __arrow_c_stream__")
    if benchbox_datagen.row_counts("tpch", 0.01)["lineitem"] != 60_175:
        raise AssertionError("unexpected tpch SF 0.01 lineitem row count")
    if benchbox_datagen.row_counts("tpcds", 1.0)["store_sales"] != 2_880_404:
        raise AssertionError("unexpected tpcds SF 1.0 store_sales row count")


def verify_tpch_data(data_dir: Path) -> None:
    import benchbox_datagen

    golden = json.loads((data_dir / "tpch_dbgen_sha256.json").read_text(encoding="utf-8"))
    expected = golden["0.01"]

    for threads in (1, None):
        with tempfile.TemporaryDirectory(prefix=f"benchbox-tpch-t{threads}-") as tmp:
            stats = benchbox_datagen.write_tables("tpch", 0.01, tmp, format="tbl", threads=threads)
            observed = {stat.table: sha256_file(stat.path) for stat in stats}
            if observed != expected:
                mismatches = {
                    k: (observed.get(k), expected.get(k))
                    for k in sorted(set(expected) | set(observed))
                    if observed.get(k) != expected.get(k)
                }
                raise AssertionError(f"tpch SF 0.01 tbl mismatch (threads={threads}): {mismatches}")

    parquet_hashes: list[dict[str, str]] = []
    for threads in (1, None):
        with tempfile.TemporaryDirectory(prefix=f"benchbox-tpch-pq-t{threads}-") as tmp:
            stats = benchbox_datagen.write_tables("tpch", 0.01, tmp, format="parquet", threads=threads)
            parquet_hashes.append({stat.table: sha256_file(stat.path) for stat in stats})
    if parquet_hashes[0] != parquet_hashes[1] or set(parquet_hashes[0]) != set(expected):
        raise AssertionError("tpch SF 0.01 parquet output depends on thread count")


def verify_tpcds_data(data_dir: Path) -> None:
    import benchbox_datagen

    golden = json.loads((data_dir / "tpcds_dsdgen_sha256.json").read_text(encoding="utf-8"))
    for scale_key, thread_counts in (("0.01", (1, None)), ("1", (None,))):
        expected = golden[scale_key]
        for threads in thread_counts:
            with tempfile.TemporaryDirectory(prefix=f"benchbox-tpcds-{scale_key}-t{threads}-") as tmp:
                stats = benchbox_datagen.write_tables("tpcds", float(scale_key), tmp, format="tbl", threads=threads)
                observed = {stat.table: sha256_file(stat.path) for stat in stats}
                if observed != expected:
                    mismatches = {
                        k: (observed.get(k), expected.get(k))
                        for k in sorted(set(expected) | set(observed))
                        if observed.get(k) != expected.get(k)
                    }
                    raise AssertionError(f"tpcds SF {scale_key} tbl mismatch (threads={threads}): {mismatches}")


def verify_tpch_queries(checkout: Path, random_limit: int) -> tuple[int, int, int]:
    import benchbox_datagen

    corpus = checkout / "tests/fixtures/tpc_query_corpus"
    templates = checkout / "benchbox/_binaries/tpc-h/templates"
    distributions = (templates / "dists.dss").read_text(encoding="utf-8")
    queries = {
        query: (templates / ("variants" if query == "15a" else "queries") / f"{query}.sql").read_text(encoding="utf-8")
        for query in TPCH_QUERIES
    }

    named_checked = 0
    timeouts_seen: set[tuple[str, int | None]] = set()
    for case in iter_corpus_records(corpus, "tpch_named"):
        if case.get("s") == "timeout":
            try:
                benchbox_datagen.generate_query(
                    "tpch",
                    case["q"],
                    queries[case["q"]],
                    distributions,
                    case["sf"],
                    seed=case["seed"],
                    default_params=case["seed"] is None,
                )
            except ValueError as exc:
                if "does not terminate" not in str(exc):
                    raise AssertionError(f"unexpected error for timeout case {case}: {exc}") from exc
                timeouts_seen.add((case["q"], case["seed"]))
                continue
            raise AssertionError(f"expected ValueError for timeout case {case}")

        text, params = benchbox_datagen.generate_query(
            "tpch",
            case["q"],
            queries[case["q"]],
            distributions,
            case["sf"],
            seed=case["seed"],
            default_params=case["seed"] is None,
        )
        if params != case["p"]:
            raise AssertionError(f"tpch_named params mismatch for {case}: got {params}")
        got_hash = sha256_text(clean_tpch_sql(text))
        if got_hash != case["h"]:
            raise AssertionError(f"tpch_named SQL digest mismatch for {case}: got {got_hash}")
        named_checked += 1

    if not {("7", 0), ("12", 0)}.issubset(timeouts_seen):
        raise AssertionError(f"expected seed-0 Q7 and Q12 timeout errors, saw {sorted(timeouts_seen)}")

    random_checked = 0
    for record in iter_corpus_records(corpus, "tpch_random"):
        if random_checked >= random_limit:
            break
        sha = hashlib.sha256()
        for query in TPCH_QUERIES:
            text, params = benchbox_datagen.generate_query(
                "tpch",
                query,
                queries[query],
                distributions,
                1.0,
                seed=record["seed"],
                default_params=False,
            )
            if params != record["p"][query]:
                raise AssertionError(f"tpch_random params mismatch seed={record['seed']} q={query}")
            sha.update(f"{query}\n{clean_tpch_sql(text)}\n".encode("utf-8"))
        if sha.hexdigest() != record["h"]:
            raise AssertionError(f"tpch_random digest mismatch seed={record['seed']}")
        random_checked += 1

    if random_checked == 0:
        raise AssertionError("no tpch_random records verified")
    return named_checked, len(timeouts_seen), random_checked


def load_tpcds_template(templates_dir: Path, variants_dir: Path, query: str, scale: float) -> str:
    base, variant = (query[:-1], query[-1]) if query[-1] in "ab" else (query, None)
    multi_part = base in TPCDS_MULTI_PART and variant is not None
    name = f"query{base}.tpl" if multi_part else f"query{base}{variant or ''}.tpl"
    path = templates_dir / name
    if (variant and not multi_part and (variants_dir / name).exists()) or not path.exists():
        path = variants_dir / name
    text = path.read_text(encoding="utf-8")
    if scale < 1.0 and name == "query93.tpl":
        text = text.replace(TPCDS_REASON_OFFICIAL, TPCDS_REASON_OVERRIDE, 1)
    return text


def assert_expected_wrap(query_id: str, scale_factor: float, wrapped: bool, context: str) -> bool:
    expected_wrap = (query_id, float(scale_factor)) in EXPECTED_TPCDS_WRAPS
    if wrapped != expected_wrap:
        raise AssertionError(
            f"{context}: wrapped={wrapped} does not match expected_wrap={expected_wrap} "
            f"for q={query_id} sf={scale_factor}"
        )
    return expected_wrap


def verify_tpcds_queries(
    checkout: Path,
    single_limit: int,
    stream_template_limit: int,
    explicit_limit: int,
) -> dict[str, int]:
    import benchbox_datagen

    corpus = checkout / "tests/fixtures/tpc_query_corpus"
    tpcds_dir = checkout / "benchbox/_binaries/tpc-ds"
    templates_dir = tpcds_dir / "templates/query_templates"
    variants_dir = tpcds_dir / "templates/query_variants"
    dialect = (templates_dir / "netezza.tpl").read_text(encoding="utf-8")
    idx = (tpcds_dir / "linux-x86_64/tpcds.idx").read_bytes()

    _, _, wrapped_sf1 = benchbox_datagen.generate_query(
        "tpcds", "46", load_tpcds_template(templates_dir, variants_dir, "46", 1.0), idx, 1.0, seed=1, dialect_text=dialect
    )
    _, _, wrapped_sf100 = benchbox_datagen.generate_query(
        "tpcds", "46", load_tpcds_template(templates_dir, variants_dir, "46", 100.0), idx, 100.0, seed=1, dialect_text=dialect
    )
    if not wrapped_sf1 or wrapped_sf100:
        raise AssertionError(f"unexpected wrapped flags for Q46: sf1={wrapped_sf1}, sf100={wrapped_sf100}")

    single_checked = 0
    for record in iter_corpus_records(corpus, "tpcds_single"):
        if record.get("s"):
            continue
        if single_checked >= single_limit:
            break
        text, params, wrapped = benchbox_datagen.generate_query(
            "tpcds",
            record["q"],
            load_tpcds_template(templates_dir, variants_dir, record["q"], record["sf"]),
            idx,
            record["sf"],
            seed=record["seed"],
            dialect_text=dialect,
        )
        expected_wrap = assert_expected_wrap(
            record["q"], record["sf"], wrapped, f"tpcds_single seed={record['seed']}"
        )
        if not expected_wrap:
            if sha256_text(text) != record["h"]:
                raise AssertionError(f"tpcds_single digest mismatch: {record['q']} seed={record['seed']} sf={record['sf']}")
            if params != record["p"]:
                raise AssertionError(f"tpcds_single params mismatch: {record['q']} seed={record['seed']} sf={record['sf']}")
            single_checked += 1

    stream_template_checked = 0
    for record in iter_corpus_records(corpus, "tpcds_stream_template"):
        if stream_template_checked >= stream_template_limit:
            break
        text, params, wrapped = benchbox_datagen.generate_query(
            "tpcds",
            record["q"],
            load_tpcds_template(templates_dir, variants_dir, record["q"], 1.0),
            idx,
            1.0,
            seed=record["seed"],
            stream=record["stream"],
            dialect_text=dialect,
        )
        expected_wrap = assert_expected_wrap(
            record["q"], 1.0, wrapped, f"tpcds_stream_template seed={record['seed']} stream={record['stream']}"
        )
        if not expected_wrap:
            if sha256_text(text) != record["h"]:
                raise AssertionError(
                    f"tpcds_stream_template digest mismatch: q={record['q']} seed={record['seed']} stream={record['stream']}"
                )
            if params != record["p"]:
                raise AssertionError(
                    f"tpcds_stream_template params mismatch: q={record['q']} seed={record['seed']} stream={record['stream']}"
                )
            stream_template_checked += 1

    stream_names = [
        line for line in (templates_dir / "templates.lst").read_text(encoding="utf-8").splitlines()
        if line and not line.startswith("--")
    ]
    stream_all_records: list[dict] = []
    target_key: tuple[int | None, float] | None = None
    for record in iter_corpus_records(corpus, "tpcds_stream_all"):
        key = (record["seed"], record["sf"])
        if target_key is None:
            target_key = key
        if key == target_key and record["stream"] in (0, 1):
            stream_all_records.append(record)
            if len(stream_all_records) == 2:
                break
    if len(stream_all_records) != 2 or target_key is None:
        raise AssertionError("could not find streams 0 and 1 in tpcds_stream_all corpus")

    stream_seed, stream_sf = target_key
    stream_templates = [
        (
            name,
            (templates_dir / name).read_text(encoding="utf-8").replace(TPCDS_REASON_OFFICIAL, TPCDS_REASON_OVERRIDE, 1)
            if stream_sf < 1.0 and name == "query93.tpl"
            else (templates_dir / name).read_text(encoding="utf-8"),
        )
        for name in stream_names
    ]
    log, generated_streams = benchbox_datagen.generate_tpcds_streams(
        stream_templates, dialect, idx, stream_sf, seed=stream_seed, streams=2
    )
    if [stream_index for stream_index, _ in generated_streams] != [0, 1]:
        raise AssertionError("generate_tpcds_streams did not return streams [0, 1]")
    if not log.startswith("BEGIN STREAM 0\nTemplate: "):
        raise AssertionError("generate_tpcds_streams log header mismatch")

    stream_statements_checked = 0
    by_stream = {record["stream"]: record for record in stream_all_records}
    for stream_index, generated_queries in generated_streams:
        record = by_stream[stream_index]
        if len(generated_queries) != 99:
            raise AssertionError(f"expected 99 queries in stream {stream_index}, got {len(generated_queries)}")
        order: list[str] = []
        cursor = 0
        expected_hashes = record["h"]
        expected_templates = record["templates"]
        for position, (template_name, text, params, wrapped) in enumerate(generated_queries):
            query_id = template_name.removeprefix("query").removesuffix(".tpl")
            statements = split_tpcds_statements(text)
            if query_id in TPCDS_MULTI_PART:
                order.extend((f"{query_id}a", f"{query_id}b"))
            else:
                order.append(query_id)
            expected_id, expected_params = expected_templates[position]
            if expected_id != query_id:
                raise AssertionError(
                    f"tpcds_stream_all template mismatch stream={stream_index} pos={position}: "
                    f"got {query_id}, want {expected_id}"
                )
            expected_wrap = assert_expected_wrap(
                query_id, stream_sf, wrapped, f"tpcds_stream_all stream={stream_index}"
            )
            if not expected_wrap:
                for offset, statement in enumerate(statements):
                    want = expected_hashes[cursor + offset]
                    if want is not None and sha256_text(statement) != want:
                        raise AssertionError(f"tpcds_stream_all digest mismatch stream={stream_index} q={query_id}")
                    stream_statements_checked += 1
                if isinstance(expected_params, dict) and dict(params) != expected_params:
                    raise AssertionError(f"tpcds_stream_all params mismatch stream={stream_index} q={query_id}")
            cursor += len(statements)
        if order != record["order"] or cursor != len(expected_hashes):
            raise AssertionError(f"tpcds_stream_all order/count mismatch stream={stream_index}")

    explicit_checked = 0
    for record in iter_corpus_records(corpus, "tpcds_explicit"):
        if explicit_checked >= explicit_limit:
            break
        tpl = load_tpcds_template(templates_dir, variants_dir, record["q"], record["sf"])
        param_pairs = list(record["p"].items())
        text, _, _ = benchbox_datagen.generate_query(
            "tpcds",
            record["q"],
            tpl,
            idx,
            record["sf"],
            seed=record["seed"],
            dialect_text=dialect,
            parameters=param_pairs,
        )
        if sha256_text(text) != record["h"]:
            raise AssertionError(f"tpcds_explicit digest mismatch: q={record['q']} seed={record['seed']} sf={record['sf']}")
        if record.get("h_alt") is not None:
            alt_text, _, _ = benchbox_datagen.generate_query(
                "tpcds",
                record["q"],
                tpl,
                idx,
                record["sf"],
                seed=99,
                dialect_text=dialect,
                parameters=param_pairs,
            )
            if sha256_text(alt_text) != record["h_alt"]:
                raise AssertionError(f"tpcds_explicit alt-seed digest mismatch: q={record['q']}")
        explicit_checked += 1

    if (
        single_checked == 0
        or stream_template_checked == 0
        or stream_statements_checked == 0
        or explicit_checked == 0
    ):
        raise AssertionError("TPC-DS corpus replay checked zero records")
    return {
        "single": single_checked,
        "stream_template": stream_template_checked,
        "stream_all_statements": stream_statements_checked,
        "explicit": explicit_checked,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dist", type=Path, help="Built .whl or .tar.gz archive to validate for THIRD_PARTY_LICENSES")
    parser.add_argument(
        "--notice",
        type=Path,
        default=ROOT / "THIRD_PARTY_LICENSES",
        help="Path to the repository THIRD_PARTY_LICENSES file",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=ROOT / "tests" / "data",
        help="Directory containing committed golden SHA-256 JSON files",
    )
    parser.add_argument(
        "--benchbox-checkout",
        type=Path,
        default=Path(os.environ["BENCHBOX_CHECKOUT"]) if os.environ.get("BENCHBOX_CHECKOUT") else None,
        help="Path to BenchBox checkout with query corpus, templates, and tpcds.idx",
    )
    parser.add_argument(
        "--dist-only",
        action="store_true",
        help="Only validate the distribution archive licence notice and exit",
    )
    parser.add_argument("--tpch-random-limit", type=int, default=50)
    parser.add_argument("--tpcds-single-limit", type=int, default=250)
    parser.add_argument("--tpcds-stream-template-limit", type=int, default=200)
    parser.add_argument("--tpcds-explicit-limit", type=int, default=200)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    started = time.monotonic()

    if args.dist_only:
        if args.dist is None:
            raise ValueError("--dist is required with --dist-only")
        verify_dist_notice(args.dist, args.notice)
        print(f"OK dist notice: {args.dist.name} ({time.monotonic() - started:.2f}s)")
        return 0

    if args.dist is not None:
        verify_dist_notice(args.dist, args.notice)
        print(f"OK dist notice: {args.dist.name}")

    t0 = time.monotonic()
    verify_smoke()
    print(f"OK smoke + PyCapsule interface ({time.monotonic() - t0:.2f}s)")

    t0 = time.monotonic()
    verify_tpch_data(args.data_dir)
    print(f"OK TPC-H SF 0.01 tbl (threads=1, default) + parquet determinism ({time.monotonic() - t0:.2f}s)")

    t0 = time.monotonic()
    verify_tpcds_data(args.data_dir)
    print(f"OK TPC-DS SF 0.01 & SF 1.0 tbl (all 24 tables each) ({time.monotonic() - t0:.2f}s)")

    if args.benchbox_checkout is None:
        raise ValueError("BENCHBOX_CHECKOUT or --benchbox-checkout is required for query corpus replay")

    t0 = time.monotonic()
    named_count, timeout_count, random_count = verify_tpch_queries(args.benchbox_checkout, args.tpch_random_limit)
    print(
        f"OK TPC-H query corpus: {named_count} named + {timeout_count} seed-0 timeouts + {random_count} random seeds "
        f"({time.monotonic() - t0:.2f}s)"
    )

    t0 = time.monotonic()
    tpcds_counts = verify_tpcds_queries(
        args.benchbox_checkout,
        args.tpcds_single_limit,
        args.tpcds_stream_template_limit,
        args.tpcds_explicit_limit,
    )
    print(
        "OK TPC-DS query corpus: "
        f"{tpcds_counts['single']} single, {tpcds_counts['stream_template']} stream-template, "
        f"{tpcds_counts['stream_all_statements']} stream-all statements, {tpcds_counts['explicit']} explicit "
        f"({time.monotonic() - t0:.2f}s)"
    )

    print(f"ALL CHECKS PASSED ({time.monotonic() - started:.2f}s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
