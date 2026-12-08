#!/usr/bin/env python3
"""Compares the native TPC-DS OBT with the BenchBox DuckDB build it replaces.

For every dimension mode and channel subset the tool generates the TPC-DS source files once per scale factor with the
installed `benchbox_datagen`, runs the reference `TPCDSOBTTransformer` (imported from a BenchBox checkout at the pinned
commit, unmodified) over them, runs the native generator, and compares:

* Parquet: the DuckDB column names and types, the Parquet physical schema, the manifest counts, and a two-way
  `EXCEPT ALL` of every row (run in `sale_id` ranges per channel so it fits in memory; the ranges partition the table).
* Delimited: a two-way `EXCEPT ALL` of the MD5 of every line (a line is a row, so equal multisets of line digests are
  equal multisets of rows, byte for byte), and at small scale also the field-by-field `EXCEPT ALL` of the parsed rows.

At scale factor 10 (`--large`) the output is too big to keep or to compare row by row, so the reference is built once per
mode for all channels and every subset is compared with the reference rows of its channels: the Parquet files by a
two-way `EXCEPT ALL` of (channel, sale_id, item_sk, hash of the whole row) -- the key is unique, so two different rows
can only pass by a 64-bit hash collision -- and the delimited output by the first 64 bits of the MD5 of every line, with the reference
exported zstd-compressed and the native output streamed through a pipe, so neither is ever stored uncompressed.

The reference exports both formats from one build: the transformer's `_export_table` is extended to also write the other
format, everything else runs as shipped. A difference stops the run after naming the column, channel and first row.

Usage: oracle_tpcds_obt.py --benchbox PATH --scale 0.01 --work DIR --json OUT [--modes full,minimal]
       [--subsets all|store,web+catalog,...] [--keep] [--golden-dir tests/data]
"""

import argparse
import hashlib
import itertools
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

import duckdb

TABLE = "tpcds_sales_returns_obt"
CHANNELS = ("store", "web", "catalog")
BLOB = "54ea28c0a6dc9e689d9c45d68fb3be927f0f3467"
LIBRARY_ROOT = Path(__file__).resolve().parent.parent
SNAPSHOT = LIBRARY_ROOT / "crates/benchbox-datagen-core/src/tpcds_obt/schema_snapshot.txt"
PART_ROWS = 300_000


def subsets(spec):
    if spec == "all":
        return [list(c) for n in (3, 2, 1) for c in itertools.combinations(CHANNELS, n)]
    return [part.split("+") for part in spec.split(",")]


def snapshot_columns(mode):
    columns = []
    for line in SNAPSHOT.read_text().splitlines():
        if line.startswith("#") or not line.strip():
            continue
        row_mode, _, name, sql_type, _ = line.split()
        if row_mode == mode:
            columns.append((name, sql_type))
    return columns


def load_reference(benchbox, large=False):
    sys.path.insert(0, str(benchbox))
    import benchbox.core.tpcds_obt.etl.transformer as transformer

    loaded = Path(transformer.__file__).resolve()
    if benchbox.resolve() not in loaded.parents:
        raise SystemExit(f"reference transformer comes from {loaded}, not from {benchbox}")
    blob = hashlib.sha1(b"blob %d\0" % loaded.stat().st_size + loaded.read_bytes()).hexdigest()
    if blob != BLOB:
        raise SystemExit(f"reference transformer blob is {blob}, expected {BLOB}")

    class BothFormats(transformer.TPCDSOBTTransformer):
        """The shipped transformer, which also writes the other export format from the same table."""

        def _export_table(self, conn, output_path, output_format):
            super()._export_table(conn, output_path, output_format)
            if large:
                # The reference's own COPY, with its output compressed.
                target = output_path.with_suffix(".dat.zst")
                conn.execute(
                    f"COPY {transformer.OBT_TABLE_NAME} TO '{target}' "
                    "(DELIMITER '|', HEADER FALSE, NULL '', COMPRESSION zstd)"
                )
                return
            other = "dat" if output_format == "parquet" else "parquet"
            super()._export_table(conn, output_path.with_suffix(f".{other}"), other)

    return BothFormats


def run_reference(transformer_class, source_dir, out_dir, mode, channels, scale):
    start = time.monotonic()
    result = transformer_class().transform(
        source_dir, out_dir, mode=mode, channels=channels, output_format="parquet", scale_factor=scale
    )
    manifest = json.loads(Path(result["manifest"]).read_text())
    return manifest, time.monotonic() - start


def run_native(benchbox_datagen, scale, out_dir, mode, channels, fmt, threads=None):
    start = time.monotonic()
    benchbox_datagen.write_source_files(
        "tpcds_obt", scale, out_dir, threads,
        {"dimension_mode": mode, "channels": channels, "format": fmt},
    )
    manifest = json.loads((out_dir / f"{TABLE}_manifest.json").read_text())
    return manifest, time.monotonic() - start


ROW_GROUP_ROWS = 122_880
PART_ROW_GROUPS = 400
REFERENCE_MEMORY_LIMIT = "4GB"


def check_parts(con, out_dir, manifest):
    """Each Parquet part on its own: the files on disk are exactly the manifest's, in the library's `.N` naming (or the
    plain name for one part), each part's rows and row groups are as listed, every part but the last holds exactly
    PART_ROW_GROUPS full row groups, and the parts add up to the manifest's rows."""
    listed = manifest["output_files"]
    names = [entry["file"] for entry in listed]
    base = manifest["output_file"]
    expected_names = [base] if len(names) == 1 else [f"{base}.{i}" for i in range(1, len(names) + 1)]
    on_disk = sorted(p.name for p in out_dir.glob(f"{TABLE}.parquet*"))
    out = {"files": names, "names_ok": names == expected_names and on_disk == sorted(names), "parts": []}
    ok = out["names_ok"]
    for position, entry in enumerate(listed):
        path = out_dir / entry["file"]
        rows = con.execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0]
        sizes = [
            r[1]
            for r in con.execute(
                f"SELECT DISTINCT row_group_id, row_group_num_rows FROM parquet_metadata('{path}') ORDER BY 1"
            ).fetchall()
        ]
        last = position == len(listed) - 1
        part_ok = (
            rows == entry["rows"]
            and path.stat().st_size == entry["bytes"]
            and sum(sizes) == rows
            and all(size == ROW_GROUP_ROWS for size in sizes[:-1])
            and 0 < sizes[-1] <= ROW_GROUP_ROWS
            and (len(sizes) <= PART_ROW_GROUPS if last else len(sizes) == PART_ROW_GROUPS)
        )
        out["parts"].append({"file": entry["file"], "rows": rows, "row_groups": len(sizes), "pass": bool(part_ok)})
        ok &= part_ok
    out["union_rows_ok"] = sum(p["rows"] for p in out["parts"]) == manifest["rows_total"]
    out["file_size_ok"] = sum(e["bytes"] for e in listed) == manifest["file_size_bytes"]
    out["pass"] = bool(ok and out["union_rows_ok"] and out["file_size_ok"])
    return out


def connect(work):
    con = duckdb.connect()
    con.execute("SET memory_limit='5GB'")
    con.execute(f"SET temp_directory='{work / 'duck-spill'}'")
    con.execute("SET preserve_insertion_order=false")
    return con


def first_difference(con, ref, nat, channel, low, high, columns):
    """The first differing column and row of two tables that fail EXCEPT ALL."""
    where = f"channel='{channel}' AND sale_id BETWEEN {low} AND {high}"
    found = []
    for name, _ in columns:
        select = f'SELECT sale_id, item_sk, "{name}" AS value FROM read_parquet(\'%s\') WHERE {where}'
        rows = con.execute(
            f"SELECT sale_id, item_sk FROM (({select % ref}) EXCEPT ALL ({select % nat})) ORDER BY 1, 2 LIMIT 1"
        ).fetchall()
        if rows:
            found.append({"column": name, "channel": channel, "first_row": {"sale_id": rows[0][0], "item_sk": rows[0][1]}})
            if len(found) == 5:
                break
    return found


def compare_parquet(con, ref, nat, channels, columns):
    out = {"types_equal": None, "physical_schema_differences": [], "except_all": {}}
    describe = "DESCRIBE SELECT * FROM read_parquet('%s')"
    ref_types = [(r[0], r[1]) for r in con.execute(describe % ref).fetchall()]
    nat_types = [(r[0], r[1]) for r in con.execute(describe % nat).fetchall()]
    out["types_equal"] = ref_types == nat_types
    out["column_count"] = len(ref_types)
    if not out["types_equal"]:
        out["type_differences"] = [
            {"position": i + 1, "reference": a, "native": b}
            for i, (a, b) in enumerate(itertools.zip_longest(ref_types, nat_types))
            if a != b
        ][:20]
    physical = (
        "SELECT name, type, repetition_type, converted_type, scale, precision "
        "FROM parquet_schema('%s') WHERE type IS NOT NULL"
    )

    def normalised(row):
        # DuckDB also annotates INT32 columns with the legacy INT_32; that is the same logical type as a bare INT32.
        name, physical_type, repetition, converted, scale, precision = row
        return (name, physical_type, repetition, None if converted == "INT_32" else converted, scale, precision)

    ref_phys = [normalised(r) for r in con.execute(physical % ref).fetchall()]
    nat_phys = [normalised(r) for r in con.execute(physical % nat).fetchall()]
    differences, reference_only_required = [], []
    for a, b in itertools.zip_longest(ref_phys, nat_phys):
        if a == b:
            continue
        if a and b and a[0] == b[0] and a[1] == b[1] and a[3:] == b[3:] and (a[2], b[2]) == ("REQUIRED", "OPTIONAL"):
            reference_only_required.append(a[0])
        else:
            differences.append({"column": (a or b)[0], "reference": list(a[1:]) if a else None, "native": list(b[1:]) if b else None})
    out["physical_schema_differences"] = differences
    # DuckDB marks a column required when its table holds no NULL in it, so each such column must be NULL-free in
    # the reference data (the native file keeps it optional because its writer cannot know that in advance).
    out["reference_required_only"] = {"columns": len(reference_only_required), "all_null_free": True}
    for name in reference_only_required:
        nulls = con.execute(f"SELECT count(*) FROM read_parquet('{ref}') WHERE \"{name}\" IS NULL").fetchone()[0]
        if nulls:
            out["reference_required_only"]["all_null_free"] = False
            out["physical_schema_differences"].append({"column": name, "reference": "REQUIRED but holds NULLs", "native": None})
    for channel in channels:
        low, high, count = con.execute(
            f"SELECT min(sale_id), max(sale_id), count(*) FROM read_parquet('{ref}') WHERE channel='{channel}'"
        ).fetchone()
        native_count = con.execute(
            f"SELECT count(*) FROM read_parquet('{nat}') WHERE channel='{channel}'"
        ).fetchone()[0]
        record = {"reference_rows": count, "native_rows": native_count, "forward": 0, "backward": 0, "parts": 0}
        out["except_all"][channel] = record
        if count == 0:
            continue
        parts = max(1, -(-count // PART_ROWS))
        width = (high - low + 1 + parts - 1) // parts
        for part in range(parts):
            a, b = low + part * width, min(high, low + (part + 1) * width - 1)
            where = f"channel='{channel}' AND sale_id BETWEEN {a} AND {b}"
            side = "SELECT * FROM read_parquet('%s') WHERE " + where
            record["forward"] += con.execute(
                f"SELECT count(*) FROM (({side % ref}) EXCEPT ALL ({side % nat}))"
            ).fetchone()[0]
            record["backward"] += con.execute(
                f"SELECT count(*) FROM (({side % nat}) EXCEPT ALL ({side % ref}))"
            ).fetchone()[0]
            record["parts"] += 1
            if record["forward"] or record["backward"]:
                record["first_differences"] = first_difference(con, ref, nat, channel, a, b, columns)
                break
    return out


def line_digests(path):
    return (
        f"SELECT md5(line) AS digest FROM read_csv('{path}', columns={{'line': 'VARCHAR'}}, delim='{chr(1)}', "
        "quote='', escape='', header=false, strict_mode=false, max_line_size=16777216)"
    )


def compare_dat(con, ref, nat, columns, fields):
    out = {"lines": {}, "fields": None}
    for name, path in (("ref_digests", ref), ("nat_digests", nat)):
        con.execute(f"CREATE OR REPLACE TEMP TABLE {name} AS {line_digests(path)}")
    count = lambda sql: con.execute(f"SELECT count(*) FROM ({sql})").fetchone()[0]
    out["lines"] = {
        "reference_rows": count("SELECT * FROM ref_digests"),
        "native_rows": count("SELECT * FROM nat_digests"),
        "forward": count("SELECT * FROM ref_digests EXCEPT ALL SELECT * FROM nat_digests"),
        "backward": count("SELECT * FROM nat_digests EXCEPT ALL SELECT * FROM ref_digests"),
    }
    con.execute("DROP TABLE ref_digests")
    con.execute("DROP TABLE nat_digests")
    if fields:
        names = ", ".join(f"'{n}': 'VARCHAR'" for n, _ in columns)
        read = (
            "SELECT * FROM read_csv('%s', columns={" + names + "}, delim='|', quote='\"', escape='\"', "
            "header=false, nullstr='', max_line_size=16777216)"
        )
        out["fields"] = {
            "forward": con.execute(f"SELECT count(*) FROM (({read % ref}) EXCEPT ALL ({read % nat}))").fetchone()[0],
            "backward": con.execute(f"SELECT count(*) FROM (({read % nat}) EXCEPT ALL ({read % ref}))").fetchone()[0],
        }
    if out["lines"]["forward"] or out["lines"]["backward"]:
        out["first_difference"] = first_line_difference(con, ref, nat, columns)
    return out


def first_line_difference(con, ref, nat, columns):
    lines = lambda path: f"SELECT line FROM read_csv('{path}', columns={{'line': 'VARCHAR'}}, delim='{chr(1)}', quote='', escape='', header=false, max_line_size=16777216)"
    differing = con.execute(
        f"SELECT line FROM (({lines(ref)}) EXCEPT ALL ({lines(nat)})) ORDER BY line LIMIT 1"
    ).fetchone()
    if not differing:
        differing = con.execute(
            f"SELECT line FROM (({lines(nat)}) EXCEPT ALL ({lines(ref)})) ORDER BY line LIMIT 1"
        ).fetchone()
    line = differing[0]
    key = "|".join(line.split("|")[:3])
    other = con.execute(
        f"SELECT line FROM ({lines(nat)}) WHERE starts_with(line, ?) LIMIT 1", [key + "|"]
    ).fetchone()
    result = {"channel": line.split("|")[0], "sale_id": line.split("|")[1], "item_sk": line.split("|")[2]}
    if other:
        left, right = line.split("|"), other[0].split("|")
        for position, (x, y) in enumerate(zip(left, right)):
            if x != y:
                result.update(column=columns[position][0], reference=x, native=y)
                break
    return result


def channel_filter(channels):
    return "channel IN (" + ", ".join(f"'{c}'" for c in channels) + ")"


KEYED = "SELECT channel, sale_id, item_sk, hash(t) AS h FROM read_parquet('%s') t"


def prepare_reference_tables(con, ref_parquet, ref_zst, formats):
    """Scans the reference once: the keyed row hashes of the Parquet file, the MD5 of every line of the export."""
    if "parquet" in formats:
        con.execute(f"CREATE OR REPLACE TABLE ref_keys AS {KEYED % ref_parquet}")
    if "dat" in formats:
        con.execute(
            "CREATE OR REPLACE TABLE ref_lines AS SELECT split_part(line, '|', 1) AS channel, left(md5(line), 16) AS h "
            f"FROM read_csv('{ref_zst}', columns={{'line': 'VARCHAR'}}, delim='{chr(1)}', quote='', escape='', "
            "header=false, strict_mode=false, max_line_size=16777216)"
        )


def compare_parquet_hashed(con, ref, nat, channels):
    """Two-way EXCEPT ALL of (channel, sale_id, item_sk, hash of the row); the key is unique per row."""
    describe = "DESCRIBE SELECT * FROM read_parquet('%s')"
    ref_types = [(r[0], r[1]) for r in con.execute(describe % ref).fetchall()]
    nat_types = [(r[0], r[1]) for r in con.execute(describe % nat).fetchall()]
    wanted = channel_filter(channels)
    con.execute(f"CREATE OR REPLACE TEMP TABLE nat_keys AS {KEYED % nat}")
    count = lambda sql: con.execute(f"SELECT count(*) FROM ({sql})").fetchone()[0]
    ref_keys = f"SELECT * FROM ref_keys WHERE {wanted}"
    out = {
        "types_equal": ref_types == nat_types,
        "column_count": len(nat_types),
        "reference_rows": count(ref_keys),
        "native_rows": count("SELECT * FROM nat_keys"),
        "forward": count(f"{ref_keys} EXCEPT ALL SELECT * FROM nat_keys"),
        "backward": count(f"SELECT * FROM nat_keys EXCEPT ALL {ref_keys}"),
        "with_returns": con.execute(
            f"SELECT count(*) FROM read_parquet('{nat}') WHERE has_return = 'Y'"
        ).fetchone()[0],
        "reference_with_returns": con.execute(
            f"SELECT count(*) FROM read_parquet('{ref}') WHERE has_return = 'Y' AND {wanted}"
        ).fetchone()[0],
    }
    if out["forward"] or out["backward"]:
        names = [r[0] for r in con.execute(describe % nat).fetchall()]
        mismatched = con.execute(
            "SELECT r.channel, r.sale_id, r.item_sk FROM ref_keys r JOIN nat_keys n USING (channel, sale_id, item_sk) "
            "WHERE r.h <> n.h ORDER BY 1, 2, 3 LIMIT 1"
        ).fetchone()
        out["first_difference"] = {"key": mismatched, "columns": []}
        if mismatched:
            key = f"channel='{mismatched[0]}' AND sale_id={mismatched[1]} AND item_sk={mismatched[2]}"
            for name in names:
                one = "SELECT \"%s\" FROM read_parquet('%s') WHERE " % (name, "%s") + key
                a = con.execute(one % ref).fetchall()
                b = con.execute(one % nat).fetchall()
                if a != b:
                    out["first_difference"]["columns"].append({"column": name, "reference": str(a), "native": str(b)})
    con.execute("DROP TABLE nat_keys")
    return out


def stream_native_dat(benchbox_datagen, scale, out_dir, mode, channels, digest_file, threads=None):
    """Runs the native delimited writer into a pipe and writes (channel, md5) of every line to `digest_file`."""
    import os
    import threading

    out_dir.mkdir(parents=True, exist_ok=True)
    pipe = out_dir / f"{TABLE}.dat"
    os.mkfifo(pipe)
    counts = {"lines": 0, "bytes": 0}

    def drain():
        with open(pipe, "rb", buffering=1 << 20) as source, open(digest_file, "w") as sink:
            for line in source:
                counts["lines"] += 1
                counts["bytes"] += len(line)
                sink.write(f"{line[: line.index(b'|')].decode()},{hashlib.md5(line[:-1]).hexdigest()[:16]}\n")

    reader = threading.Thread(target=drain)
    reader.start()
    start = time.monotonic()
    try:
        benchbox_datagen.write_source_files(
            "tpcds_obt", scale, out_dir, threads, {"dimension_mode": mode, "channels": channels, "format": "dat"}
        )
    except BaseException:
        # A generator that failed before opening the pipe leaves the reader blocked in open(); a writer
        # that opens and closes it lets the reader see end of file.
        while reader.is_alive():
            try:
                os.close(os.open(pipe, os.O_WRONLY | os.O_NONBLOCK))
            except OSError:
                reader.join(0.05)
        raise
    finally:
        reader.join()
    manifest = json.loads((out_dir / f"{TABLE}_manifest.json").read_text())
    return manifest, time.monotonic() - start, counts


def compare_dat_streamed(con, native_digests, channels):
    """Two-way EXCEPT ALL of the MD5 of every line, per channel, against the compressed reference export."""
    con.execute(
        "CREATE OR REPLACE TEMP TABLE nat_lines AS SELECT * FROM read_csv("
        f"'{native_digests}', columns={{'channel': 'VARCHAR', 'h': 'VARCHAR'}}, header=false)"
    )
    count = lambda sql: con.execute(f"SELECT count(*) FROM ({sql})").fetchone()[0]
    ref_lines = f"SELECT * FROM ref_lines WHERE {channel_filter(channels)}"
    out = {
        "reference_rows": count(ref_lines),
        "native_rows": count("SELECT * FROM nat_lines"),
        "forward": count(f"{ref_lines} EXCEPT ALL SELECT * FROM nat_lines"),
        "backward": count(f"SELECT * FROM nat_lines EXCEPT ALL {ref_lines}"),
    }
    con.execute("DROP TABLE nat_lines")
    return out


def large_main(args, benchbox_datagen, transformer_class, source_dir, results):
    """One reference build per mode; every channel subset's native output is compared with its channels' rows."""
    failed = False
    for mode in args.modes.split(","):
        ref_dir = args.work / "reference"
        shutil.rmtree(ref_dir, ignore_errors=True)
        if not source_dir.exists():
            benchbox_datagen.write_tables("tpcds", args.scale, source_dir, format="tbl")
        start = time.monotonic()
        subprocess.run(
            [
                sys.executable, __file__, "--benchbox", str(args.benchbox), "--scale", str(args.scale), "--work",
                str(args.work), "--json", str(args.json), "--source-dir", str(source_dir), "--large",
                "--reference-child", mode,
            ],
            check=True,
        )
        ref_seconds = time.monotonic() - start
        reference_manifest = json.loads((ref_dir / f"{TABLE}_manifest.json").read_text())
        if not args.source_dir:
            # Only the reference reads the source files; they are regenerated for the next mode, so they do not
            # take disk beside the reference and native outputs during the comparison.
            shutil.rmtree(source_dir, ignore_errors=True)
        ref_parquet = ref_dir / f"{TABLE}.parquet"
        ref_zst = ref_dir / f"{TABLE}.dat.zst"
        con = connect(args.work)
        prepare_reference_tables(con, ref_parquet, ref_zst, args.formats.split(","))
        for channels in subsets(args.subsets):
            label = f"{mode}:{'+'.join(channels)}"
            record = {"mode": mode, "channels": channels, "reference_seconds": ref_seconds, "formats": {}}
            expected_by_channel = {c: reference_manifest["rows_by_channel"][c] for c in channels}
            if "parquet" in args.formats.split(","):
                nat_dir = args.work / "native"
                shutil.rmtree(nat_dir, ignore_errors=True)
                manifest, seconds = run_native(benchbox_datagen, args.scale, nat_dir, mode, channels, "parquet")
                # The union of the parts: the glob matches the plain name of one part or every `.N` part.
                outcome = compare_parquet_hashed(con, ref_parquet, nat_dir / f"{TABLE}.parquet*", channels)
                outcome["parts"] = check_parts(con, nat_dir, manifest)
                ok = (
                    outcome["types_equal"]
                    and outcome["forward"] == 0
                    and outcome["backward"] == 0
                    and outcome["reference_rows"] == outcome["native_rows"] == sum(expected_by_channel.values())
                    and manifest["rows_by_channel"] == expected_by_channel
                    and manifest["rows_total"] == sum(expected_by_channel.values())
                    and manifest["rows_with_returns"] == outcome["reference_with_returns"] == outcome["with_returns"]
                    and manifest["column_count"] == reference_manifest["column_count"]
                    and outcome["parts"]["pass"]
                )
                outcome.update(native_seconds=seconds)
                outcome["pass"] = bool(ok)
                record["formats"]["parquet"] = outcome
                failed |= not ok
                print(f"{label} parquet: {'PASS' if ok else 'FAIL'}", flush=True)
                shutil.rmtree(nat_dir, ignore_errors=True)
            if "dat" in args.formats.split(","):
                nat_dir = args.work / "native-dat"
                shutil.rmtree(nat_dir, ignore_errors=True)
                digests = args.work / "native-dat.digests"
                manifest, seconds, counts = stream_native_dat(benchbox_datagen, args.scale, nat_dir, mode, channels, digests)
                outcome = compare_dat_streamed(con, digests, channels)
                ok = (
                    outcome["forward"] == 0
                    and outcome["backward"] == 0
                    and outcome["reference_rows"] == outcome["native_rows"] == counts["lines"] == sum(expected_by_channel.values())
                    and manifest["rows_by_channel"] == expected_by_channel
                )
                outcome.update(native_seconds=seconds, native_bytes=counts["bytes"])
                outcome["pass"] = bool(ok)
                record["formats"]["dat"] = outcome
                failed |= not ok
                print(f"{label} dat: {'PASS' if ok else 'FAIL'}", flush=True)
                shutil.rmtree(nat_dir, ignore_errors=True)
                digests.unlink(missing_ok=True)
            results["runs"].append(record)
            args.json.write_text(json.dumps(results, indent=2))
            if failed and not args.keep_going:
                print(json.dumps(record, indent=2))
                return 1
        con.close()
        shutil.rmtree(ref_dir, ignore_errors=True)
    return 1 if failed else 0


def passed(parquet, dat):
    ok = True
    if parquet:
        ok &= bool(parquet["types_equal"]) and not parquet["physical_schema_differences"]
        ok &= all(
            r["forward"] == 0 and r["backward"] == 0 and r["reference_rows"] == r["native_rows"]
            for r in parquet["except_all"].values()
        )
    if dat:
        lines = dat["lines"]
        ok &= lines["forward"] == 0 and lines["backward"] == 0 and lines["reference_rows"] == lines["native_rows"]
        if dat["fields"]:
            ok &= dat["fields"]["forward"] == 0 and dat["fields"]["backward"] == 0
    return bool(ok)


def manifests_agree(reference, native):
    keys = [
        "table", "mode", "channels", "column_count", "rows_total", "rows_by_channel", "rows_with_returns",
        "output_format", "scale_factor", "coverage",
    ]
    return {k: (reference[k], native[k]) for k in keys if reference[k] != native[k]}


def write_golden(reference_dat, mode, scale, directory, manifest):
    lines = sorted(Path(reference_dat).read_bytes().splitlines(keepends=True))
    data = b"".join(lines)
    digest = hashlib.sha256(data).hexdigest()
    name = f"tpcds_obt_sf{scale}_{mode}.dat.zst"
    subprocess.run(["zstd", "-19", "-q", "-f", "-o", str(directory / name)], input=data, check=True)
    return {
        "file": name,
        "sha256": digest,
        "bytes": len(data),
        "rows_total": manifest["rows_total"],
        "rows_by_channel": manifest["rows_by_channel"],
        "rows_with_returns": manifest["rows_with_returns"],
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--benchbox", type=Path, required=True)
    parser.add_argument("--scale", type=float, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--json", type=Path, required=True)
    parser.add_argument("--modes", default="full,minimal")
    parser.add_argument("--subsets", default="all")
    parser.add_argument("--formats", default="parquet,dat")
    parser.add_argument("--fields", action="store_true", help="also compare delimited rows field by field")
    parser.add_argument("--golden-dir", type=Path)
    parser.add_argument("--source-dir", type=Path, help="reuse generated TPC-DS source files")
    parser.add_argument("--large", action="store_true", help="hash-based comparison with one reference build per mode")
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--keep-going", action="store_true", help="run every combination even after a failure")
    parser.add_argument("--reference-child", help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.reference_child:
        # Large mode builds the reference in its own process: its DuckDB memory goes back to the system when it exits.
        # The shipped transformer is unmodified; only its DuckDB `memory_limit` setting (6GB, spills to disk beyond it)
        # is lowered so the build, which peaks near 8 GiB with it, fits the host's heavy-work memory budget. The limit
        # changes where DuckDB spills, not what it computes, and the comparison is a multiset one.
        transformer_class = load_reference(args.benchbox, args.large)
        sys.modules[transformer_class.__mro__[1].__module__].TRANSFORM_MEMORY_LIMIT = REFERENCE_MEMORY_LIMIT
        run_reference(transformer_class, args.source_dir, args.work / "reference", args.reference_child, list(CHANNELS), args.scale)
        return 0

    import benchbox_datagen

    transformer_class = None if args.large else load_reference(args.benchbox, args.large)
    args.work.mkdir(parents=True, exist_ok=True)
    source_dir = args.source_dir or args.work / "source"
    if not args.source_dir:
        shutil.rmtree(source_dir, ignore_errors=True)
        start = time.monotonic()
        benchbox_datagen.write_tables("tpcds", args.scale, source_dir, format="tbl")
        print(f"source files generated in {time.monotonic() - start:.1f}s", flush=True)

    results = {
        "scale_factor": args.scale,
        "benchbox_datagen": benchbox_datagen.__version__,
        "duckdb": duckdb.__version__,
        "transformer_blob": BLOB,
        "runs": [],
    }
    if args.large:
        status = large_main(args, benchbox_datagen, transformer_class, source_dir, results)
        args.json.write_text(json.dumps(results, indent=2))
        return status
    goldens = {}
    failed = False
    formats = args.formats.split(",")
    for mode in args.modes.split(","):
        columns = snapshot_columns(mode)
        for channels in subsets(args.subsets):
            label = f"{mode}:{'+'.join(channels)}"
            ref_dir, nat_dir = args.work / "reference", args.work / "native"
            for directory in (ref_dir, nat_dir):
                shutil.rmtree(directory, ignore_errors=True)
            reference_manifest, ref_seconds = run_reference(
                transformer_class, source_dir, ref_dir, mode, channels, args.scale
            )
            record = {"mode": mode, "channels": channels, "reference_seconds": ref_seconds, "formats": {}}
            con = connect(args.work)
            for fmt in formats:
                native_dir = nat_dir / fmt
                manifest, seconds = run_native(benchbox_datagen, args.scale, native_dir, mode, channels, fmt)
                ref_file = ref_dir / f"{TABLE}.{fmt}"
                nat_file = native_dir / f"{TABLE}.{fmt}"
                if fmt == "parquet":
                    outcome = compare_parquet(con, ref_file, nat_file, channels, columns)
                    ok = passed(outcome, None)
                else:
                    outcome = compare_dat(con, ref_file, nat_file, columns, args.fields)
                    ok = passed(None, outcome)
                outcome["native_seconds"] = seconds
                outcome["manifest_differences"] = {
                    k: v
                    for k, v in manifests_agree(reference_manifest, manifest).items()
                    if not (fmt == "dat" and k == "output_format")
                }
                ok &= not outcome["manifest_differences"]
                if fmt == "parquet":
                    outcome["parts"] = check_parts(con, native_dir, manifest)
                    ok &= outcome["parts"]["pass"]
                outcome["pass"] = ok
                record["formats"][fmt] = outcome
                failed |= not ok
                print(f"{label} {fmt}: {'PASS' if ok else 'FAIL'}", flush=True)
            if args.golden_dir and len(channels) == 3 and "dat" in formats:
                goldens[mode] = write_golden(ref_dir / f"{TABLE}.dat", mode, args.scale, args.golden_dir, reference_manifest)
            con.close()
            results["runs"].append(record)
            args.json.write_text(json.dumps(results, indent=2))
            if not args.keep:
                for directory in (ref_dir, nat_dir):
                    shutil.rmtree(directory, ignore_errors=True)
            if failed:
                print(json.dumps(record, indent=2))
                if not args.keep_going:
                    return 1
    if failed:
        return 1
    if goldens:
        results["goldens"] = goldens
        args.json.write_text(json.dumps(results, indent=2))
        commit = subprocess.run(
            ["git", "-C", str(args.benchbox), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
        ).stdout.strip()
        document = {
            "reference": {
                "benchbox_commit": commit,
                "transformer_blob": BLOB,
                "duckdb": duckdb.__version__,
                "command": "TPCDSOBTTransformer.transform(mode=..., all channels, scale_factor=%s), delimited export" % args.scale,
            },
            "scale_factor": args.scale,
            "canonical_export": "the reference delimited export (COPY ... DELIMITER '|', HEADER FALSE, NULL ''), "
            "lines sorted as bytes, zstd-compressed (level 19) beside this file",
            "modes": goldens,
        }
        (args.golden_dir / f"tpcds_obt_sf{args.scale}_sha256.json").write_text(json.dumps(document, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
