# Deterministic synthetic generators

The registered synthetic generators share a contract implemented in
`benchbox-datagen-core`'s `synthetic` module. If a change alters output, refreeze
the affected goldens and follow the [output contract release rules](validation-and-goldens.md#output-contracts).

- **Fixed blocks.** A table is produced in fixed-size blocks, 65,536 rows by default.
  With block size `n`, block `b` holds `[b * n, min((b + 1) * n, rows))`. A block is a pure function of
  `(benchmark, table, scale factor, seed, b)`, so any number of threads
  produces the same bytes. The existing ordered pipeline consumes blocks in
  index order, `.tbl` writes them as they arrive, and the Parquet writer
  regroups them into groups of up to 122,880 rows.
- **Independent streams.** Each block draws from its own ChaCha8 stream
  (`rand_chacha`, pinned to an exact version) keyed by `(benchmark, table,
  stream name, seed, block)`. FNV-1a 64 hashes the domain string
  `benchbox-datagen/synthetic/v1` and the names, then hashes that result and
  the seed as separate little-endian 8-byte fields. The SplitMix64-based
  mixer incorporates the block index and expands the state to a 256-bit
  ChaCha8 seed. A table may use several named streams (SSB `lineorder` uses
  `fields` and `orders`).
- **Owned sampling.** Bounded integers use an unbiased widening multiply with
  Lemire rejection (32-bit draw for bounds up to 65,536, 64-bit otherwise), floats use the top 53 bits of a
  draw, choices and word lists index a slice, weighted choices search a
  cumulative integer table, and dates use integer civil-calendar arithmetic.
  Nothing depends on the platform's floating-point library; any
  transcendental function must come from the pure-Rust `libm` crate.
- **Cross-block state** (for example SSB order numbering) comes from a
  separate cheap stream that is summed over whole orders (a prefix pass built
  only up to the block being generated and checked for cancellation between
  blocks), never from sequential generation, so blocks stay independent.
- **Rows and parts.** A table implements `schema()`, `rows()` and
  `block(index) -> RecordBatch`. `parts` splits a table into contiguous row
  ranges (blocks are sliced at the range edges), so concatenating the delimited
  part files reproduces the single file byte for byte. Parquet parts are
  standalone files; read them in part order to recover the original row
  sequence. Small dimension tables (`ssb.date`) are never split.

## Ordered Arrow streams

`generate_table` accepts a keyword-only `layout` with one table entry, using
the same sort and clustering keys as `write_tables`. A `partition_by` key
orders the stream by partition first and keeps the columns. The consuming
writer owns the partition spec. Independent parts, Hive directories and
Parquet writer settings are not stream options. Bucket transforms require a
destination-specific hash and are rejected on generic streams.

```python
import pyarrow as pa
import benchbox_datagen as bd

stream = bd.generate_table(
    "coffeeshop", "order_lines", 0.01,
    options={"order_time_unit": "us"},
    layout={"order_lines": {"sort": ["order_date", "order_time"]}},
)
with pa.RecordBatchReader.from_stream(stream) as reader:
    for batch in reader:
        print(batch.num_rows)
```

Use `stream.layout_hash` for the normalized ordering identity (`None` for
plain streams). Include the generator options separately in cache keys.
The Rust sorter holds up to 128 MiB of rows in memory. When a table does not fit,
it spills sorted runs to one private file in the system temporary directory and
removes the file afterwards. Merging the runs uses about 192 MiB. For tables larger
than 2 GiB both limits grow with the square root of the table size, to at most
384 MiB and 576 MiB. The run buffer is freed before the merge starts. The sorter
hands each output batch directly to the reader and stops when the reader is
released. No output files are needed.
`generate_table` is lazy. Exporting an ordered stream to a reader prepares the
first sorted batch with Python's lock released. Another thread can call
`stream.cancel()` during that wait. A foreground Ctrl-C raises `KeyboardInterrupt`;
explicit cancellation surfaces as an Arrow stream error. After export, the
consumer pulls batches entirely in Rust without calling Python. Close the
reader when abandoning a partially consumed result. Plain streams are unchanged.

CoffeeShop defaults to `HH:MM:SS` text. For Arrow streams and Parquet files,
`options={"order_time_unit": "ms"}` generates `time32[ms]` directly.
Use `"us"` for `time64[us]` when writing Iceberg. The option does not apply
to delimited files. Delta Lake does not support time-of-day columns.

## Staging native table files

`stage_table("tpch", "orders", 0.01, root, format="iceberg", parts=3)`
writes immutable Parquet files in a unique subdirectory of a local table
root. It returns a JSON receipt, not a published table. The root must be new,
empty or already owned by this writer. Do not share it with an external writer.
Keep the receipt and its directory together and do not move a published table.

The receipt identifies the source, physical format, writer, schema and layout.
Each file entry carries its ordinal, partition tuple, size, SHA-256, row count
and metrics captured while writing. Independent workers specify `part=K`
with the same `parts=N` for unorganized input. Whole tables belong to the
first worker. Only an empty receipt is emitted for their other workers.
With a sort, clustering or a partition transform, use one coordinated call.
Each partition splits after at most `ceil(total_rows / parts)` rows.

`format="delta"` omits identity partition keys from the files and records
their values. `format="iceberg"` keeps source columns, assigns field IDs and
uses Iceberg transforms, including Murmur3 buckets. These are table layouts,
not Hive directories. Do not pass `hive_partitioning` or projection overrides.

Set `max_partitions` beside `partition_by`, in Hive or table layouts, to stop at
the first partition beyond a limit and remove the files written so far. The
limit does not affect the output or its layout hash.

### Publishing a local table

Use a separate local directory for each table and format. Pass the exact
strings returned by the writer, not reserialized JSON. For example:

```python
import json
import benchbox_datagen as bd

root = "orders.iceberg"
receipts = [
    bd.stage_table("tpch", "orders", 0.01, root, format="iceberg", parts=3, part=k)
    for k in (1, 2, 3)
]
result = json.loads(bd.commit_table(root, receipts, expected_version=-1))
```

A single coordinator submits either all independent receipts or one coordinated
receipt. `-1` means create. The result contains the zero-based version, active
files, generation contract and absolute `metadata_path`. Open a Delta table
by its root or use `StaticTable.from_metadata(result["metadata_path"])` for
Iceberg v2. This is local publication, not a catalog or a transaction across
tables. Do not use shared network storage or give untrusted writers access.
Spaces, Unicode and percent signs in local paths are literal. Avoid `?`, `#`
and control characters: readers may interpret them as URL syntax or strip them,
so staging rejects those paths.

Registration checks ownership, receipt identity, lengths and timestamps without
opening data files. Independently verify file digests and rows before advertising
the dataset. Checksums detect damage, not malicious changes to the directory.
Keep the hidden journal and receipt directories. Publication requires a local
filesystem with file locks and hard links.

For repair, stage a matching complete generation, then call `commit_table`
with the last version and `replace=[1, 3]` to replace only file ordinals 1 and 3
in logical order. Omit `replace` to replace all files. Use a new root when the
schema, layout or generation contract changes. Retained files keep their paths;
previous versions and unused staged files still occupy space. There is no
automatic vacuum. If interrupted, retry the same request with the same
receipts and expected version. A conflicting writer must not overwrite a newer
version. If earlier data files were lost, old snapshots referencing them are
not restored by a new version.

## Text output

One text form per Arrow type, shared by every synthetic
  generator (the SSB bytes are unchanged). Lines end in `\n`; a null is an empty
  field. A table declares its delimited-text properties once (`Generator::text_format`):
  the delimiter (default `|`), a header row (default none) and the file
  extension (default `tbl`; the CSV preset is `csv`, with RFC 4180 quoting of
  fields that contain the delimiter, a quote or a newline, and `""` for an empty
  string so it differs from a null). A header is written on part 1 only (also for a table with no rows), so
  concatenating the parts still reproduces the single file. Nothing else is
  per-generator code.

  | Arrow type | Text | Legacy evidence |
  | :--- | :--- | :--- |
  | `int32`, `int64` | plain decimal | every generator that writes integer columns |
  | `date32` | `YYYY-MM-DD` | `strftime("%Y-%m-%d")`, `date.isoformat()` in `amplab`, `clickbench`, `coffeeshop`, `tpch_skew` |
  | `timestamp[us]` | `YYYY-MM-DD HH:MM:SS`, plus `.ffffff` only when the microseconds are not zero (Python `str(datetime)`) | `strftime("%Y-%m-%d %H:%M:%S")` in `h2odb`, `tsbs_devops`, `clickbench` |
  | `float`, `double` | shortest round-trip digits in Python `repr` layout (`0.1`, `1.0`, `1e-05`, `1e+16`, `nan`, `inf`) | `h2odb` and `amplab` write Python floats through `csv`/`str` |
  | fixed-scale `double` (`Kind::Fixed(n)`; the scale travels as the field metadata `benchbox.fixed_scale`, so a table cannot forget it) | `n` decimals (`1.50`), ties to even (`0.125` is `0.12`) | `tsbs_devops` metrics and `coffeeshop` prices use `f"{x:.2f}"` |
  | trimmed `decimal128(p, s)` (`Kind::DecimalTrimmed(p, s)`; field metadata `benchbox.trimmed_decimal`) | Python `repr(float(x))`: trailing zeros dropped, at least one decimal (`2.5`, `1.0`, `-0.05`), exponent form below `1e-4` (`1e-05`) and from `1e16` | legacy `h2odb` lon/lat and `amplab` `adRevenue` decimals written as Python floats |
  | `decimal128(p, s)` | exactly `s` decimals, `-0.05`, no exponent | TPC-H style `dbgen` decimals; `h2odb`, `coffeeshop`, `amplab` declare `DECIMAL` columns |
  | `bool` | `true` / `false` | the form every target engine accepts |
  | `fixed_size_list<float>[n]` | `[v1,v2,...]`, each element `%.6g` | `vector_search._array_to_csv` (`f"{v:.6g}"` joined by `,`) |
  | `utf8` | raw bytes | all |

  Any other Arrow type (unsigned or 8/16-bit integers, other timestamp units or
  time zones, negative decimal scales, lists of other types) is reported as an
  error before the first byte is written. Parquet needs no text form and
  carries every type natively; it is round-trip tested for all of them.

## Seeds

A `u64` (`0` to `2**64 - 1`; Python raises `ValueError` outside that range), default 42. Row counts never depend on the seed.

## Parquet identity

Parquet output is written in Rust with 122,880-row row groups and the
`benchbox.parquet_writer=benchbox-datagen-<major>` key-value entry. `write_tables`
returns the same value as `parquet_writer`, with the file's `row_groups`, so callers
do not have to open the file. Both are `None` for delimited files. Pass
`digests=True` to get each file's `sha256`, computed as it is written. The file's
`created_by` carries the same `benchbox-datagen-<major>` identity, so Parquet bytes
stay stable across releases that do not change generation. Neither
format's bytes depend on the thread count. For tables with fixed-width float
vectors, the row ceiling also keeps each group at an estimated 128 MiB, unless the
layout sets `row_group_rows`. The estimate uses the uncompressed vector width plus
a 128-byte allowance per row. Files record the limit as
`benchbox.parquet_row_group_bytes` when it changes the row-group layout.
Files whose row groups stay under the cap are unchanged.

See [Adding a generator](adding-a-generator.md) for block sizing, bounded output and variable child counts.

## TPC-DI source-file generation

Rust generation uses independent, ordered chunks and the 20 embedded DIGen
dictionaries; it reads no external dictionary and needs no Java. Output bytes
do not depend on the Rust thread count (except run-dependent report fields).
The writer queues completed files, allowing up to 64 MiB waiting or being
written, or one larger file alone. This limits the backlog, not the size of
the file currently being generated: peak memory still grows with scale.
`row_counts("tpcdi", ...)` generates the rows without writing the tree.

See the [implementation notes](../crates/benchbox-datagen-core/src/tpcdi/README.md)
and [TPC-DI golden gates](validation-and-goldens.md#tpc-di-goldens).
