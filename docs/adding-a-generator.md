# Adding a synthetic generator

Add a Rust module and register it, then add the schema, goldens, tests, and an
acceptance config. The registry needs no broader dispatch changes.

1. **Module.** Add `crates/benchbox-datagen-core/src/synthetic/<name>.rs` with a
   unit struct that implements `synthetic::Generator`: `name`, `tables`,
   `schema` (build it with `schema::build` from a column list kept in the
   module), `row_count`, `open` (returns a `Table` whose `block(index)` is a
   pure function of the block index and the seed), `key_ranges`, and, only when
   the defaults are wrong, `splittable` (default: every table splits) and
   `table_scales` (default: `id_count == source_rows == row_count`). Refresh
   sets are unsupported for every synthetic benchmark. Column types come from
   `schema::Kind` (`Int`, `Int32`, `Decimal`, `Decimal128`, `DecimalTrimmed`, `Float32`,
   `Float64`, `Fixed`, `Bool`, `Timestamp`, `Date`, `Text`, `Vector`); a table whose
   legacy files are not `|`-separated `.tbl` overrides `text_format` (see [Text output](deterministic-generation.md#text-output)).

   **Block size.** Rows are generated in blocks of `Table::block_rows()` rows
   (default `synthetic::BLOCK_ROWS` = 65,536). A block is generated whole, and
   the pipeline holds up to about `2 x threads` blocks in flight, so peak memory
   is roughly that many blocks. Leave the default for narrow rows. For wide rows
   (amplab documents about 2.5 KB per row, vector_search 128 floats per row)
   override `fn block_rows(&self) -> u64` on the `Table` so one block is about
   16 MiB of Arrow data: `16 MiB / bytes per row`, for example 6,500 rows at
   2.5 KB or 32,768 rows at 512 B. Inside `block(index)` use
   `block_len_in(self.rows(), index, self.block_rows())` for the row count and
   `index * self.block_rows()` for the first row; `block_len` and `BLOCK_ROWS`
   are the default-size forms. Part slicing, the header (first part only),
   `warm` and the single-file chunking all follow the declared size. Changing
   block size does not itself change Parquet row groups. The default is 122,880
   rows, with a byte cap for fixed-width float vectors. The block
   size affects the generated data through what `block(index)` derives from the index (for example
   per-block random streams), so changing it on an existing table changes its
   data unless the table derives values from the row number.
   For a wide table whose measured default-thread peak exceeds its budget,
   override `Generator::bounded_output(table)` for that table. Incremental Parquet
   generation keeps at most two blocks in the pipeline and uses up to four
   encoder threads. Parquet parts are written one at a time, with the same
   row-group size and writer properties. Delimited
   output uses up to four workers, whether writing blocks or independent parts.
   Validate output identity and memory budgets before opting in an existing table.

   **Row counts and key ranges are closed-form functions of the scale
   factor, not of the seed**: `row_count`, `key_ranges` and `table_scales` take
   no seed, and a part is a row range of a fixed-size table. A table whose
   child count varies per parent (SSB's 1-7 `lineorder` lines per order,
   coffeeshop's `order_lines`) follows SSB: the table has a fixed row count
   (the legacy mean times the scale), the cursor that assigns rows to parents
   is seeded, and the order-structure columns are listed in the config's
   `exclusions` with a reason because legacy and library differ there by
   construction.
2. **Registry.** In `synthetic/mod.rs` add `mod <name>;` and append
   `&<name>::<Struct>` to `REGISTRY`. The registry is one entry per line, so
   parallel additions merge mechanically (the `mod` lines and the entries are the
   only shared lines, and a conflict there is resolved by keeping both); Python
   names, `table_names`, `row_counts`, `table_scales`, `key_ranges`, the seed
   default, `write_tables` and `generate_table` all follow from it.
3. **Schema file.** Add `tests/data/<name>_arrow_schemas.json`, produced with
   `tools/dump_benchbox_schemas.py <name>` from the BenchBox schema, and a
   Rust test with frozen SHA-256 goldens for `tbl` and `parquet` at the gate
   scales. The goldens live in `tests/data/goldens/<name>.json`, which the test
   reads (see `crates/benchbox-datagen-core/tests/ssb.rs`); then run
   `python3 tools/output_contracts.py` to refresh the benchmark's
   [output contract](validation-and-goldens.md#output-contracts).
4. **Config.** Add `tools/synthetic_configs/<name>.py` that defines `CONFIG =
   SyntheticConfig(...)`: tables, primary and foreign keys, `expected_rows`,
   the queries (a JSON `{id: sql}` file path or a callable), the legacy
   generator, `benchbox_schema` (for the schema dump tool), and the exclusions.
   Add the wall-time and memory limits to `plain` in `tools/budgets.json` and set
   `budgets=load_plain_budgets("<name>")` in the config unless it uses a budget
   class. Config files are discovered by
   file name, so no list needs editing. Every exclusion (column, whole table or
   data-dependent) needs a written reason; a blank reason raises.
   `budget_class` (`"tpch"` or `"tpcds"`, default none) judges the benchmark
   against that class's wall-time and RSS budgets from the ADR table instead of
   its own `budgets` (give one or the other; `budgets` is optional with a class): `tpch_skew` is TPC-H data with skew, so it uses the TPC-H
   budgets; every other synthetic generator keeps the synthetic budget.
   `stats_memory_limit` (default `"2GB"`) is the DuckDB memory limit of the
   legacy statistics run; statistics are computed in batches of 4 columns, so
   raise it only for very large tables.
5. **Evidence.** Run, for each scale in the config, `tools/synthetic_acceptance.py
   <name> legacy`, `library` (the same seeds), `compare` (add `*_queries`
   files for seeds 47-71 when legacy leaves a query empty) and `verify`, then
   `report`, and put the report in the PR. Required results, unchanged from
   SSB: every in-scope metric inside the legacy min-max or the 99.9% prediction
   interval of 5 legacy seeds, or, when it fails that on any library seed, not
   significantly different (two-sided Mann-Whitney U, normal approximation with
   tie correction, p >= 0.001) between the 30 legacy and 30 library values of
   seeds 42-71 (run `legacy` and `library` for the extra seeds 47-71 and pass
   those files to `compare --legacy-extended` and `--library-extended` alongside
   the base seed files; a missing seed stops
   with an error, and the report lists every re-judged metric with both
   30-value summaries and the p-value) (boundary quantiles of low-cardinality columns
   may pass by rank; a statistic that is identical in all 5 legacy seeds must
   be identical in the library when it is integer-valued, and equal within a
   relative 1e-9 otherwise, as is every constant mean, because summation order
   alone moves a float mean by about 1e-12 and that is numeric noise, not a
   distribution difference); queries never empty in legacy never empty in the
   library on the base seeds, otherwise compare 30 seeds per side and fail only
   if the library has more empty seeds with one-sided Fisher p < 0.001; no
   orphan or duplicate keys (a NULL foreign key is not an orphan, so a
   nullable foreign key can be declared); every query returns the same row
   count in DuckDB and DataFusion (value differences are reported as warnings,
   and NaN on both engines agrees); wall-time and peak-RSS budgets met. Also run
   `cargo fmt`, `cargo clippy --all-targets -- -D warnings`, `cargo test`,
   `pytest tests` and `python3 tools/third_party_licenses.py --check`.
6. **Docs.** Add a user-facing benchmark section with its tables, row-count rules
   and sources, and add it to the supported benchmark list.

See [Validation and goldens](validation-and-goldens.md#synthetic-acceptance) for the acceptance inputs and rules.
