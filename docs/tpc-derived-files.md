# TPC-derived files

MIT. See [LICENSE](../LICENSE). The project's own code is MIT-licensed; the files derived from the
TPC kits (`tpcds_update/*.rs`, including `crates/benchbox-datagen-core/src/tpcds_update/columns.rs`,
`dsqgen/*.rs`, `qgen.rs`, and the TPC-DI generated files and dictionaries, listed in the inventory below) ship under the TPC legal notice in [THIRD_PARTY_LICENSES](../THIRD_PARTY_LICENSES).

This reflects a recorded project distribution decision, not a legal conclusion (see BenchBox's
`docs/tpc-licensing-analysis.md` for the TPC EULA v2.2 analysis):

- `crates/benchbox-datagen-core/src/tpcds_update/columns.rs` and the other TPC-derived Rust modules
  remain in this MIT repository with the verbatim TPC legal notice in `THIRD_PARTY_LICENSES`,
  carried in all eight binary wheels and the source distribution. CI verifies the bundled
  `THIRD_PARTY_LICENSES` notice on every built wheel and the sdist (`tools/verify_wheel_no_pyarrow.py`),
  and the release workflow re-verifies the full artifact set before publishing
  (`tools/validate_release_artifacts.py`).
- TPC query templates (`.sql`, `.tpl`), `dists.dss`, and `tpcds.idx` are not committed to this
  repository; they remain in BenchBox, are supplied by the caller at runtime, and are fetched from
  a pinned BenchBox commit in CI.

## Attribution inventory

| File | Source | Inclusion basis |
| :--- | :--- | :--- |
| `crates/benchbox-datagen-core/src/tpcds_update/columns.rs` | Generated, then formatted with `rustfmt --edition 2024`, by `python tools/gen_tpcds_columns.py <TPC-DS 4.0.0 kit>/tools/column_list.txt <out.rs>` from `column_list.txt` (the column list `mkheader` turns into dsdgen's `columns.h`: column name, table and random streams per row, numbered in file order; SHA-256 `37ffe20de438ec5cf24d3cfcfb7c141603956d715d656751688e5fce6a3867ed`). Regenerating reproduces the committed file byte for byte; do not edit by hand | Static column-index and RNG-stream table needed for byte-identical TPC-DS refresh seeding; included in this repository under the recorded distribution decision below with the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/tpcds_update/dims.rs` | TPC-DS 4.0.0 `scaling.dst` row-count weights (`row_spec`, `source_table_rows`), the zip-to-GMT offset table (`GMT_OFFSETS`) and dimension source-table generators ported from `dsdgen` | Rust port of `dsdgen` refresh-set generation, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/tpcds_update/scd.rs` | Slowly-changing dimension source-table generators ported from `dsdgen` | Rust port of `dsdgen` refresh-set generation, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/tpcds_update/orders.rs` | Purchase, catalog order and web order source-table generators ported from `dsdgen` | Rust port of `dsdgen` refresh-set generation, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/tpcds_update/plan.rs` | Update-date selection and per-day row scaling ported from `dsdgen` | Rust port of `dsdgen` refresh-set generation, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/tpcds_update/calendar.rs` | Calendar and date routines ported from `dsdgen`, reading `calendar.dst` | Rust port of `dsdgen` refresh-set generation, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/tpcds_update/ctx.rs` | Join-key and catalog-page routines ported from `dsdgen` | Rust port of `dsdgen` refresh-set generation, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/tpcds_update/rng.rs` | Random-stream seeding by column number ported from `dsdgen` | Rust port of `dsdgen` refresh-set generation, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/tpcds_update/out.rs` | Field formatting of `dsdgen`'s row printers | Rust port of `dsdgen` refresh-set generation, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/tpcds_update/mod.rs` | Refresh-set file layout and delete files ported from `dsdgen` | Rust port of `dsdgen` refresh-set generation, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/dsqgen/lexer.rs` | The `dsqgen` keyword table (`keywords.c` `KeyWords[]`, all 37 entries in order) and the template tokenizer, ported from the TPC-DS 4.0.0 kit | Rust port of `dsqgen` operating on caller-supplied templates and `tpcds.idx`, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/dsqgen/parser.rs` | The query template grammar (`qgen.y`), ported from the TPC-DS 4.0.0 kit | Rust port of `dsqgen` operating on caller-supplied templates and `tpcds.idx`, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/dsqgen/eval.rs` | Template expression evaluation (`EvalRandomExpr` and its helpers in `eval.c`), ported from the TPC-DS 4.0.0 kit | Rust port of `dsqgen` operating on caller-supplied templates and `tpcds.idx`, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/dsqgen/rng.rs` | The random-number stream, `genrand_key`, `genrand_integer` and `makeKeyPermutation` (`genrand.c`, `permute.c`), ported from the TPC-DS 4.0.0 kit | Rust port of `dsqgen` operating on caller-supplied templates and `tpcds.idx`, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/dsqgen/idx.rs` | The reader for the `tpcds.idx` distribution index format (`dist.c`), ported from the TPC-DS 4.0.0 kit | Rust port of `dsqgen` operating on caller-supplied templates and `tpcds.idx`, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/dsqgen/date.rs` | Date parsing, Julian-day and calendar routines (`date.c`), ported from the TPC-DS 4.0.0 kit | Rust port of `dsqgen` operating on caller-supplied templates and `tpcds.idx`, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/dsqgen/mod.rs` | `dsqgen` stream generation, template ordering and seeding (`qgen_main.c`), ported from the TPC-DS 4.0.0 kit | Rust port of `dsqgen` operating on caller-supplied templates and `tpcds.idx`, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `crates/benchbox-datagen-core/src/qgen.rs` | `qgen` query parameter generation and the TPC-H query defaults, ported from the TPC-H kit | Rust port of `qgen` operating on caller-supplied templates and `dists.dss`, covered by the TPC legal notice in `THIRD_PARTY_LICENSES` |
| `tests/data/tpcds_dsdgen_sha256.json` | SHA-256 of the files written by the bundled `dsdgen` at scale factors 0.01, 0.1 and 1 | Parity-gate digests only; contains no TPC source or generated data text |
| `tests/data/tpch_dbgen_sha256.json` | SHA-256 of the files written by the bundled `dbgen` at scale factors 0.01 and 0.1 | Parity-gate digests only; contains no TPC source or generated data text |
| `tests/data/tpcds_rowcount_gate.json` | Row-count and active-location gate values observed from the patched `dsdgen`/`dsqgen` | Parity-gate scalar counts only; contains no TPC source or generated data text |
| `tests/data/tpcds_refresh_sha256.json` | SHA-256 of the files written by the bundled `dsdgen -update` at scale factors 0.0001, 0.01 (sets 1 and 127), 1 (sets 1 to 7, plus `-rngseed 20260709`), 10 and 100 | Parity-gate digests only; contains no TPC source or generated data text |
| `tests/data/tpch_refresh_sf0.01_sha256.json` | SHA-256 of the files written by the bundled `dbgen -U` | Parity-gate digests only; contains no TPC source or generated data text |
| `tests/data/query_corpus_sha256.json` | SHA-256 of each decompressed shard of the BenchBox TPC-H and TPC-DS query corpus pinned by `BENCHBOX_REF` | Parity-gate digests only; contains no TPC source or generated query text |
| `tests/data/tpcdi_digen_sha256.json` | SHA-256 and row counts of the files written by DIGen 1.1.0 (10 PDGF workers) at scale factors 3, 5, 10 and 100, with `digen_report.txt` normalised; includes the note on worker-count dependence | Parity-gate digests and counts only; contains no TPC or PDGF source or generated data text. Regenerated by the manual `tpcdi-oracle` workflow or `tools/oracle_tpcdi.sh` |
| `crates/benchbox-datagen-core/src/tpcdi/rng.rs` | PDGF's counter-based `PdgfDefaultRandom`, its project/table/field/update/row seeding and `java.util.Random`, written from observed behaviour; tests use values read from DIGen 1.1.0's own classes | Original Rust; reached through `write_source_files("tpcdi", ...)` and `row_counts("tpcdi", ...)` |
| `crates/benchbox-datagen-core/src/tpcdi/{java,permutation,dict,model,generate,update,report,mod}.rs` | PDGF's date formatting under the `us` locale, `BijectivePermutation`, dictionary reading, the update engine and generator evaluation, and the writers for every DIGen output file including the batch and generator audits and the report, written from observed behaviour; see the [TPC-DI implementation notes](../crates/benchbox-datagen-core/src/tpcdi/README.md) | Original Rust; reached through `write_source_files("tpcdi", ...)` and `row_counts("tpcdi", ...)` |
| `crates/benchbox-datagen-core/src/tpcdi/schema_gen.rs`, `crates/benchbox-datagen-core/src/tpcdi/props_gen.rs`, `crates/benchbox-datagen-core/src/tpcdi/dicts_gen.rs` | Generated by `python tools/gen_tpcdi_schema.py <TPC-DI_Tools_v1.1.0.zip>` from DIGen's `tpc-di-schema.xml` (table and generator definitions, scale properties) and the dictionary list. Regenerating reproduces the committed files byte for byte; do not edit by hand | Table definitions DIGen's output depends on; the DIGen zip is the pinned input (SHA-256 checked) and is never committed |
| `crates/benchbox-datagen-core/data/tpcdi/dicts/` | The 20 dictionary files the generated tables use, copied unchanged from the DIGen zip's `PDGF/dicts/`; attribution in the [dictionary README](../crates/benchbox-datagen-core/data/tpcdi/README.md) | Embedded with `include_bytes!` so generation needs no Java and reads no file at run time; covered by the TPC legal notice in `THIRD_PARTY_LICENSES` (owner decision of 2026-12-02); attribution in the [dictionary README](../crates/benchbox-datagen-core/data/tpcdi/README.md) |

When adding or moving a TPC-derived file, update both this inventory and the
corresponding list in `tools/third_party_licenses.py`. Regenerate the notice with
`python3 tools/third_party_licenses.py` and verify it with
`python3 tools/third_party_licenses.py --check` (CI uses `cargo-about` 0.9.3).
