use std::collections::HashMap;
use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use benchbox_datagen_core::{
    Benchmark, Error, Format, OutputRequest, TableRequest, key_ranges, record_batches, row_counts,
    table_scales, table_schema, write_benchmark,
};
use sha2::{Digest, Sha256};

fn tpch_skew() -> Benchmark {
    "tpch_skew".parse().unwrap()
}

#[test]
fn scales_with_fewer_than_four_suppliers_are_rejected_for_the_linked_tables() {
    let dir = tempfile::tempdir().unwrap();
    for benchmark in [Benchmark::Tpch, tpch_skew()] {
        for scale in [0.00001, 0.0003] {
            for table in ["partsupp", "lineitem"] {
                let request = TableRequest {
                    benchmark,
                    ..table_request(table, scale, None)
                };
                assert!(matches!(
                    record_batches(&request),
                    Err(Error::TooFewSuppliers { .. })
                ));
            }
            assert!(matches!(
                row_counts(benchmark, scale),
                Err(Error::TooFewSuppliers { .. })
            ));
            assert!(matches!(
                key_ranges(benchmark, scale),
                Err(Error::TooFewSuppliers { .. })
            ));
            assert!(matches!(
                table_scales(benchmark, scale),
                Err(Error::TooFewSuppliers { .. })
            ));
            let mut out_req = request(dir.path(), Format::Tbl, Some(1), 1, scale, None);
            out_req.benchmark = benchmark;
            assert!(matches!(
                write_benchmark(&out_req),
                Err(Error::TooFewSuppliers { .. })
            ));
            for table in ["nation", "region", "part", "supplier", "customer", "orders"] {
                let request = TableRequest {
                    benchmark,
                    ..table_request(table, scale, None)
                };
                let batches = record_batches(&request)
                    .unwrap_or_else(|e| panic!("{table} at {scale}: {e}"))
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap_or_else(|e| panic!("drain {table} at {scale}: {e}"));
                assert!(
                    !batches.is_empty()
                        || matches!(table, "part" | "supplier" | "customer" | "orders")
                );
            }
        }
        for scale in [0.0004, 0.01, 0.1] {
            assert!(row_counts(benchmark, scale).is_ok());
        }
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn scale_bounds_are_checked_before_metadata_and_output() {
    let dir = tempfile::tempdir().unwrap();
    for scale in [0.0, -1.0, f64::NAN, f64::INFINITY, 2.5e10, 2.5e13, f64::MAX] {
        assert!(matches!(
            row_counts(tpch_skew(), scale),
            Err(Error::InvalidScaleFactor(_))
        ));
        assert!(matches!(
            key_ranges(tpch_skew(), scale),
            Err(Error::InvalidScaleFactor(_))
        ));
        assert!(matches!(
            table_scales(tpch_skew(), scale),
            Err(Error::InvalidScaleFactor(_))
        ));
        assert!(matches!(
            record_batches(&table_request("orders", scale, None)),
            Err(Error::InvalidScaleFactor(_))
        ));
        assert!(matches!(
            write_benchmark(&request(dir.path(), Format::Tbl, Some(1), 1, scale, None)),
            Err(Error::InvalidScaleFactor(_))
        ));
    }
    assert!(row_counts(tpch_skew(), 10.0).is_ok());
    assert!(key_ranges(tpch_skew(), 1_000_000.0).is_ok());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

fn supplier_pairs(batch: &RecordBatch, part: &str, supplier: &str) -> Vec<(i64, i64)> {
    let parts: &Int64Array = column(batch, part);
    let suppliers: &Int64Array = column(batch, supplier);
    parts
        .iter()
        .flatten()
        .zip(suppliers.iter().flatten())
        .collect()
}

#[test]
fn repaired_supplier_links_have_four_distinct_suppliers_at_affected_scales() {
    for scale in [0.0004, 0.0005, 0.0102, 0.0105, 0.0150, 0.0228, 0.02409] {
        let suppliers = (10_000.0 * scale) as i64;
        let partsupp = read(&tpch_request("partsupp", scale));
        let links = supplier_pairs(&partsupp, "ps_partkey", "ps_suppkey");
        let distinct: std::collections::HashSet<_> = links.iter().copied().collect();
        assert_eq!(
            distinct.len(),
            links.len(),
            "duplicate partsupp key at {scale}"
        );
        assert!(
            links
                .iter()
                .all(|(_, supplier)| (1..=suppliers).contains(supplier))
        );
        let lineitem = read(&tpch_request("lineitem", scale));
        for pair in supplier_pairs(&lineitem, "l_partkey", "l_suppkey") {
            assert!(distinct.contains(&pair), "lineitem {pair:?} at {scale}");
        }
        let skewed = read(&table_request("partsupp", scale, None));
        assert_eq!(skewed, partsupp);
    }
}

const TABLES: [&str; 8] = [
    "nation", "region", "part", "supplier", "partsupp", "customer", "orders", "lineitem",
];

const GOLDENS: &[(&str, &str, &str, &str)] = &[
    (
        "tbl",
        "0.01",
        "nation",
        "7d47bc9397da331054fa92b8fb92e4c074004bad72dcbb893012093218dccf6c",
    ),
    (
        "tbl",
        "0.01",
        "region",
        "5a7c2fe9718db00ff5e5bc82a9ebfa8abc492cc75260d3c0ffb411974f235ab0",
    ),
    (
        "tbl",
        "0.01",
        "part",
        "97a56348fcad4889410225424c2d52ded07af1a371988b8423031bf44cbd6a4b",
    ),
    (
        "tbl",
        "0.01",
        "supplier",
        "b199bef3350840676cfe4be096091851bc47b6a57cd8a71b3f559d42b7d9dacd",
    ),
    (
        "tbl",
        "0.01",
        "partsupp",
        "906f58419af6ad5d62489a7e2105257654bb6d8458a7fd8fe19b76655aac50c7",
    ),
    (
        "tbl",
        "0.01",
        "customer",
        "fa1414b8ebc358fd1660ae803c2b1b0c4ab84558131162cd8ffd8f3c685335de",
    ),
    (
        "tbl",
        "0.01",
        "orders",
        "81986594fe808d46dd48e85783669798487693ad16253d2f2bf0dec318be7e5d",
    ),
    (
        "tbl",
        "0.01",
        "lineitem",
        "7f5e5ad36c165246d5165f90fe7964c0b63332c40377bc1e83b9f2e29e318ddf",
    ),
    (
        "tbl",
        "0.1",
        "nation",
        "7d47bc9397da331054fa92b8fb92e4c074004bad72dcbb893012093218dccf6c",
    ),
    (
        "tbl",
        "0.1",
        "region",
        "5a7c2fe9718db00ff5e5bc82a9ebfa8abc492cc75260d3c0ffb411974f235ab0",
    ),
    (
        "tbl",
        "0.1",
        "part",
        "90ab2c422e4b4f6ab91091603c03845f3adcd0ce6ca07e394933a254627892d7",
    ),
    (
        "tbl",
        "0.1",
        "supplier",
        "3a83adcdf515ca1b15bfa60b5808b03d7432b19e8b778572a97f3d0d86e1ae39",
    ),
    (
        "tbl",
        "0.1",
        "partsupp",
        "0a3026c320ddbdf62ac5d0cf9ca6541bd82f0225aa3be6f9cd0f1dffe3857fc4",
    ),
    (
        "tbl",
        "0.1",
        "customer",
        "8b3a792172b8ac4c0e9f0f4ee8b3b4908215cf3a7ed1656dc734ffaec556a03c",
    ),
    (
        "tbl",
        "0.1",
        "orders",
        "2921025604a59143205000014295af450e9a6907ebafc0b2ded94eedcf89c8fb",
    ),
    (
        "tbl",
        "0.1",
        "lineitem",
        "67f599a45689c1784a75ea02f6c01e87b312aa915e54fba3c40f8bd1a3505f9f",
    ),
    (
        "parquet",
        "0.01",
        "nation",
        "7b2320510de73577a23225c20cca37cf5196ea0a301513369b996fdcee3efc8c",
    ),
    (
        "parquet",
        "0.01",
        "region",
        "054d8481d27c5428a1ee9c05b81e36802390b79d9b5b6789148c29f67c18ee0b",
    ),
    (
        "parquet",
        "0.01",
        "part",
        "839dd9797d7290a9f95708d9ebc690073f6a86bef298b2325532ca6810b1fd05",
    ),
    (
        "parquet",
        "0.01",
        "supplier",
        "5fa3b2439ec655531dfa4b30cc3a2da8017605614c99e3eaa841df349b7140fd",
    ),
    (
        "parquet",
        "0.01",
        "partsupp",
        "831d0fdeb7e72a690b856e9bd87a4fc87b9c45ec3d4122c18723a846d368e021",
    ),
    (
        "parquet",
        "0.01",
        "customer",
        "82315f23a8e8a9facef221a99412558842c8a3eb645c63333e82eb1407a4251d",
    ),
    (
        "parquet",
        "0.01",
        "orders",
        "bd38bdb80ab52a63a909f18bf2be647be78ee673831c23553559fc2ccbd0b2a0",
    ),
    (
        "parquet",
        "0.01",
        "lineitem",
        "6249c252f2bc945fe0f8f32e591efc6cb9ccdfef740d5612bce44da1bda9d70b",
    ),
    (
        "parquet",
        "0.1",
        "nation",
        "7b2320510de73577a23225c20cca37cf5196ea0a301513369b996fdcee3efc8c",
    ),
    (
        "parquet",
        "0.1",
        "region",
        "054d8481d27c5428a1ee9c05b81e36802390b79d9b5b6789148c29f67c18ee0b",
    ),
    (
        "parquet",
        "0.1",
        "part",
        "c5dff9e8b1abed361e2ea0c55fb688e91ca7910e4d0f5095904590dde208810a",
    ),
    (
        "parquet",
        "0.1",
        "supplier",
        "e0aa1dad39bffe542964ae884c881b507072d425087f9999233b5ee044a9dd8d",
    ),
    (
        "parquet",
        "0.1",
        "partsupp",
        "5e37061c286ac1b9c50baca56f0737985ab4be82fe7b51515415b631e9143fca",
    ),
    (
        "parquet",
        "0.1",
        "customer",
        "e5f23f2eeb198d9b413b0388f43d78539d678b100b90d07f914edecdb16bc4e4",
    ),
    (
        "parquet",
        "0.1",
        "orders",
        "e66654e0b8d72f1af3c2a56e1a4506377804e7cf85f24b8d719209d0961b71e8",
    ),
    (
        "parquet",
        "0.1",
        "lineitem",
        "871866affb6bc5495519969aa1adf4c1d23b051081db484923c25eee7afc3c90",
    ),
];

fn request(
    dir: &Path,
    format: Format,
    threads: Option<usize>,
    parts: i32,
    scale_factor: f64,
    seed: Option<u64>,
) -> OutputRequest {
    OutputRequest {
        benchmark: tpch_skew(),
        scale_factor,
        format,
        compression: None,
        threads: threads.and_then(NonZeroUsize::new),
        parts,
        seed,
        output_dir: dir.to_path_buf(),
    }
}

fn digests(request: &OutputRequest) -> Vec<(String, String)> {
    write_benchmark(request)
        .unwrap()
        .into_iter()
        .map(|stats| {
            let bytes = fs::read(&stats.path).unwrap();
            let hash = Sha256::digest(&bytes)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            (
                stats
                    .path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
                hash,
            )
        })
        .collect()
}

fn table_request(table: &str, scale_factor: f64, seed: Option<u64>) -> TableRequest {
    TableRequest {
        benchmark: tpch_skew(),
        table: table.to_owned(),
        scale_factor,
        part: 1,
        parts: 1,
        seed,
    }
}

fn tpch_request(table: &str, scale_factor: f64) -> TableRequest {
    TableRequest {
        benchmark: Benchmark::Tpch,
        ..table_request(table, scale_factor, None)
    }
}

fn read(request: &TableRequest) -> RecordBatch {
    let reader = record_batches(request).unwrap();
    let schema = arrow::record_batch::RecordBatchReader::schema(&reader);
    let batches: Vec<_> = reader.map(Result::unwrap).collect();
    arrow::compute::concat_batches(&schema, &batches).unwrap()
}

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<T>()
        .unwrap()
}

fn counts<'a>(values: impl Iterator<Item = &'a str>) -> HashMap<&'a str, usize> {
    let mut counts = HashMap::new();
    for value in values {
        *counts.entry(value).or_default() += 1;
    }
    counts
}

const SKEWED: [(&str, &[&str]); 4] = [
    ("part", &["p_brand", "p_type"]),
    ("customer", &["c_nationkey", "c_mktsegment"]),
    ("orders", &["o_custkey", "o_orderpriority"]),
    ("lineitem", &["l_partkey", "l_suppkey", "l_shipmode"]),
];

#[test]
fn row_counts_equal_the_tpch_counts_and_schemas_at_every_gate_scale() {
    for scale_factor in [0.01, 0.1, 1.0, 10.0, 2.0, 0.5] {
        let counts = row_counts(tpch_skew(), scale_factor).unwrap();
        assert_eq!(
            counts.iter().map(|(table, _)| *table).collect::<Vec<_>>(),
            TABLES
        );
        assert_eq!(counts, row_counts(Benchmark::Tpch, scale_factor).unwrap());
    }
    let lineitem: Vec<_> = [0.01, 0.1, 1.0, 10.0]
        .into_iter()
        .map(|scale_factor| row_counts(tpch_skew(), scale_factor).unwrap()[7].1)
        .collect();
    assert_eq!(lineitem, [60_175, 600_572, 6_001_215, 59_986_052]);
    for table in TABLES {
        assert_eq!(
            table_schema(tpch_skew(), table).unwrap(),
            table_schema(Benchmark::Tpch, table).unwrap()
        );
    }
}

#[test]
fn generated_rows_equal_the_reported_counts_and_schemas() {
    for (table, rows) in row_counts(tpch_skew(), 0.01).unwrap() {
        let reader = record_batches(&table_request(table, 0.01, None)).unwrap();
        let schema = table_schema(tpch_skew(), table).unwrap();
        assert_eq!(
            arrow::record_batch::RecordBatchReader::schema(&reader),
            schema
        );
        let generated: usize = reader.map(|batch| batch.unwrap().num_rows()).sum();
        assert_eq!(generated as u64, rows, "{table}");
    }
}

#[test]
fn unskewed_tables_and_columns_are_the_tpch_stream() {
    for scale_factor in [0.01, 0.1] {
        for table in TABLES {
            let skewed = read(&table_request(table, scale_factor, None));
            let base = read(&tpch_request(table, scale_factor));
            let replaced = SKEWED
                .iter()
                .find(|(name, _)| *name == table)
                .map_or(&[][..], |(_, columns)| *columns);
            assert_eq!(skewed.num_rows(), base.num_rows(), "{table}");
            for field in base.schema().fields() {
                let name = field.name().as_str();
                if replaced.contains(&name) {
                    assert_ne!(
                        skewed.column_by_name(name),
                        base.column_by_name(name),
                        "{name}"
                    );
                } else {
                    assert_eq!(
                        skewed.column_by_name(name),
                        base.column_by_name(name),
                        "{table}.{name} sf={scale_factor}"
                    );
                }
            }
        }
    }
}

#[test]
fn unskewed_tables_are_byte_identical_to_the_tpch_files() {
    let (skewed, base) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_benchmark(&request(skewed.path(), Format::Tbl, Some(2), 1, 0.1, None)).unwrap();
    let mut tpch = request(base.path(), Format::Tbl, Some(2), 1, 0.1, None);
    tpch.benchmark = Benchmark::Tpch;
    tpch.seed = None;
    write_benchmark(&tpch).unwrap();
    for table in ["nation", "region", "supplier", "partsupp"] {
        let name = format!("{table}.tbl");
        assert_eq!(
            fs::read(skewed.path().join(&name)).unwrap(),
            fs::read(base.path().join(&name)).unwrap(),
            "{table}"
        );
    }
}

#[test]
fn skewed_keys_stay_inside_their_parent_ranges_and_concentrate_on_the_first_keys() {
    let ranges = key_ranges(tpch_skew(), 0.1).unwrap();
    let range = |table: &str, column: &str| {
        let found = ranges
            .iter()
            .find(|r| r.table == table && r.column == column)
            .unwrap();
        (found.min, found.max)
    };
    let lineitem = read(&table_request("lineitem", 0.1, None));
    let orders = read(&table_request("orders", 0.1, None));
    let customer = read(&table_request("customer", 0.1, None));
    for (batch, name, parent) in [
        (&lineitem, "l_partkey", range("part", "p_partkey")),
        (&lineitem, "l_suppkey", range("supplier", "s_suppkey")),
        (&orders, "o_custkey", range("customer", "c_custkey")),
        (&customer, "c_nationkey", range("nation", "n_nationkey")),
    ] {
        let values = column::<Int64Array>(batch, name);
        assert_eq!(values.null_count(), 0);
        assert!(
            values
                .values()
                .iter()
                .all(|v| (parent.0..=parent.1).contains(v))
        );
        let first = values.values().iter().filter(|v| **v == parent.0).count();
        assert!(
            first as f64 / values.len() as f64 > 0.05,
            "{name}: {first} of {}",
            values.len()
        );
    }
    let part = read(&table_request("part", 0.1, None));
    let brands = counts(column::<StringArray>(&part, "p_brand").iter().flatten());
    assert_eq!(brands.len(), 25);
    assert!(brands["Brand#11"] > brands["Brand#55"] * 5);
    let modes = column::<StringArray>(&lineitem, "l_shipmode");
    let modes = counts(modes.iter().flatten());
    assert_eq!(modes.len(), 7);
    assert!(modes["REG AIR"] > modes["FOB"]);
}

#[test]
fn files_are_identical_for_one_four_and_default_threads() {
    for format in [Format::Tbl, Format::Parquet] {
        let runs: Vec<_> = [Some(1), Some(4), None]
            .into_iter()
            .map(|threads| {
                let dir = tempfile::tempdir().unwrap();
                digests(&request(dir.path(), format, threads, 1, 0.1, None))
            })
            .collect();
        assert_eq!(runs[0], runs[1], "{format:?}");
        assert_eq!(runs[0], runs[2], "{format:?}");
    }
}

#[test]
fn delimited_parts_concatenate_to_the_single_file() {
    let (whole, split) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_benchmark(&request(whole.path(), Format::Tbl, Some(2), 1, 0.1, None)).unwrap();
    let stats =
        write_benchmark(&request(split.path(), Format::Tbl, Some(3), 3, 0.1, None)).unwrap();
    for table in TABLES {
        let files: Vec<_> = stats.iter().filter(|stats| stats.table == table).collect();
        assert_eq!(
            files.len(),
            if matches!(table, "nation" | "region") {
                1
            } else {
                3
            },
            "{table}"
        );
        let joined: Vec<u8> = files
            .iter()
            .flat_map(|file| fs::read(&file.path).unwrap())
            .collect();
        assert_eq!(
            joined,
            fs::read(whole.path().join(format!("{table}.tbl"))).unwrap(),
            "{table}"
        );
    }
}

#[test]
fn seeds_select_the_skewed_streams_and_default_to_42() {
    let hash = |seed| {
        let dir = tempfile::tempdir().unwrap();
        digests(&request(dir.path(), Format::Tbl, Some(2), 1, 0.01, seed))
            .into_iter()
            .collect::<HashMap<_, _>>()
    };
    assert_eq!(hash(None), hash(Some(42)));
    let (other, default) = (hash(Some(43)), hash(None));
    for table in ["nation", "region", "supplier", "partsupp"] {
        let file = format!("{table}.tbl");
        assert_eq!(other[&file], default[&file], "{table}");
    }
    for table in ["part", "customer", "orders", "lineitem"] {
        let file = format!("{table}.tbl");
        assert_ne!(other[&file], default[&file], "{table}");
    }
}

#[test]
fn seeds_beyond_the_u32_range_are_accepted() {
    let dir = tempfile::tempdir().unwrap();
    assert!(
        write_benchmark(&request(
            dir.path(),
            Format::Tbl,
            Some(1),
            1,
            0.01,
            Some(u64::MAX)
        ))
        .is_ok()
    );
}

#[test]
fn unseeded_benchmarks_reject_a_seed() {
    let dir = tempfile::tempdir().unwrap();
    let mut request = request(dir.path(), Format::Tbl, Some(1), 1, 0.01, Some(7));
    request.benchmark = Benchmark::Tpch;
    assert_eq!(
        write_benchmark(&request).err(),
        Some(Error::SeedNotSupported(Benchmark::Tpch))
    );
}

#[test]
fn golden_hashes_are_frozen() {
    let mut mismatches: Vec<String> = Vec::new();
    for (format, scale, name) in [
        (Format::Tbl, 0.01, "tbl"),
        (Format::Tbl, 0.1, "tbl"),
        (Format::Parquet, 0.01, "parquet"),
        (Format::Parquet, 0.1, "parquet"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let actual = digests(&request(dir.path(), format, Some(3), 1, scale, None));
        for (file, hash) in actual {
            let table = file.split('.').next().unwrap();
            let expected = GOLDENS
                .iter()
                .find(|(f, s, t, _)| *f == name && *s == scale.to_string() && *t == table);
            if expected.map(|e| e.3) != Some(hash.as_str()) {
                mismatches.push(format!(
                    "    (\"{name}\", \"{scale}\", \"{table}\", \"{hash}\"),"
                ));
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "golden mismatches, replace or add these rows:\n{}",
        mismatches.join("\n")
    );
}

fn whole_table(table: &str, scale_factor: f64) -> arrow::record_batch::RecordBatch {
    let batches: Vec<_> = record_batches(&table_request(table, scale_factor, None))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
}

fn part_table(
    table: &str,
    scale_factor: f64,
    part: i32,
    parts: i32,
) -> arrow::record_batch::RecordBatch {
    let request = TableRequest {
        part,
        parts,
        ..table_request(table, scale_factor, None)
    };
    let reader = record_batches(&request).unwrap();
    let schema = reader.schema();
    let batches: Vec<_> = reader.map(Result::unwrap).collect();
    arrow::compute::concat_batches(&schema, &batches).unwrap()
}

#[test]
fn generate_table_parts_equal_the_matching_slice_of_the_whole_table() {
    let parts = 3;
    for table in [
        "part", "supplier", "partsupp", "customer", "orders", "lineitem",
    ] {
        let whole = whole_table(table, 0.1);
        let rows = whole.num_rows() as u128;
        for part in 1..=parts {
            let start = (rows * (part as u128 - 1) / parts as u128) as usize;
            let end = (rows * part as u128 / parts as u128) as usize;
            assert_eq!(
                part_table(table, 0.1, part, parts),
                whole.slice(start, end - start),
                "{table} part {part}"
            );
        }
    }
    for table in ["nation", "region"] {
        let whole = whole_table(table, 0.1);
        assert_eq!(part_table(table, 0.1, 1, 3), whole);
        assert_eq!(part_table(table, 0.1, 2, 3).num_rows(), 0);
    }
}

#[test]
fn parquet_parts_hold_the_rows_of_the_single_file() {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let (whole, split) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_benchmark(&request(
        whole.path(),
        Format::Parquet,
        Some(2),
        1,
        0.1,
        None,
    ))
    .unwrap();
    let stats = write_benchmark(&request(
        split.path(),
        Format::Parquet,
        Some(3),
        3,
        0.1,
        None,
    ))
    .unwrap();
    let read = |path: &Path| {
        let reader = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(path).unwrap())
            .unwrap()
            .build()
            .unwrap();
        reader.map(Result::unwrap).collect::<Vec<_>>()
    };
    for table in TABLES {
        let files: Vec<_> = stats.iter().filter(|stats| stats.table == table).collect();
        assert_eq!(
            files.len(),
            if matches!(table, "nation" | "region") {
                1
            } else {
                3
            },
            "{table}"
        );
        let expected = read(&whole.path().join(format!("{table}.parquet")));
        let schema = expected[0].schema();
        let expected = arrow::compute::concat_batches(&schema, &expected).unwrap();
        let joined: Vec<_> = files.iter().flat_map(|file| read(&file.path)).collect();
        assert_eq!(
            arrow::compute::concat_batches(&schema, &joined).unwrap(),
            expected,
            "{table}"
        );
        assert_eq!(
            files.iter().map(|file| file.rows).sum::<u64>(),
            expected.num_rows() as u64
        );
    }
}
