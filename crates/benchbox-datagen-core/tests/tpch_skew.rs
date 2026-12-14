use std::collections::HashMap;
use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use benchbox_datagen_core::{
    Benchmark, Error, Format, GeneratorOptions, OutputRequest, SkewDistribution, SkewPreset,
    TableRequest, TpchSkewOptions, VectorSearchOptions, key_ranges, record_batches, row_counts,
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
                row_counts(benchmark, scale, &GeneratorOptions::Default),
                Err(Error::TooFewSuppliers { .. })
            ));
            assert!(matches!(
                key_ranges(benchmark, scale, &GeneratorOptions::Default),
                Err(Error::TooFewSuppliers { .. })
            ));
            assert!(matches!(
                table_scales(benchmark, scale, &GeneratorOptions::Default),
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
            assert!(row_counts(benchmark, scale, &GeneratorOptions::Default).is_ok());
        }
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn scale_bounds_are_checked_before_metadata_and_output() {
    let dir = tempfile::tempdir().unwrap();
    for scale in [0.0, -1.0, f64::NAN, f64::INFINITY, 2.5e10, 2.5e13, f64::MAX] {
        assert!(matches!(
            row_counts(tpch_skew(), scale, &GeneratorOptions::Default),
            Err(Error::InvalidScaleFactor(_))
        ));
        assert!(matches!(
            key_ranges(tpch_skew(), scale, &GeneratorOptions::Default),
            Err(Error::InvalidScaleFactor(_))
        ));
        assert!(matches!(
            table_scales(tpch_skew(), scale, &GeneratorOptions::Default),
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
    assert!(row_counts(tpch_skew(), 10.0, &GeneratorOptions::Default).is_ok());
    assert!(key_ranges(tpch_skew(), 1_000_000.0, &GeneratorOptions::Default).is_ok());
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
        compression_level: None,
        threads: threads.and_then(NonZeroUsize::new),
        parts,
        seed,
        options: GeneratorOptions::default(),
        output_dir: dir.to_path_buf(),
        layout: Default::default(),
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
        options: GeneratorOptions::default(),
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
        let counts = row_counts(tpch_skew(), scale_factor, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            counts.iter().map(|(table, _)| *table).collect::<Vec<_>>(),
            TABLES
        );
        assert_eq!(
            counts,
            row_counts(Benchmark::Tpch, scale_factor, &GeneratorOptions::Default).unwrap()
        );
    }
    let lineitem: Vec<_> = [0.01, 0.1, 1.0, 10.0]
        .into_iter()
        .map(|scale_factor| {
            row_counts(tpch_skew(), scale_factor, &GeneratorOptions::Default).unwrap()[7].1
        })
        .collect();
    assert_eq!(lineitem, [60_175, 600_572, 6_001_215, 59_986_052]);
    for table in TABLES {
        assert_eq!(
            table_schema(tpch_skew(), table, &GeneratorOptions::Default).unwrap(),
            table_schema(Benchmark::Tpch, table, &GeneratorOptions::Default).unwrap()
        );
    }
}

#[test]
fn generated_rows_equal_the_reported_counts_and_schemas() {
    for (table, rows) in row_counts(tpch_skew(), 0.01, &GeneratorOptions::Default).unwrap() {
        let reader = record_batches(&table_request(table, 0.01, None)).unwrap();
        let schema = table_schema(tpch_skew(), table, &GeneratorOptions::Default).unwrap();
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
    let ranges = key_ranges(tpch_skew(), 0.1, &GeneratorOptions::Default).unwrap();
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

fn skew_options(options: TpchSkewOptions) -> GeneratorOptions {
    GeneratorOptions::TpchSkew(options)
}

fn preset(preset: SkewPreset) -> GeneratorOptions {
    skew_options(TpchSkewOptions::preset(preset))
}

fn custom_options() -> TpchSkewOptions {
    let mut options = TpchSkewOptions::custom();
    options.distribution = SkewDistribution::Normal;
    options.supplier_nation_skew = 0.6;
    options.part_container_skew = 0.4;
    options.returnflag_skew = 0.5;
    options.customer_order_skew = 0.7;
    options.enable_temporal_skew = true;
    options.order_date_skew = 0.6;
    options.ship_date_seasonality = 0.4;
    options
}

fn option_cases() -> Vec<(&'static str, GeneratorOptions)> {
    vec![
        ("none", preset(SkewPreset::None)),
        ("light", preset(SkewPreset::Light)),
        ("moderate", preset(SkewPreset::Moderate)),
        ("heavy", preset(SkewPreset::Heavy)),
        ("extreme", preset(SkewPreset::Extreme)),
        ("realistic", preset(SkewPreset::Realistic)),
        ("custom", skew_options(custom_options())),
    ]
}

fn option_request(
    dir: &Path,
    format: Format,
    threads: Option<usize>,
    parts: i32,
    scale_factor: f64,
    options: GeneratorOptions,
) -> OutputRequest {
    OutputRequest {
        options,
        ..request(dir, format, threads, parts, scale_factor, None)
    }
}

fn option_table(table: &str, scale_factor: f64, options: GeneratorOptions) -> RecordBatch {
    read(&TableRequest {
        options,
        ..table_request(table, scale_factor, None)
    })
}

const OPTION_GOLDENS: &[(&str, &str, u64, &str)] = &[
    (
        "none",
        "nation",
        25,
        "7d47bc9397da331054fa92b8fb92e4c074004bad72dcbb893012093218dccf6c",
    ),
    (
        "none",
        "region",
        5,
        "5a7c2fe9718db00ff5e5bc82a9ebfa8abc492cc75260d3c0ffb411974f235ab0",
    ),
    (
        "none",
        "part",
        2000,
        "604232ee10e95dca875c196f759c07babf34293dfac8c99b9f1f0c2708f0561b",
    ),
    (
        "none",
        "supplier",
        100,
        "b199bef3350840676cfe4be096091851bc47b6a57cd8a71b3f559d42b7d9dacd",
    ),
    (
        "none",
        "partsupp",
        8000,
        "906f58419af6ad5d62489a7e2105257654bb6d8458a7fd8fe19b76655aac50c7",
    ),
    (
        "none",
        "customer",
        1500,
        "22156f2770387f5adadbc72774f2282d353aedd5092bd8fc54871b3bf5e74cba",
    ),
    (
        "none",
        "orders",
        15000,
        "a444603dfba6c47e902e24b517608a5eb3b117127e99dff16a40f4eaa47b812c",
    ),
    (
        "none",
        "lineitem",
        60175,
        "234f247a5776096d2761cd771618c685149cf062af9f65b07f98b0d92d43fb39",
    ),
    (
        "light",
        "nation",
        25,
        "7d47bc9397da331054fa92b8fb92e4c074004bad72dcbb893012093218dccf6c",
    ),
    (
        "light",
        "region",
        5,
        "5a7c2fe9718db00ff5e5bc82a9ebfa8abc492cc75260d3c0ffb411974f235ab0",
    ),
    (
        "light",
        "part",
        2000,
        "19f8e94869a29f470986d39915b654f97b2adff9422651131469862b3f58c6ad",
    ),
    (
        "light",
        "supplier",
        100,
        "b199bef3350840676cfe4be096091851bc47b6a57cd8a71b3f559d42b7d9dacd",
    ),
    (
        "light",
        "partsupp",
        8000,
        "906f58419af6ad5d62489a7e2105257654bb6d8458a7fd8fe19b76655aac50c7",
    ),
    (
        "light",
        "customer",
        1500,
        "2a7167462fa04d0f1e280a45daadb6767dd8cbad6ec88c3be1ffe50422183c33",
    ),
    (
        "light",
        "orders",
        15000,
        "d82e637fdcdacbf32b0c25658d3829e6126d41cee05028e8674b057a240438b3",
    ),
    (
        "light",
        "lineitem",
        60175,
        "192a82cc7a04a2087a5cd37fec5a5113be6c1c806bc52b3bd866b4daedbee1dc",
    ),
    (
        "moderate",
        "nation",
        25,
        "7d47bc9397da331054fa92b8fb92e4c074004bad72dcbb893012093218dccf6c",
    ),
    (
        "moderate",
        "region",
        5,
        "5a7c2fe9718db00ff5e5bc82a9ebfa8abc492cc75260d3c0ffb411974f235ab0",
    ),
    (
        "moderate",
        "part",
        2000,
        "97a56348fcad4889410225424c2d52ded07af1a371988b8423031bf44cbd6a4b",
    ),
    (
        "moderate",
        "supplier",
        100,
        "b199bef3350840676cfe4be096091851bc47b6a57cd8a71b3f559d42b7d9dacd",
    ),
    (
        "moderate",
        "partsupp",
        8000,
        "906f58419af6ad5d62489a7e2105257654bb6d8458a7fd8fe19b76655aac50c7",
    ),
    (
        "moderate",
        "customer",
        1500,
        "fa1414b8ebc358fd1660ae803c2b1b0c4ab84558131162cd8ffd8f3c685335de",
    ),
    (
        "moderate",
        "orders",
        15000,
        "81986594fe808d46dd48e85783669798487693ad16253d2f2bf0dec318be7e5d",
    ),
    (
        "moderate",
        "lineitem",
        60175,
        "7f5e5ad36c165246d5165f90fe7964c0b63332c40377bc1e83b9f2e29e318ddf",
    ),
    (
        "heavy",
        "nation",
        25,
        "7d47bc9397da331054fa92b8fb92e4c074004bad72dcbb893012093218dccf6c",
    ),
    (
        "heavy",
        "region",
        5,
        "5a7c2fe9718db00ff5e5bc82a9ebfa8abc492cc75260d3c0ffb411974f235ab0",
    ),
    (
        "heavy",
        "part",
        2000,
        "97d3813cf1ee4ec9496932e6c5918ab18aca688a678e7aeb26d18063df5d7382",
    ),
    (
        "heavy",
        "supplier",
        100,
        "07060dac1543c66353e074e3036d1fb2ba460f66bf01d78e33742925fdb73aa8",
    ),
    (
        "heavy",
        "partsupp",
        8000,
        "906f58419af6ad5d62489a7e2105257654bb6d8458a7fd8fe19b76655aac50c7",
    ),
    (
        "heavy",
        "customer",
        1500,
        "3c61443fdaf0986d114c2ee155836b68632881998c7ab695de3dcf8de125d3f7",
    ),
    (
        "heavy",
        "orders",
        15000,
        "6075205b7d0cfb9e13c039f36cce7367a5fa323e5d2d9fd157e5d60a7779b1b0",
    ),
    (
        "heavy",
        "lineitem",
        60175,
        "0164cdb4f7a9b95b42f7c8c68160ed71916a1c9fadd8108f6ef0c95c9934641f",
    ),
    (
        "extreme",
        "nation",
        25,
        "7d47bc9397da331054fa92b8fb92e4c074004bad72dcbb893012093218dccf6c",
    ),
    (
        "extreme",
        "region",
        5,
        "5a7c2fe9718db00ff5e5bc82a9ebfa8abc492cc75260d3c0ffb411974f235ab0",
    ),
    (
        "extreme",
        "part",
        2000,
        "e7e73b81a3df402d4065437dadd60dd33e6e29c74d3d6ecd80298e6982bab18f",
    ),
    (
        "extreme",
        "supplier",
        100,
        "4b677c41ab298981b54efb402527371c18b7be5b751a16c6b9dea80f69da3ccd",
    ),
    (
        "extreme",
        "partsupp",
        8000,
        "906f58419af6ad5d62489a7e2105257654bb6d8458a7fd8fe19b76655aac50c7",
    ),
    (
        "extreme",
        "customer",
        1500,
        "e436f2f9729148917b37468f7deeb69eda5b6d51c324aeae7625f6b5bfbc78c7",
    ),
    (
        "extreme",
        "orders",
        15000,
        "f9a3bc84168ce6192beb20855bd42229315c470accea96f9d951efd32b1a3f74",
    ),
    (
        "extreme",
        "lineitem",
        60175,
        "6050b4b90822a7ffd7337bd7330a2cc92c9cf1e5f50397bcfd88e8da90bc5877",
    ),
    (
        "realistic",
        "nation",
        25,
        "7d47bc9397da331054fa92b8fb92e4c074004bad72dcbb893012093218dccf6c",
    ),
    (
        "realistic",
        "region",
        5,
        "5a7c2fe9718db00ff5e5bc82a9ebfa8abc492cc75260d3c0ffb411974f235ab0",
    ),
    (
        "realistic",
        "part",
        2000,
        "9d30439d145246fd1f8be875b0ca2bab658d2aee3eceeef8a14877f69bbdeb92",
    ),
    (
        "realistic",
        "supplier",
        100,
        "b199bef3350840676cfe4be096091851bc47b6a57cd8a71b3f559d42b7d9dacd",
    ),
    (
        "realistic",
        "partsupp",
        8000,
        "906f58419af6ad5d62489a7e2105257654bb6d8458a7fd8fe19b76655aac50c7",
    ),
    (
        "realistic",
        "customer",
        1500,
        "7478f8a0e4ce1f3e04821f95c07f638d5da31fc7b07503696b3b7b1b660a40cf",
    ),
    (
        "realistic",
        "orders",
        15000,
        "27b24a22c699981655618dddcd1e5211108f6a90bace2c057a1cee0435458563",
    ),
    (
        "realistic",
        "lineitem",
        60175,
        "fae67eb7e16aa98866f65470cc62f8e7f59f876ceb2401ab9bdf8df5f1af845a",
    ),
    (
        "custom",
        "nation",
        25,
        "7d47bc9397da331054fa92b8fb92e4c074004bad72dcbb893012093218dccf6c",
    ),
    (
        "custom",
        "region",
        5,
        "5a7c2fe9718db00ff5e5bc82a9ebfa8abc492cc75260d3c0ffb411974f235ab0",
    ),
    (
        "custom",
        "part",
        2000,
        "2a32ea693392fe34cfb4828b1e1058632535cde12554308dad1f59802d4ac09a",
    ),
    (
        "custom",
        "supplier",
        100,
        "824087fc7e0079d03c0102800c6833134e6264abcd4079d789ab70c3ab9ae77d",
    ),
    (
        "custom",
        "partsupp",
        8000,
        "906f58419af6ad5d62489a7e2105257654bb6d8458a7fd8fe19b76655aac50c7",
    ),
    (
        "custom",
        "customer",
        1500,
        "22156f2770387f5adadbc72774f2282d353aedd5092bd8fc54871b3bf5e74cba",
    ),
    (
        "custom",
        "orders",
        15000,
        "5dc0281e2ba7eaaa5fd594851c87bf083744987981c6f5869448c2f497eecbfd",
    ),
    (
        "custom",
        "lineitem",
        60175,
        "dc2011f82b9a3806b1e5e9c8d3cd6cf2301448e74574afbdee07b2cf531164e1",
    ),
];

#[test]
fn option_goldens_are_frozen() {
    let mut mismatches = Vec::new();
    for (name, options) in option_cases() {
        let dir = tempfile::tempdir().unwrap();
        let stats = write_benchmark(&option_request(
            dir.path(),
            Format::Tbl,
            Some(3),
            1,
            0.01,
            options,
        ))
        .unwrap();
        assert_eq!(stats.len(), TABLES.len());
        for stats in stats {
            let hash = Sha256::digest(fs::read(&stats.path).unwrap())
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            let matches = OPTION_GOLDENS.iter().any(|(n, t, rows, sha)| {
                *n == name && *t == stats.table && *rows == stats.rows && *sha == hash
            });
            if !matches {
                mismatches.push(format!(
                    "(\"{name}\", \"{}\", {}, \"{hash}\"),",
                    stats.table, stats.rows
                ));
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "golden mismatches:\n{}",
        mismatches.join("\n")
    );
}

#[test]
fn the_moderate_preset_is_the_default_output() {
    for format in [Format::Tbl, Format::Parquet] {
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let default = digests(&request(dirs[0].path(), format, Some(2), 1, 0.01, None));
        for (dir, options) in [
            (&dirs[1], preset(SkewPreset::Moderate)),
            (&dirs[2], skew_options(TpchSkewOptions::default())),
        ] {
            assert_eq!(
                digests(&option_request(
                    dir.path(),
                    format,
                    Some(2),
                    1,
                    0.01,
                    options
                )),
                default,
                "{format:?}"
            );
        }
    }
}

#[test]
fn the_none_preset_is_byte_identical_to_the_tpch_files() {
    let (none, plain) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let skewed = digests(&option_request(
        none.path(),
        Format::Tbl,
        Some(2),
        1,
        0.01,
        preset(SkewPreset::None),
    ));
    let mut tpch_request = request(plain.path(), Format::Tbl, Some(2), 1, 0.01, None);
    tpch_request.benchmark = Benchmark::Tpch;
    let without_lineitem = |files: Vec<(String, String)>| {
        files
            .into_iter()
            .filter(|(name, _)| name != "lineitem.tbl")
            .collect::<Vec<_>>()
    };
    assert_eq!(
        without_lineitem(skewed.clone()),
        without_lineitem(digests(&tpch_request))
    );
    let custom = tempfile::tempdir().unwrap();
    let unskewed = digests(&option_request(
        custom.path(),
        Format::Tbl,
        Some(2),
        1,
        0.01,
        skew_options(TpchSkewOptions::custom()),
    ));
    assert_eq!(skewed, unskewed);
}

#[test]
fn the_none_preset_lineitem_rows_equal_the_tpch_lineitem_rows() {
    let none = read(&TableRequest {
        options: preset(SkewPreset::None),
        ..table_request("lineitem", 0.01, None)
    });
    let base = read(&tpch_request("lineitem", 0.01));
    assert_eq!(none, base, "arrow batches");
    let (skewed_dir, plain_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_benchmark(&option_request(
        skewed_dir.path(),
        Format::Tbl,
        Some(1),
        1,
        0.01,
        preset(SkewPreset::None),
    ))
    .unwrap();
    let mut plain = request(plain_dir.path(), Format::Tbl, Some(1), 1, 0.01, None);
    plain.benchmark = Benchmark::Tpch;
    write_benchmark(&plain).unwrap();
    let lines = |dir: &Path, quantity_scale: &str| {
        fs::read_to_string(dir.join("lineitem.tbl"))
            .unwrap()
            .lines()
            .map(|line| {
                let mut fields: Vec<&str> = line.split('|').collect();
                fields[4] = fields[4].strip_suffix(quantity_scale).unwrap_or(fields[4]);
                fields.join("|")
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(lines(skewed_dir.path(), ".00"), lines(plain_dir.path(), ""));
}

#[test]
fn option_files_are_identical_for_one_four_and_default_threads() {
    for (name, options) in option_cases() {
        for format in [Format::Tbl, Format::Parquet] {
            let runs: Vec<_> = [Some(1), Some(4), None]
                .into_iter()
                .map(|threads| {
                    let dir = tempfile::tempdir().unwrap();
                    digests(&option_request(
                        dir.path(),
                        format,
                        threads,
                        1,
                        0.01,
                        options.clone(),
                    ))
                })
                .collect();
            assert_eq!(runs[0], runs[1], "{name} {format:?}");
            assert_eq!(runs[0], runs[2], "{name} {format:?}");
        }
    }
}

#[test]
fn option_parts_concatenate_to_the_single_file() {
    for (name, options) in option_cases() {
        let (whole, split) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        write_benchmark(&option_request(
            whole.path(),
            Format::Tbl,
            Some(2),
            1,
            0.01,
            options.clone(),
        ))
        .unwrap();
        let stats = write_benchmark(&option_request(
            split.path(),
            Format::Tbl,
            Some(3),
            3,
            0.01,
            options,
        ))
        .unwrap();
        for table in TABLES {
            let joined: Vec<u8> = stats
                .iter()
                .filter(|stats| stats.table == table)
                .flat_map(|file| fs::read(&file.path).unwrap())
                .collect();
            assert_eq!(
                joined,
                fs::read(whole.path().join(format!("{table}.tbl"))).unwrap(),
                "{name} {table}"
            );
        }
    }
}

type PresetSpec = (
    SkewPreset,
    f64,
    SkewDistribution,
    [bool; 3],
    &'static [(&'static str, f64)],
);

#[test]
fn presets_carry_the_legacy_parameters() {
    let expected: [PresetSpec; 6] = [
        (
            SkewPreset::None,
            0.0,
            SkewDistribution::Uniform,
            [false, false, false],
            &[],
        ),
        (
            SkewPreset::Light,
            0.2,
            SkewDistribution::Zipfian,
            [true, true, false],
            &[
                ("customer_nation_skew", 0.2),
                ("part_brand_skew", 0.2),
                ("shipmode_skew", 0.15),
                ("customer_order_skew", 0.2),
                ("part_popularity_skew", 0.2),
            ],
        ),
        (
            SkewPreset::Moderate,
            0.5,
            SkewDistribution::Zipfian,
            [true, true, false],
            &[
                ("customer_nation_skew", 0.5),
                ("customer_segment_skew", 0.4),
                ("part_brand_skew", 0.5),
                ("part_type_skew", 0.3),
                ("shipmode_skew", 0.4),
                ("order_priority_skew", 0.3),
                ("customer_order_skew", 0.5),
                ("part_popularity_skew", 0.5),
                ("supplier_volume_skew", 0.4),
            ],
        ),
        (
            SkewPreset::Heavy,
            0.8,
            SkewDistribution::Zipfian,
            [true, true, true],
            &[
                ("customer_nation_skew", 0.8),
                ("customer_segment_skew", 0.7),
                ("supplier_nation_skew", 0.6),
                ("part_brand_skew", 0.8),
                ("part_type_skew", 0.6),
                ("shipmode_skew", 0.7),
                ("order_priority_skew", 0.5),
                ("customer_order_skew", 0.8),
                ("part_popularity_skew", 0.8),
                ("supplier_volume_skew", 0.7),
                ("lineitem_per_order_skew", 0.5),
                ("order_date_skew", 0.6),
                ("order_recency_skew", 0.5),
            ],
        ),
        (
            SkewPreset::Extreme,
            1.0,
            SkewDistribution::Zipfian,
            [true, true, true],
            &[
                ("customer_nation_skew", 1.0),
                ("customer_segment_skew", 0.9),
                ("supplier_nation_skew", 0.9),
                ("supplier_region_skew", 0.8),
                ("part_brand_skew", 1.0),
                ("part_type_skew", 0.8),
                ("part_container_skew", 0.7),
                ("shipmode_skew", 0.9),
                ("order_priority_skew", 0.7),
                ("customer_order_skew", 1.0),
                ("part_popularity_skew", 1.0),
                ("supplier_volume_skew", 0.9),
                ("lineitem_per_order_skew", 0.7),
                ("order_date_skew", 0.8),
                ("order_recency_skew", 0.7),
                ("hot_period_intensity", 0.8),
            ],
        ),
        (
            SkewPreset::Realistic,
            0.6,
            SkewDistribution::Zipfian,
            [true, true, true],
            &[
                ("customer_nation_skew", 0.7),
                ("customer_segment_skew", 0.5),
                ("part_brand_skew", 0.8),
                ("part_type_skew", 0.4),
                ("shipmode_skew", 0.6),
                ("customer_order_skew", 0.7),
                ("part_popularity_skew", 0.8),
                ("supplier_volume_skew", 0.6),
                ("order_recency_skew", 0.6),
                ("hot_period_intensity", 0.7),
            ],
        ),
    ];
    for (name, skew_factor, distribution, switches, values) in expected {
        let mut options = TpchSkewOptions::preset(name);
        assert_eq!(options.skew_factor, skew_factor, "{name:?}");
        assert_eq!(options.distribution, distribution, "{name:?}");
        assert_eq!(
            [
                options.enable_attribute_skew,
                options.enable_join_skew,
                options.enable_temporal_skew
            ],
            switches,
            "{name:?}"
        );
        assert_eq!(
            options.enable_hot_periods,
            matches!(name, SkewPreset::Extreme | SkewPreset::Realistic),
            "{name:?}"
        );
        let mut baseline = TpchSkewOptions::custom();
        for (field, value) in values {
            assert_eq!(
                *options.float_option_mut(field).unwrap(),
                *value,
                "{name:?} {field}"
            );
            *baseline.float_option_mut(field).unwrap() = *value;
        }
        baseline.skew_factor = skew_factor;
        baseline.distribution = distribution;
        baseline.enable_attribute_skew = switches[0];
        baseline.enable_join_skew = switches[1];
        baseline.enable_temporal_skew = switches[2];
        baseline.enable_hot_periods = options.enable_hot_periods;
        assert_eq!(
            options, baseline,
            "{name:?}: every other parameter is the legacy default"
        );
    }
    assert_eq!(
        TpchSkewOptions::default(),
        TpchSkewOptions::preset(SkewPreset::Moderate)
    );
    assert_eq!(SkewPreset::from_name("HEAVY"), Some(SkewPreset::Heavy));
    assert_eq!(SkewPreset::from_name("severe"), None);
}

const FIRST_DAY: i32 = 8_035;
const LAST_DAY: i32 = 10_591;

fn days(batch: &RecordBatch, name: &str) -> Vec<i32> {
    column::<arrow::array::Date32Array>(batch, name)
        .values()
        .to_vec()
}

fn strings(batch: &RecordBatch, name: &str) -> Vec<String> {
    column::<StringArray>(batch, name)
        .iter()
        .map(|value| value.unwrap().to_owned())
        .collect()
}

fn keys(batch: &RecordBatch, name: &str) -> Vec<i64> {
    column::<Int64Array>(batch, name).values().to_vec()
}

#[test]
fn temporal_presets_draw_dates_inside_the_tpch_calendar_and_gate_on_the_switch() {
    let plain = option_table("orders", 0.01, GeneratorOptions::Default);
    for name in [SkewPreset::Heavy, SkewPreset::Extreme] {
        let orders = option_table("orders", 0.01, preset(name));
        let dates = days(&orders, "o_orderdate");
        assert!(
            dates.iter().all(|day| (FIRST_DAY..=LAST_DAY).contains(day)),
            "{name:?}"
        );
        assert_ne!(dates, days(&plain, "o_orderdate"), "{name:?}");
        let early = dates.iter().filter(|day| **day < FIRST_DAY + 365).count();
        let late = dates.iter().filter(|day| **day > LAST_DAY - 365).count();
        assert!(late > early, "{name:?} concentrates on the last days");
    }
    let realistic = option_table("orders", 0.01, preset(SkewPreset::Realistic));
    assert_eq!(days(&realistic, "o_orderdate"), days(&plain, "o_orderdate"));
    let mut options = TpchSkewOptions::preset(SkewPreset::Heavy);
    options.enable_temporal_skew = false;
    let gated = option_table("orders", 0.01, skew_options(options));
    assert_eq!(days(&gated, "o_orderdate"), days(&plain, "o_orderdate"));
    let mut options = TpchSkewOptions::custom();
    options.enable_temporal_skew = true;
    options.ship_date_seasonality = 0.5;
    let lineitem = option_table("lineitem", 0.01, skew_options(options));
    let plain_lineitem = option_table("lineitem", 0.01, GeneratorOptions::Default);
    let ship = days(&lineitem, "l_shipdate");
    assert!(ship.iter().all(|day| (FIRST_DAY..=LAST_DAY).contains(day)));
    assert_ne!(ship, days(&plain_lineitem, "l_shipdate"));
    assert_eq!(
        days(&lineitem, "l_receiptdate"),
        days(&plain_lineitem, "l_receiptdate")
    );
}

#[test]
fn supplier_container_and_return_flag_skews_replace_only_their_columns() {
    let plain_supplier = option_table("supplier", 0.01, GeneratorOptions::Default);
    let supplier = option_table("supplier", 0.01, preset(SkewPreset::Heavy));
    let nations = keys(&supplier, "s_nationkey");
    assert!(nations.iter().all(|nation| (0..=24).contains(nation)));
    assert_ne!(nations, keys(&plain_supplier, "s_nationkey"));
    assert_eq!(
        keys(&supplier, "s_suppkey"),
        keys(&plain_supplier, "s_suppkey")
    );
    let plain_part = option_table("part", 0.01, GeneratorOptions::Default);
    let part = option_table("part", 0.01, preset(SkewPreset::Extreme));
    let containers = strings(&part, "p_container");
    let first = containers.iter().filter(|name| *name == "SM CASE").count();
    assert!(first * 10 > containers.len());
    assert_eq!(strings(&part, "p_name"), strings(&plain_part, "p_name"));
    let mut options = TpchSkewOptions::custom();
    options.returnflag_skew = 0.8;
    let flags = strings(
        &option_table("lineitem", 0.01, skew_options(options)),
        "l_returnflag",
    );
    assert!(
        flags
            .iter()
            .all(|flag| matches!(flag.as_str(), "N" | "R" | "A"))
    );
    let count = |value: &str| flags.iter().filter(|flag| *flag == value).count();
    assert!(count("N") > count("R") && count("R") > count("A"));
}

#[test]
fn the_switches_gate_the_columns_they_gate_in_the_legacy_generator() {
    let plain_orders = option_table("orders", 0.01, preset(SkewPreset::None));
    let plain_lineitem = option_table("lineitem", 0.01, preset(SkewPreset::None));
    let plain_customer = option_table("customer", 0.01, preset(SkewPreset::None));
    let mut options = TpchSkewOptions::preset(SkewPreset::Heavy);
    options.enable_join_skew = false;
    let orders = option_table("orders", 0.01, skew_options(options));
    let lineitem = option_table("lineitem", 0.01, skew_options(options));
    assert_eq!(keys(&orders, "o_custkey"), keys(&plain_orders, "o_custkey"));
    assert_eq!(
        keys(&lineitem, "l_partkey"),
        keys(&plain_lineitem, "l_partkey")
    );
    assert_eq!(
        keys(&lineitem, "l_suppkey"),
        keys(&plain_lineitem, "l_suppkey")
    );
    assert_ne!(
        strings(&orders, "o_orderpriority"),
        strings(&plain_orders, "o_orderpriority")
    );
    let mut options = TpchSkewOptions::preset(SkewPreset::Heavy);
    options.enable_attribute_skew = false;
    let orders = option_table("orders", 0.01, skew_options(options));
    let lineitem = option_table("lineitem", 0.01, skew_options(options));
    let customer = option_table("customer", 0.01, skew_options(options));
    assert_eq!(
        strings(&orders, "o_orderpriority"),
        strings(&plain_orders, "o_orderpriority")
    );
    assert_eq!(
        strings(&lineitem, "l_shipmode"),
        strings(&plain_lineitem, "l_shipmode")
    );
    assert_ne!(
        keys(&customer, "c_nationkey"),
        keys(&plain_customer, "c_nationkey"),
        "customer columns follow their skew value alone"
    );
}

#[test]
fn every_distribution_stays_inside_the_domain_with_its_own_shape() {
    let segments = [
        "AUTOMOBILE",
        "BUILDING",
        "FURNITURE",
        "HOUSEHOLD",
        "MACHINERY",
    ];
    let shape = |distribution| {
        let mut options = TpchSkewOptions::custom();
        options.distribution = distribution;
        options.customer_segment_skew = 0.9;
        options.customer_nation_skew = 0.9;
        let customer = option_table("customer", 0.1, skew_options(options));
        assert!(
            keys(&customer, "c_nationkey")
                .iter()
                .all(|nation| (0..=24).contains(nation))
        );
        let values = strings(&customer, "c_mktsegment");
        assert!(
            values
                .iter()
                .all(|value| segments.contains(&value.as_str()))
        );
        segments.map(|segment| values.iter().filter(|value| *value == segment).count())
    };
    let rows = 15_000;
    let zipfian = shape(SkewDistribution::Zipfian);
    assert!(zipfian[0] > zipfian[1] && zipfian[1] > zipfian[4]);
    let normal = shape(SkewDistribution::Normal);
    assert!((normal[2] + normal[3]) * 100 > rows * 90, "{normal:?}");
    let exponential = shape(SkewDistribution::Exponential);
    assert!(
        exponential[0] > exponential[1] && exponential[1] > exponential[2],
        "{exponential:?}"
    );
    let uniform = shape(SkewDistribution::Uniform);
    assert!(
        uniform.iter().all(|count| (2_400..=3_600).contains(count)),
        "{uniform:?}"
    );
}

#[test]
fn out_of_range_options_are_rejected_before_any_output() {
    let dir = tempfile::tempdir().unwrap();
    let mut cases = Vec::new();
    for (name, value) in [("part_brand_skew", 1.5), ("order_date_skew", -0.1)] {
        let mut options = TpchSkewOptions::custom();
        *options.float_option_mut(name).unwrap() = value;
        cases.push((skew_options(options), name));
    }
    for name in [
        "customer_nation_skew",
        "hot_period_intensity",
        "skew_factor",
    ] {
        let mut options = TpchSkewOptions::custom();
        *options.float_option_mut(name).unwrap() = f64::NAN;
        cases.push((skew_options(options), name));
    }
    let mut options = TpchSkewOptions::custom();
    options.concentration_start = 0.9;
    options.concentration_end = 0.8;
    cases.push((skew_options(options), "concentration_start"));
    for (options, option) in cases {
        let invalid = |error: Option<Error>| {
            matches!(
                error,
                Some(Error::InvalidOption { benchmark: "tpch_skew", option: ref found, .. })
                    if found == option
            )
        };
        assert!(
            invalid(row_counts(tpch_skew(), 0.01, &options).err()),
            "{option}"
        );
        assert!(
            invalid(key_ranges(tpch_skew(), 0.01, &options).err()),
            "{option}"
        );
        assert!(
            invalid(table_scales(tpch_skew(), 0.01, &options).err()),
            "{option}"
        );
        assert!(
            invalid(table_schema(tpch_skew(), "orders", &options).err()),
            "{option}"
        );
        assert!(
            invalid(
                record_batches(&TableRequest {
                    options: options.clone(),
                    ..table_request("orders", 0.01, None)
                })
                .err()
            ),
            "{option}"
        );
        assert!(
            invalid(
                write_benchmark(&option_request(
                    dir.path(),
                    Format::Tbl,
                    Some(1),
                    1,
                    0.01,
                    options
                ))
                .err()
            ),
            "{option}"
        );
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn skew_options_do_not_change_counts_scales_or_key_ranges() {
    for (_, options) in option_cases() {
        assert_eq!(
            row_counts(tpch_skew(), 0.1, &options).unwrap(),
            row_counts(Benchmark::Tpch, 0.1, &GeneratorOptions::Default).unwrap()
        );
        assert_eq!(
            key_ranges(tpch_skew(), 0.1, &options).unwrap(),
            key_ranges(Benchmark::Tpch, 0.1, &GeneratorOptions::Default).unwrap()
        );
        assert_eq!(
            table_scales(tpch_skew(), 0.1, &options).unwrap(),
            table_scales(Benchmark::Tpch, 0.1, &GeneratorOptions::Default).unwrap()
        );
        for table in TABLES {
            let rows = row_counts(tpch_skew(), 0.01, &options).unwrap();
            let generated: usize = record_batches(&TableRequest {
                options: options.clone(),
                ..table_request(table, 0.01, None)
            })
            .unwrap()
            .map(|batch| batch.unwrap().num_rows())
            .sum();
            assert_eq!(
                generated as u64,
                rows.iter().find(|(name, _)| *name == table).unwrap().1,
                "{table}"
            );
        }
    }
}

#[test]
fn skew_options_for_another_benchmark_are_rejected() {
    let options = preset(SkewPreset::Heavy);
    assert!(matches!(
        row_counts(Benchmark::Tpch, 0.01, &options),
        Err(Error::OptionsMismatch { .. })
    ));
    let vector = GeneratorOptions::VectorSearch(VectorSearchOptions::default());
    assert!(matches!(
        row_counts(tpch_skew(), 0.01, &vector),
        Err(Error::OptionsMismatch { .. })
    ));
}
