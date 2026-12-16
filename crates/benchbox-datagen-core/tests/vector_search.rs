use std::fs;
use std::io::Read;
use std::num::NonZeroUsize;
use std::path::Path;

use arrow::array::{Array, FixedSizeListArray, Float32Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use benchbox_datagen_core::{
    Benchmark, Error, Format, GeneratorOptions, OutputRequest, TableRequest, TsbsDevopsOptions,
    VectorSearchOptions, key_ranges, record_batches, row_counts, table_schema, write_benchmark,
};
use sha2::{Digest, Sha256};

fn vector_search() -> Benchmark {
    "vector_search".parse().unwrap()
}

const TABLES: [&str; 2] = ["vectors", "vector_queries"];

const GOLDENS: &[(&str, &str, &str, &str)] = &[
    (
        "tbl",
        "0.01",
        "vectors",
        "4c6aa0f0fe110dc7823ac89ca2afc44e3b92181c394615f67ef3fccf9e6cd092",
    ),
    (
        "tbl",
        "0.01",
        "vector_queries",
        "19e7f8e71bad82c199225f5e29ba80b72a11190c0c1b82fa446aba9636a8a5ec",
    ),
    (
        "tbl",
        "0.1",
        "vectors",
        "3ffa7cdb3aae27858d6de5677401869232fa0a0631228eaf9ac23e6dd6ce36c8",
    ),
    (
        "tbl",
        "0.1",
        "vector_queries",
        "19e7f8e71bad82c199225f5e29ba80b72a11190c0c1b82fa446aba9636a8a5ec",
    ),
    (
        "parquet",
        "0.01",
        "vectors",
        "443c1e1a59e845b80725c862de2401a8c4455dea8f5fdbee983a9018db422516",
    ),
    (
        "parquet",
        "0.01",
        "vector_queries",
        "a574b8ec2878777985c6f8e0b82960511b668da1ce169bad427ff899f400fc3f",
    ),
    (
        "parquet",
        "0.1",
        "vectors",
        "a3f988b25286f4713a5147e0ed5fd11878b57bc42b1ca61d3ae849b3e70666f9",
    ),
    (
        "parquet",
        "0.1",
        "vector_queries",
        "a574b8ec2878777985c6f8e0b82960511b668da1ce169bad427ff899f400fc3f",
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
        benchmark: vector_search(),
        scale_factor,
        format,
        compression: None,
        compression_level: None,
        threads: threads.and_then(NonZeroUsize::new),
        parts,
        seed,
        options: GeneratorOptions::default(),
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
        benchmark: vector_search(),
        table: table.to_owned(),
        scale_factor,
        part: 1,
        parts: 1,
        seed,
        options: GeneratorOptions::default(),
    }
}

fn whole_table(table: &str, scale_factor: f64) -> arrow::record_batch::RecordBatch {
    let batches: Vec<_> = record_batches(&table_request(table, scale_factor, None))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
}

#[test]
fn row_counts_at_the_default_dimension_follow_the_legacy_scale_rules() {
    let expected = [
        (0.0001, [100, 100]),
        (0.01, [10_000, 100]),
        (0.1, [100_000, 100]),
        (1.0, [1_000_000, 100]),
        (2.5, [2_500_000, 100]),
        (10.0, [10_000_000, 100]),
        (0.0000001, [1, 100]),
    ];
    for (scale_factor, rows) in expected {
        let counts = row_counts(vector_search(), scale_factor, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            counts.iter().map(|(table, _)| *table).collect::<Vec<_>>(),
            TABLES
        );
        assert_eq!(
            counts.iter().map(|(_, rows)| *rows).collect::<Vec<_>>(),
            rows
        );
    }
}

#[test]
fn vector_counts_scale_by_row_size_and_queries_keep_their_count() {
    let expected = [
        (1, 34_599_983),
        (127, 1_007_889),
        (128, 1_000_000),
        (129, 992_219),
        (1_536, 81_270),
        (65_537, 1_767),
        (1_048_576, 105),
    ];
    for (width, vectors) in expected {
        let counts = row_counts(vector_search(), 1.0, &dimensions(width)).unwrap();
        assert_eq!(
            counts,
            [("vectors", vectors), ("vector_queries", 100)],
            "{width}"
        );
        let ranges = key_ranges(vector_search(), 1.0, &dimensions(width)).unwrap();
        let id = ranges.iter().find(|r| r.column == "id").unwrap();
        assert_eq!((id.min, id.max), (1, vectors as i64), "{width}");
    }
    let boundary = row_counts(vector_search(), 110.0 / 8192.0, &dimensions(110)).unwrap();
    assert_eq!(boundary, [("vectors", 15_625), ("vector_queries", 100)]);
    let tiny = row_counts(vector_search(), 1e-9, &dimensions(1_048_576)).unwrap();
    assert_eq!(tiny, [("vectors", 1), ("vector_queries", 100)]);
}

#[test]
fn raw_bytes_per_scale_factor_stay_within_a_quarter_across_dimensions() {
    let scale_factor = 0.05;
    let bytes = |width: usize| -> f64 {
        let dir = tempfile::tempdir().unwrap();
        let stats = write_benchmark(&option_request(
            dir.path(),
            Format::Tbl,
            Some(2),
            1,
            scale_factor,
            dimensions(width),
        ))
        .unwrap();
        stats
            .iter()
            .filter(|stats| stats.table == "vectors")
            .map(|stats| stats.bytes as f64)
            .sum::<f64>()
            / scale_factor
    };
    let reference = bytes(128);
    for width in [1, 2, 7, 64, 129, 1_536, 65_536, 131_072, 1_048_576] {
        let ratio = bytes(width) / reference;
        assert!((0.75..=1.25).contains(&ratio), "{width}: {ratio}");
    }
}

#[test]
fn generated_rows_equal_the_reported_counts_and_schemas() {
    for (table, rows) in row_counts(vector_search(), 0.01, &GeneratorOptions::Default).unwrap() {
        let reader = record_batches(&table_request(table, 0.01, None)).unwrap();
        let schema = table_schema(vector_search(), table, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            arrow::record_batch::RecordBatchReader::schema(&reader),
            schema
        );
        let generated: usize = reader.map(|batch| batch.unwrap().num_rows()).sum();
        assert_eq!(generated as u64, rows, "{table}");
    }
}

#[test]
fn key_ranges_are_exact() {
    let ranges = key_ranges(vector_search(), 0.01, &GeneratorOptions::Default).unwrap();
    let range = |column: &str| ranges.iter().find(|r| r.column == column).unwrap();
    assert_eq!((range("id").min, range("id").max), (1, 10_000));
    assert_eq!((range("query_id").min, range("query_id").max), (1, 100));
}

#[test]
fn keys_categories_and_unit_vectors_follow_the_legacy_rules() {
    let vectors = whole_table("vectors", 0.01);
    let ids = vectors
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let categories = vectors
        .column_by_name("category")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let docs = vectors
        .column_by_name("doc_id")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    for row in 0..vectors.num_rows() {
        let id = row as i64 + 1;
        assert_eq!(ids.value(row), id);
        assert_eq!(
            categories.value(row),
            format!("category_{:02}", id % 10 + 1)
        );
        assert_eq!(docs.value(row), format!("doc_{id}"));
    }
    for (table, column) in [("vectors", "embedding"), ("vector_queries", "query_vector")] {
        let batch = whole_table(table, 0.01);
        let list = batch
            .column_by_name(column)
            .unwrap()
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert_eq!(list.value_length(), 128);
        assert_eq!(list.null_count(), 0);
        let values = list
            .values()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        for row in 0..list.len() {
            let norm: f64 = (0..128)
                .map(|index| f64::from(values.value(row * 128 + index)).powi(2))
                .sum();
            assert!((norm - 1.0).abs() < 1e-5, "{table} row {row}: {norm}");
        }
    }
    let queries = whole_table("vector_queries", 0.01);
    let query_ids = queries
        .column_by_name("query_id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(
        query_ids.values().to_vec(),
        (1..=100_i64).collect::<Vec<_>>()
    );
}

#[test]
fn files_are_identical_for_one_four_and_default_threads() {
    for format in [Format::Tbl, Format::Parquet] {
        let runs: Vec<_> = [Some(1), Some(4), None]
            .into_iter()
            .map(|threads| {
                let dir = tempfile::tempdir().unwrap();
                digests(&request(dir.path(), format, threads, 1, 0.01, None))
            })
            .collect();
        assert_eq!(runs[0], runs[1], "{format:?}");
        assert_eq!(runs[0], runs[2], "{format:?}");
    }
}

#[test]
fn delimited_files_are_pipe_csv_with_one_header_and_bracketed_vectors() {
    let dir = tempfile::tempdir().unwrap();
    write_benchmark(&request(dir.path(), Format::Tbl, Some(2), 1, 0.01, None)).unwrap();
    let vectors = fs::read_to_string(dir.path().join("vectors.csv")).unwrap();
    let mut lines = vectors.lines();
    assert_eq!(lines.next().unwrap(), "id|embedding|category|doc_id");
    let first: Vec<&str> = lines.next().unwrap().split('|').collect();
    assert_eq!(first[0], "1");
    assert_eq!(first[2], "category_02");
    assert_eq!(first[3], "doc_1");
    assert!(first[1].starts_with('[') && first[1].ends_with(']'));
    assert_eq!(first[1].split(',').count(), 128);
    assert_eq!(vectors.lines().count(), 10_001);
    let queries = fs::read_to_string(dir.path().join("vector_queries.csv")).unwrap();
    assert_eq!(queries.lines().next().unwrap(), "query_id|query_vector");
    assert_eq!(queries.lines().count(), 101);
}

#[test]
fn delimited_parts_concatenate_to_the_single_file() {
    let (whole, split) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_benchmark(&request(whole.path(), Format::Tbl, Some(2), 1, 0.01, None)).unwrap();
    let stats =
        write_benchmark(&request(split.path(), Format::Tbl, Some(3), 3, 0.01, None)).unwrap();
    for table in TABLES {
        let files: Vec<_> = stats.iter().filter(|stats| stats.table == table).collect();
        assert_eq!(
            files.len(),
            if table == "vector_queries" { 1 } else { 3 },
            "{table}"
        );
        let joined: Vec<u8> = files
            .iter()
            .flat_map(|file| fs::read(&file.path).unwrap())
            .collect();
        assert_eq!(
            joined,
            fs::read(whole.path().join(format!("{table}.csv"))).unwrap(),
            "{table}"
        );
    }
}

#[test]
fn seeds_select_the_stream_and_default_to_42() {
    let hash = |seed| {
        let dir = tempfile::tempdir().unwrap();
        digests(&request(dir.path(), Format::Tbl, Some(2), 1, 0.01, seed))
    };
    assert_eq!(hash(None), hash(Some(42)));
    let (other, default) = (hash(Some(43)), hash(None));
    for table in 0..TABLES.len() {
        assert_ne!(other[table], default[table], "{}", TABLES[table]);
    }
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

#[test]
fn generate_table_parts_equal_the_matching_slice_of_the_whole_table() {
    let parts = 3;
    let whole = whole_table("vectors", 0.01);
    let rows = whole.num_rows() as u128;
    for part in 1..=parts {
        let request = TableRequest {
            part,
            parts,
            ..table_request("vectors", 0.01, None)
        };
        let reader = record_batches(&request).unwrap();
        let schema = reader.schema();
        let batches: Vec<_> = reader.map(Result::unwrap).collect();
        let joined = arrow::compute::concat_batches(&schema, &batches).unwrap();
        let start = (rows * (part as u128 - 1) / parts as u128) as usize;
        let end = (rows * part as u128 / parts as u128) as usize;
        assert_eq!(joined, whole.slice(start, end - start), "part {part}");
    }
}

fn dimensions(dimensions: usize) -> GeneratorOptions {
    GeneratorOptions::VectorSearch(VectorSearchOptions { dimensions })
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
    let reader = record_batches(&TableRequest {
        options,
        ..table_request(table, scale_factor, None)
    })
    .unwrap();
    let schema = arrow::record_batch::RecordBatchReader::schema(&reader);
    let batches: Vec<_> = reader.map(Result::unwrap).collect();
    arrow::compute::concat_batches(&schema, &batches).unwrap()
}

const OPTION_SCALE: f64 = 0.001;
const OPTION_DIMENSIONS: [usize; 3] = [1, 128, 1536];
const OPTION_GOLDENS: &[(usize, &str, &str, u64, &str)] = &[
    (
        1,
        "tbl",
        "vectors",
        34599,
        "0bbfb953ebc634cd23f629bd262e1bc6e154f4a46e9e7840f24cc62090bbf512",
    ),
    (
        1,
        "tbl",
        "vector_queries",
        100,
        "3c84faeffe586f4d743dc51557babda9f1489dd9449dabb9189dbce7d6eff530",
    ),
    (
        1,
        "parquet",
        "vectors",
        34599,
        "27ddeb854e532bb1b28060674eb1170800686102824842f5aa283558ce833b97",
    ),
    (
        1,
        "parquet",
        "vector_queries",
        100,
        "a4cdfb09c312120dedee19e73a86d82e8f08c9c0d0243ab0440c185d52a20fd2",
    ),
    (
        128,
        "tbl",
        "vectors",
        1000,
        "327fa8a6304baad5775689add1101b4d2a5cf7850f70a6b35afa21fede6a88eb",
    ),
    (
        128,
        "tbl",
        "vector_queries",
        100,
        "19e7f8e71bad82c199225f5e29ba80b72a11190c0c1b82fa446aba9636a8a5ec",
    ),
    (
        128,
        "parquet",
        "vectors",
        1000,
        "7168d0c8a7b3f221a1ccae6de5b996df121bbffcf7df7a8a8378e2539a7e4829",
    ),
    (
        128,
        "parquet",
        "vector_queries",
        100,
        "a574b8ec2878777985c6f8e0b82960511b668da1ce169bad427ff899f400fc3f",
    ),
    (
        1536,
        "tbl",
        "vectors",
        81,
        "8d7cb7af6739f7ad14875265fcdc9436fad5ccfbda7d0fcd25e33821def46855",
    ),
    (
        1536,
        "tbl",
        "vector_queries",
        100,
        "b54d36ed140031274901193f7f68248e587a5e3c374e6104a56a005f6af197fe",
    ),
    (
        1536,
        "parquet",
        "vectors",
        81,
        "f4c29cc0c8f50358a84f5c0e09a1c06af422f5cdc860f31e8b73a50ab3628c90",
    ),
    (
        1536,
        "parquet",
        "vector_queries",
        100,
        "04a3c99ccd3171cc8fde7806659267b9e8dc67fbc73c0a49e468ba11bbdbaf33",
    ),
];

#[test]
fn option_goldens_are_frozen() {
    let mut mismatches = Vec::new();
    for dimensions in OPTION_DIMENSIONS {
        for format in [Format::Tbl, Format::Parquet] {
            let dir = tempfile::tempdir().unwrap();
            let stats = write_benchmark(&option_request(
                dir.path(),
                format,
                Some(3),
                1,
                OPTION_SCALE,
                self::dimensions(dimensions),
            ))
            .unwrap();
            assert_eq!(stats.len(), TABLES.len());
            for stats in stats {
                let hash = Sha256::digest(fs::read(&stats.path).unwrap())
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>();
                let matches = OPTION_GOLDENS.iter().any(|(d, f, t, rows, sha)| {
                    *d == dimensions
                        && *f == format.name()
                        && *t == stats.table
                        && *rows == stats.rows
                        && *sha == hash
                });
                if !matches {
                    mismatches.push(format!(
                        "({dimensions}, \"{}\", \"{}\", {}, \"{hash}\"),",
                        format.name(),
                        stats.table,
                        stats.rows
                    ));
                }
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
fn explicit_default_dimensions_are_the_default_output() {
    for format in [Format::Tbl, Format::Parquet] {
        let (default, explicit) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        assert_eq!(
            digests(&request(default.path(), format, Some(2), 1, 0.01, None)),
            digests(&option_request(
                explicit.path(),
                format,
                Some(2),
                1,
                0.01,
                dimensions(128)
            )),
            "{format:?}"
        );
    }
}

#[test]
fn dimensions_set_the_schema_the_row_shape_and_unit_length() {
    for width in [1_usize, 2, 7, 128, 1536] {
        for (table, column) in [("vectors", "embedding"), ("vector_queries", "query_vector")] {
            let options = dimensions(width);
            let schema = table_schema(vector_search(), table, &options).unwrap();
            let batch = option_table(table, OPTION_SCALE, options);
            assert_eq!(batch.schema(), schema);
            let list = batch
                .column_by_name(column)
                .unwrap()
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .unwrap();
            assert_eq!(list.value_length() as usize, width);
            let expected = row_counts(vector_search(), OPTION_SCALE, &dimensions(width)).unwrap();
            assert_eq!(
                list.len() as u64,
                expected.iter().find(|(name, _)| *name == table).unwrap().1
            );
            let values = list
                .values()
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap();
            assert_eq!(values.len(), list.len() * width);
            for row in 0..list.len() {
                let norm: f64 = (0..width)
                    .map(|index| f64::from(values.value(row * width + index)).powi(2))
                    .sum();
                assert!(
                    (norm - 1.0).abs() < 1e-5,
                    "{width} {table} row {row}: {norm}"
                );
            }
            if width == 1 {
                assert!(values.values().iter().all(|value| value.abs() == 1.0));
            }
        }
    }
}

#[test]
fn dimensions_change_only_the_embedding_columns_and_not_the_counts() {
    for width in OPTION_DIMENSIONS {
        let options = dimensions(width);
        let counts = row_counts(vector_search(), 0.01, &options).unwrap();
        let plain_counts = row_counts(vector_search(), 0.01, &GeneratorOptions::Default).unwrap();
        assert_eq!(counts[1], plain_counts[1]);
        let vectors = option_table("vectors", OPTION_SCALE, options);
        let plain = whole_table("vectors", OPTION_SCALE);
        let shared = vectors.num_rows().min(plain.num_rows());
        let others = |batch: &RecordBatch| batch.slice(0, shared).project(&[0, 2, 3]).unwrap();
        assert_eq!(others(&vectors), others(&plain));
    }
}

#[test]
fn delimited_vectors_have_one_element_per_dimension() {
    for width in OPTION_DIMENSIONS {
        let dir = tempfile::tempdir().unwrap();
        write_benchmark(&option_request(
            dir.path(),
            Format::Tbl,
            Some(2),
            1,
            OPTION_SCALE,
            dimensions(width),
        ))
        .unwrap();
        for (file, column) in [("vectors.csv", 1), ("vector_queries.csv", 1)] {
            let text = fs::read_to_string(dir.path().join(file)).unwrap();
            let vector = text.lines().nth(1).unwrap().split('|').nth(column).unwrap();
            assert!(vector.starts_with('[') && vector.ends_with(']'));
            assert_eq!(vector.split(',').count(), width, "{file}");
        }
    }
}

#[test]
fn option_files_are_identical_for_one_four_and_default_threads() {
    for width in OPTION_DIMENSIONS {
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
                        OPTION_SCALE,
                        dimensions(width),
                    ))
                })
                .collect();
            assert_eq!(runs[0], runs[1], "{width} {format:?}");
            assert_eq!(runs[0], runs[2], "{width} {format:?}");
        }
    }
}

#[test]
fn option_parts_equal_the_matching_slice_of_the_whole_table() {
    let parts = 3;
    let whole = option_table("vectors", 0.005, dimensions(1536));
    let rows = whole.num_rows() as u128;
    for part in 1..=parts {
        let reader = record_batches(&TableRequest {
            part,
            parts,
            options: dimensions(1536),
            ..table_request("vectors", 0.005, None)
        })
        .unwrap();
        let schema = reader.schema();
        let batches: Vec<_> = reader.map(Result::unwrap).collect();
        let joined = arrow::compute::concat_batches(&schema, &batches).unwrap();
        let start = (rows * (part as u128 - 1) / parts as u128) as usize;
        let end = (rows * part as u128 / parts as u128) as usize;
        assert_eq!(joined, whole.slice(start, end - start), "part {part}");
    }
}

#[test]
fn invalid_dimensions_are_rejected_before_any_output() {
    let dir = tempfile::tempdir().unwrap();
    for width in [0, 1_048_577, usize::MAX] {
        let options = dimensions(width);
        let invalid = |error: Option<Error>| {
            matches!(
                error,
                Some(Error::InvalidOption { benchmark: "vector_search", option: ref found, .. })
                    if found == "dimensions"
            )
        };
        assert!(invalid(row_counts(vector_search(), 0.01, &options).err()));
        assert!(invalid(key_ranges(vector_search(), 0.01, &options).err()));
        assert!(invalid(
            table_schema(vector_search(), "vectors", &options).err()
        ));
        assert!(invalid(
            record_batches(&TableRequest {
                options: options.clone(),
                ..table_request("vectors", 0.01, None)
            })
            .err()
        ));
        assert!(invalid(
            write_benchmark(&option_request(
                dir.path(),
                Format::Tbl,
                Some(1),
                1,
                0.01,
                options
            ))
            .err()
        ));
    }
    for width in [1, 65_537, 1_048_576] {
        assert!(row_counts(vector_search(), 0.01, &dimensions(width)).is_ok());
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn dimension_options_for_another_benchmark_are_rejected() {
    assert!(matches!(
        row_counts(Benchmark::Tpch, 0.01, &dimensions(8)),
        Err(Error::OptionsMismatch { .. })
    ));
    assert!(matches!(
        row_counts(
            vector_search(),
            0.01,
            &GeneratorOptions::TsbsDevops(TsbsDevopsOptions::default())
        ),
        Err(Error::OptionsMismatch { .. })
    ));
}

fn first_batch(table: &str, scale_factor: f64, width: usize) -> RecordBatch {
    let mut reader = record_batches(&TableRequest {
        options: dimensions(width),
        ..table_request(table, scale_factor, None)
    })
    .unwrap();
    reader.next().unwrap().unwrap()
}

fn assert_unit_rows(batch: &RecordBatch, column: &str, width: usize) {
    let list = batch
        .column_by_name(column)
        .unwrap()
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .unwrap();
    assert_eq!(list.value_length() as usize, width);
    let values = list
        .values()
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    assert_eq!(values.len(), list.len() * width);
    for row in 0..list.len() {
        let norm: f64 = values.values()[row * width..(row + 1) * width]
            .iter()
            .map(|value| f64::from(*value).powi(2))
            .sum();
        assert!((norm - 1.0).abs() < 1e-4, "{width} row {row}: {norm}");
    }
}

#[test]
fn dimensions_above_the_former_limit_generate_unit_vectors_on_few_rows() {
    for width in [65_537_usize, 131_072, 1_048_576] {
        let vectors = first_batch("vectors", 1e-6, width);
        assert_eq!(vectors.num_rows(), 1);
        assert_unit_rows(&vectors, "embedding", width);
        assert_eq!(
            vectors.column_by_name("doc_id").unwrap().len(),
            vectors.num_rows()
        );
        let queries = first_batch("vector_queries", 1e-6, width);
        assert_eq!(queries.num_rows(), (32_768 * 128 / width).clamp(1, 100));
        assert_unit_rows(&queries, "query_vector", width);
    }
}

#[test]
fn query_blocks_hold_all_queries_up_to_65536_dimensions_and_shrink_beyond() {
    let queries = |width| {
        let reader = record_batches(&TableRequest {
            options: dimensions(width),
            ..table_request("vector_queries", 1e-6, None)
        })
        .unwrap();
        reader
            .map(|batch| batch.unwrap().num_rows())
            .collect::<Vec<_>>()
    };
    assert_eq!(queries(1_536), [100]);
    assert_eq!(queries(65_536), [100]);
    let wide = queries(262_144);
    assert_eq!(wide.iter().sum::<usize>(), 100);
    assert!(wide.iter().all(|rows| *rows == 16 || *rows == 4));
}

#[test]
fn wide_vectors_are_identical_across_thread_counts_and_split_parts() {
    let width = 70_000;
    let one = digests(&option_request(
        &tempfile::tempdir().unwrap().path().join("one"),
        Format::Parquet,
        Some(1),
        1,
        1e-2,
        dimensions(width),
    ));
    let four = digests(&option_request(
        &tempfile::tempdir().unwrap().path().join("four"),
        Format::Parquet,
        Some(4),
        1,
        1e-2,
        dimensions(width),
    ));
    assert_eq!(one, four);
    let whole = option_table("vectors", 1e-2, dimensions(width));
    assert_eq!(whole.num_rows(), 16);
    assert_unit_rows(&whole, "embedding", width);
}

fn row_group_sizes(path: &Path) -> (Vec<usize>, Vec<i64>, bool) {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let reader = SerializedFileReader::new(fs::File::open(path).unwrap()).unwrap();
    let metadata = reader.metadata();
    let rows = metadata
        .row_groups()
        .iter()
        .map(|group| group.num_rows() as usize)
        .collect();
    let bytes = metadata
        .row_groups()
        .iter()
        .map(|group| group.compressed_size())
        .collect();
    let recorded = metadata
        .file_metadata()
        .key_value_metadata()
        .is_some_and(|entries| {
            entries
                .iter()
                .any(|entry| entry.key == "benchbox.parquet_row_group_bytes")
        });
    (rows, bytes, recorded)
}

#[test]
fn wide_vectors_write_row_groups_under_the_byte_cap_with_identical_rows() {
    const CAP: i64 = 128 << 20;
    const PAGE_OVERHEAD: i64 = 16 << 20;
    for (width, vectors) in [(131_072_usize, 876_usize), (1_048_576, 105)] {
        let mut digests = Vec::new();
        for threads in [Some(1), Some(4)] {
            let dir = tempfile::tempdir().unwrap();
            let stats = write_benchmark(&option_request(
                dir.path(),
                Format::Parquet,
                threads,
                1,
                1.0,
                dimensions(width),
            ))
            .unwrap();
            let file = stats.iter().find(|stats| stats.table == "vectors").unwrap();
            assert_eq!(file.rows as usize, vectors, "{width}");
            let (rows, bytes, recorded) = row_group_sizes(&file.path);
            assert_eq!(rows.iter().sum::<usize>(), vectors, "{width}");
            assert!(rows.len() >= 2, "{width}: {rows:?}");
            assert!(recorded, "{width}");
            assert!(
                bytes.iter().all(|bytes| *bytes <= CAP + PAGE_OVERHEAD),
                "{width}: {bytes:?}"
            );
            assert!(
                rows.iter()
                    .all(|rows| *rows * (width * size_of::<f32>() + 128) <= CAP as usize),
                "{width}: {rows:?}"
            );
            let mut digest = Sha256::new();
            let mut input = fs::File::open(&file.path).unwrap();
            let mut buffer = [0; 16 * 1024];
            loop {
                let read = input.read(&mut buffer).unwrap();
                if read == 0 {
                    break;
                }
                digest.update(&buffer[..read]);
            }
            digests.push(digest.finalize());
        }
        assert_eq!(digests[0], digests[1], "{width}");
    }
}

#[test]
fn row_groups_that_stay_under_the_cap_carry_no_cap_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let stats = write_benchmark(&option_request(
        dir.path(),
        Format::Parquet,
        Some(2),
        1,
        0.001,
        dimensions(1_536),
    ))
    .unwrap();
    for file in stats {
        let (rows, _, recorded) = row_group_sizes(&file.path);
        assert_eq!(rows.len(), 1, "{}", file.table);
        assert!(!recorded, "{}", file.table);
    }
}
