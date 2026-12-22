use std::collections::HashSet;
use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::LazyLock;

use arrow::array::{Array, Int64Array, StringArray};
use benchbox_datagen_core::{
    Benchmark, Format, GeneratorOptions, OutputRequest, TableRequest, key_ranges, record_batches,
    row_counts, table_schema, write_benchmark,
};
use sha2::{Digest, Sha256};

fn joinorder() -> Benchmark {
    "joinorder_synthetic".parse().unwrap()
}

const TABLES: [&str; 21] = [
    "kind_type",
    "company_type",
    "info_type",
    "role_type",
    "comp_cast_type",
    "link_type",
    "title",
    "name",
    "company_name",
    "keyword",
    "char_name",
    "cast_info",
    "movie_companies",
    "movie_info",
    "movie_info_idx",
    "movie_keyword",
    "movie_link",
    "person_info",
    "complete_cast",
    "aka_name",
    "aka_title",
];

const GOLDEN_FILE: &str = include_str!("../../../tests/data/goldens/joinorder_synthetic.json");

static GOLDENS: LazyLock<Vec<(String, String, String, String)>> = LazyLock::new(|| {
    let file: serde_json::Value = serde_json::from_str(GOLDEN_FILE).unwrap();
    serde_json::from_value(file["goldens"].clone()).unwrap()
});

fn expected_rows(scale_factor: f64) -> Vec<u64> {
    let scaled = |base: u64| ((base as f64 * scale_factor) as u64).max(1);
    vec![
        7,
        4,
        24,
        12,
        4,
        18,
        scaled(500_000) + 60,
        scaled(800_000) + 60,
        scaled(60_000) + 60,
        scaled(24_000) + 60,
        scaled(600_000),
        scaled(7_000_000),
        scaled(520_000),
        scaled(3_000_000),
        scaled(280_000),
        scaled(1_000_000),
        scaled(6_000),
        scaled(600_000),
        scaled(30_000),
        scaled(180_000),
        scaled(80_000),
    ]
}

fn request(
    dir: &Path,
    format: Format,
    threads: Option<usize>,
    parts: i32,
    scale_factor: f64,
    seed: Option<u64>,
) -> OutputRequest {
    OutputRequest {
        benchmark: joinorder(),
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
        digests: false,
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
        benchmark: joinorder(),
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

fn int_column(table: &str, scale_factor: f64, column: &str) -> Vec<Option<i64>> {
    let batch = whole_table(table, scale_factor);
    let array = batch
        .column_by_name(column)
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    array.iter().collect()
}

fn text_column(table: &str, scale_factor: f64, column: &str) -> Vec<Option<String>> {
    let batch = whole_table(table, scale_factor);
    let array = batch
        .column_by_name(column)
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    array.iter().map(|value| value.map(str::to_owned)).collect()
}

#[test]
fn row_counts_follow_the_legacy_scale_rules_at_every_supported_scale() {
    for scale_factor in [0.01, 0.1, 0.5, 1.0, 2.0, 10.0] {
        let counts = row_counts(joinorder(), scale_factor, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            counts.iter().map(|(table, _)| *table).collect::<Vec<_>>(),
            TABLES
        );
        assert_eq!(
            counts.iter().map(|(_, rows)| *rows).collect::<Vec<_>>(),
            expected_rows(scale_factor),
            "sf={scale_factor}"
        );
    }
    let at_one: Vec<u64> = row_counts(joinorder(), 1.0, &GeneratorOptions::Default)
        .unwrap()
        .iter()
        .map(|(_, rows)| *rows)
        .collect();
    assert_eq!(at_one[6], 500_060);
    assert_eq!(at_one[11], 7_000_000);
}

#[test]
fn generated_rows_equal_the_reported_counts_and_schemas() {
    for (table, rows) in row_counts(joinorder(), 0.01, &GeneratorOptions::Default).unwrap() {
        let reader = record_batches(&table_request(table, 0.01, None)).unwrap();
        let schema = table_schema(joinorder(), table, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            arrow::record_batch::RecordBatchReader::schema(&reader),
            schema
        );
        let generated: usize = reader.map(|batch| batch.unwrap().num_rows()).sum();
        assert_eq!(generated as u64, rows, "{table}");
    }
}

#[test]
fn keys_are_dense_and_foreign_keys_stay_inside_their_ranges() {
    let scale_factor = 0.1;
    for table in TABLES {
        let ids: Vec<i64> = int_column(table, scale_factor, "id")
            .into_iter()
            .map(Option::unwrap)
            .collect();
        assert_eq!(ids, (1..=ids.len() as i64).collect::<Vec<_>>(), "{table}");
    }
    let ranges = key_ranges(joinorder(), scale_factor, &GeneratorOptions::Default).unwrap();
    let mut checked = 0;
    for range in ranges.iter().filter(|range| range.column != "id") {
        let observed: Vec<i64> = int_column(range.table, scale_factor, range.column)
            .into_iter()
            .flatten()
            .collect();
        assert!(
            observed
                .iter()
                .all(|value| (range.min..=range.max).contains(value)),
            "{}.{}",
            range.table,
            range.column
        );
        checked += 1;
    }
    assert_eq!(checked, 25);
    let titles: HashSet<i64> = int_column("title", scale_factor, "id")
        .into_iter()
        .flatten()
        .collect();
    for (table, column) in [
        ("cast_info", "movie_id"),
        ("movie_companies", "movie_id"),
        ("movie_info", "movie_id"),
        ("movie_keyword", "movie_id"),
        ("movie_link", "linked_movie_id"),
        ("complete_cast", "movie_id"),
    ] {
        assert!(
            int_column(table, scale_factor, column)
                .into_iter()
                .flatten()
                .all(|value| titles.contains(&value)),
            "{table}.{column}"
        );
    }
}

#[test]
fn planted_golden_entities_are_wired_into_the_first_sixty_relationship_rows() {
    let scale_factor = 0.01;
    let titles = int_column("title", scale_factor, "id").len() as i64;
    let movie_ids = int_column("cast_info", scale_factor, "movie_id");
    for (index, movie) in movie_ids.iter().take(60).enumerate() {
        assert_eq!(*movie, Some(titles - 59 + index as i64));
    }
    let names = text_column("title", scale_factor, "title");
    assert_eq!(
        names[titles as usize - 60].as_deref(),
        Some("Golden Adventure 0")
    );
    let notes = text_column("cast_info", scale_factor, "note");
    assert_eq!(notes[0].as_deref(), Some("(voice) (uncredited)"));
    assert_eq!(notes[2].as_deref(), Some("(producer)"));
    let infos = text_column("movie_info", scale_factor, "info");
    assert_eq!(infos[0].as_deref(), Some("Sweden"));
    assert_eq!(infos[1].as_deref(), Some("Germany"));
    let episodes = int_column("title", scale_factor, "episode_nr");
    assert_eq!(episodes[titles as usize - 60], Some(50));
    assert_eq!(episodes[titles as usize - 59], None);
}

#[test]
fn csv_output_has_no_header_and_writes_nulls_as_empty_fields() {
    let dir = tempfile::tempdir().unwrap();
    write_benchmark(&request(dir.path(), Format::Tbl, Some(1), 1, 0.01, None)).unwrap();
    let kinds = fs::read_to_string(dir.path().join("kind_type.csv")).unwrap();
    assert!(kinds.starts_with("1,movie\n2,tv series\n"));
    let titles = fs::read_to_string(dir.path().join("title.csv")).unwrap();
    let first = titles.lines().next().unwrap();
    assert_eq!(first.split(',').count(), 12);
    assert!(first.starts_with("1,"));
    let aka = fs::read_to_string(dir.path().join("aka_title.csv")).unwrap();
    assert!(aka.lines().next().unwrap().contains(",,,"));
    assert!(!dir.path().join("title.tbl").exists());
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
        assert_eq!(files.len(), 3, "{table}");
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
    let other = hash(Some(43));
    let default = hash(None);
    let constant = [
        "kind_type",
        "company_type",
        "info_type",
        "role_type",
        "comp_cast_type",
        "link_type",
        "char_name",
        "movie_link",
    ];
    for (index, table) in TABLES.iter().enumerate() {
        if constant.contains(table) {
            assert_eq!(other[index], default[index], "{table}");
        } else {
            assert_ne!(other[index], default[index], "{table}");
        }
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
            if expected.map(|e| e.3.as_str()) != Some(hash.as_str()) {
                mismatches.push(format!(
                    "    [\"{name}\", \"{scale}\", \"{table}\", \"{hash}\"],"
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
    for table in ["title", "cast_info", "movie_info", "aka_name"] {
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
        assert_eq!(files.len(), 3, "{table}");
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

#[test]
fn scale_bounds_are_checked_before_metadata_and_output() {
    for scale in [0.009, 2e12, f64::MAX, f64::INFINITY, f64::NAN] {
        assert!(row_counts(joinorder(), scale, &GeneratorOptions::Default).is_err());
        assert!(key_ranges(joinorder(), scale, &GeneratorOptions::Default).is_err());
        assert!(
            benchbox_datagen_core::table_scales(joinorder(), scale, &GeneratorOptions::Default)
                .is_err()
        );
        assert!(record_batches(&table_request("person_info", scale, None)).is_err());
        let dir = tempfile::tempdir().unwrap();
        assert!(
            write_benchmark(&request(dir.path(), Format::Tbl, Some(1), 1, scale, None)).is_err()
        );
    }
    for scale in [0.01, 1.0, 1e12] {
        assert!(row_counts(joinorder(), scale, &GeneratorOptions::Default).is_ok());
        assert!(key_ranges(joinorder(), scale, &GeneratorOptions::Default).is_ok());
    }
}
