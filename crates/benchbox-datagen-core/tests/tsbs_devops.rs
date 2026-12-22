use std::collections::HashSet;
use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::LazyLock;

use arrow::array::{Array, StringArray};
use benchbox_datagen_core::{
    Benchmark, Error, Format, GeneratorOptions, OutputRequest, TableRequest, TsbsDevopsOptions,
    VectorSearchOptions, key_ranges, record_batches, row_counts, table_schema, write_benchmark,
};
use sha2::{Digest, Sha256};

fn tsbs() -> Benchmark {
    "tsbs_devops".parse().unwrap()
}

const TABLES: [&str; 5] = ["tags", "cpu", "mem", "disk", "net"];

const GOLDEN_FILE: &str = include_str!("../../../tests/data/goldens/tsbs_devops.json");

static GOLDENS: LazyLock<Vec<(String, String, String, String)>> = LazyLock::new(|| {
    let file: serde_json::Value = serde_json::from_str(GOLDEN_FILE).unwrap();
    serde_json::from_value(file["goldens"].clone()).unwrap()
});

fn request(
    dir: &Path,
    format: Format,
    threads: Option<usize>,
    parts: i32,
    scale_factor: f64,
    seed: Option<u64>,
) -> OutputRequest {
    OutputRequest {
        benchmark: tsbs(),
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
        benchmark: tsbs(),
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

fn strings(batch: &arrow::record_batch::RecordBatch, column: &str) -> Vec<String> {
    let array = batch
        .column_by_name(column)
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(array.null_count(), 0);
    array
        .iter()
        .map(|value| value.unwrap().to_owned())
        .collect()
}

#[test]
fn oversized_scales_are_rejected_by_metadata_and_write_paths() {
    let max_hosts = (u64::MAX - 65_536) / 34_560;
    let mut scale = max_hosts as f64 / 100.0;
    while (scale * 100.0) as u64 > max_hosts {
        scale = scale.next_down();
    }
    while (scale.next_up() * 100.0) as u64 <= max_hosts {
        scale = scale.next_up();
    }
    assert!(row_counts(tsbs(), scale, &GeneratorOptions::Default).is_ok());
    let invalid = scale.next_up();
    assert!(matches!(
        row_counts(tsbs(), invalid, &GeneratorOptions::Default),
        Err(Error::InvalidScaleFactor(_))
    ));
    assert!(matches!(
        key_ranges(tsbs(), invalid, &GeneratorOptions::Default),
        Err(Error::InvalidScaleFactor(_))
    ));
    let dir = tempfile::tempdir().unwrap();
    assert!(matches!(
        write_benchmark(&request(dir.path(), Format::Tbl, Some(1), 1, invalid, None)),
        Err(Error::InvalidScaleFactor(_))
    ));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn row_counts_follow_the_host_and_timestamp_rules_at_every_gate_scale() {
    let expected = [
        (0.01, [10, 172_800, 172_800, 345_600, 345_600]),
        (0.1, [10, 172_800, 172_800, 345_600, 345_600]),
        (1.0, [100, 1_728_000, 1_728_000, 3_456_000, 3_456_000]),
        (
            10.0,
            [1_000, 17_280_000, 17_280_000, 34_560_000, 34_560_000],
        ),
        (0.25, [25, 432_000, 432_000, 864_000, 864_000]),
        (2.5, [250, 4_320_000, 4_320_000, 8_640_000, 8_640_000]),
        (
            100.0,
            [10_000, 172_800_000, 172_800_000, 345_600_000, 345_600_000],
        ),
    ];
    for (scale_factor, rows) in expected {
        let counts = row_counts(tsbs(), scale_factor, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            counts.iter().map(|(table, _)| *table).collect::<Vec<_>>(),
            TABLES
        );
        assert_eq!(
            counts.iter().map(|(_, rows)| *rows).collect::<Vec<_>>(),
            rows,
            "sf={scale_factor}"
        );
    }
}

#[test]
fn generated_rows_equal_the_reported_counts_and_schemas() {
    for (table, rows) in row_counts(tsbs(), 0.01, &GeneratorOptions::Default).unwrap() {
        let reader = record_batches(&table_request(table, 0.01, None)).unwrap();
        let schema = table_schema(tsbs(), table, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            arrow::record_batch::RecordBatchReader::schema(&reader),
            schema
        );
        let generated: usize = reader.map(|batch| batch.unwrap().num_rows()).sum();
        assert_eq!(generated as u64, rows, "{table}");
    }
}

#[test]
fn hostnames_resolve_and_each_series_is_complete_and_ordered() {
    assert!(
        key_ranges(tsbs(), 0.01, &GeneratorOptions::Default)
            .unwrap()
            .is_empty()
    );
    let tags = whole_table("tags", 0.01);
    let hosts = strings(&tags, "hostname");
    assert_eq!(
        hosts,
        (0..10)
            .map(|host| format!("host_{host}"))
            .collect::<Vec<_>>()
    );
    let known: HashSet<&String> = hosts.iter().collect();
    for (table, per_host, discriminator) in [
        ("cpu", 1, None),
        ("mem", 1, None),
        ("disk", 2, Some("device")),
        ("net", 2, Some("interface")),
    ] {
        let data = whole_table(table, 0.01);
        let names = strings(&data, "hostname");
        assert!(names.iter().all(|name| known.contains(name)), "{table}");
        let series: Vec<String> = discriminator
            .map(|column| strings(&data, column))
            .unwrap_or_else(|| vec![String::new(); names.len()]);
        let stamps = data
            .column_by_name("time")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .unwrap();
        let keys: HashSet<(i64, &String, &String)> = (0..names.len())
            .map(|row| (stamps.value(row), &names[row], &series[row]))
            .collect();
        assert_eq!(keys.len(), names.len(), "{table} keys are unique");
        assert_eq!(names.len(), 10 * per_host * 17_280, "{table}");
        assert_eq!(stamps.value(0), 1_704_067_200_000_000);
        assert_eq!(
            stamps.value(17_279),
            1_704_067_200_000_000 + 17_279 * 10_000_000
        );
        assert_eq!(
            names.iter().collect::<HashSet<_>>().len(),
            10,
            "{table} covers every host"
        );
    }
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
fn delimited_parts_concatenate_to_the_single_file() {
    let (whole, split) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_benchmark(&request(whole.path(), Format::Tbl, Some(2), 1, 0.01, None)).unwrap();
    let stats =
        write_benchmark(&request(split.path(), Format::Tbl, Some(3), 3, 0.01, None)).unwrap();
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
    for table in 0..TABLES.len() {
        assert_ne!(other[table], default[table], "{}", TABLES[table]);
    }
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
fn delimited_text_matches_the_legacy_csv_layout() {
    let dir = tempfile::tempdir().unwrap();
    write_benchmark(&request(dir.path(), Format::Tbl, Some(2), 1, 0.01, None)).unwrap();
    let header = |table: &str| {
        let text = fs::read_to_string(dir.path().join(format!("{table}.csv"))).unwrap();
        let mut lines = text.lines();
        (
            lines.next().unwrap().to_owned(),
            lines.next().unwrap().to_owned(),
        )
    };
    assert_eq!(
        header("cpu").0,
        "time,hostname,usage_user,usage_system,usage_idle,usage_nice,usage_iowait,usage_irq,usage_softirq,usage_steal,usage_guest,usage_guest_nice"
    );
    let row = header("cpu").1;
    let fields: Vec<&str> = row.split(',').collect();
    assert_eq!(fields.len(), 12);
    assert_eq!(fields[0], "2024-01-01 00:00:00");
    assert_eq!(fields[1], "host_0");
    for field in &fields[2..] {
        let (whole, fraction) = field.split_once('.').unwrap();
        assert!(whole.parse::<u32>().is_ok());
        assert_eq!(fraction.len(), 2, "{field}");
    }
    assert!(header("tags").1.starts_with("host_0,us-east-1,dc1,rack-a,"));
    assert!(header("net").1.contains(",eth0,"));
}

#[test]
fn golden_hashes_are_frozen() {
    let mut mismatches: Vec<String> = Vec::new();
    for (format, scale, name) in [
        (Format::Tbl, 0.01, "tbl"),
        (Format::Tbl, 0.2, "tbl"),
        (Format::Parquet, 0.01, "parquet"),
        (Format::Parquet, 0.2, "parquet"),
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
    for table in TABLES {
        let whole = whole_table(table, 0.01);
        let rows = whole.num_rows() as u128;
        for part in 1..=parts {
            let start = (rows * (part as u128 - 1) / parts as u128) as usize;
            let end = (rows * part as u128 / parts as u128) as usize;
            assert_eq!(
                part_table(table, 0.01, part, parts),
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
        0.01,
        None,
    ))
    .unwrap();
    let stats = write_benchmark(&request(
        split.path(),
        Format::Parquet,
        Some(3),
        3,
        0.01,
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

fn tsbs_options(
    num_hosts: Option<u64>,
    duration_days: u64,
    interval_seconds: u64,
) -> GeneratorOptions {
    GeneratorOptions::TsbsDevops(TsbsDevopsOptions {
        num_hosts,
        duration_days,
        interval_seconds,
        ..TsbsDevopsOptions::default()
    })
}

fn option_cases() -> [(&'static str, f64, GeneratorOptions); 2] {
    [
        ("small", 0.01, tsbs_options(Some(3), 1, 60)),
        ("wide", 0.01, tsbs_options(None, 3, 1800)),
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

type OptionGolden = (String, String, String, u64, String);

static OPTION_GOLDENS: LazyLock<Vec<OptionGolden>> = LazyLock::new(|| {
    let file: serde_json::Value = serde_json::from_str(GOLDEN_FILE).unwrap();
    serde_json::from_value(file["option_goldens"].clone()).unwrap()
});

#[test]
fn option_goldens_are_frozen() {
    let mut mismatches = Vec::new();
    for (name, scale, options) in option_cases() {
        for format in [Format::Tbl, Format::Parquet] {
            let dir = tempfile::tempdir().unwrap();
            let stats = write_benchmark(&option_request(
                dir.path(),
                format,
                Some(3),
                1,
                scale,
                options.clone(),
            ))
            .unwrap();
            assert_eq!(stats.len(), TABLES.len());
            for stats in stats {
                let hash = Sha256::digest(fs::read(&stats.path).unwrap())
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>();
                let matches = OPTION_GOLDENS.iter().any(|(n, f, t, rows, sha)| {
                    *n == name
                        && *f == format.name()
                        && *t == stats.table
                        && *rows == stats.rows
                        && *sha == hash
                });
                if !matches {
                    mismatches.push(format!(
                        "[\"{name}\", \"{}\", \"{}\", {}, \"{hash}\"],",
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
fn option_files_are_identical_for_one_four_and_default_threads() {
    for (name, scale, options) in option_cases() {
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
                        scale,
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
fn the_legacy_defaults_given_explicitly_are_the_default_output() {
    for format in [Format::Tbl, Format::Parquet] {
        let default = tempfile::tempdir().unwrap();
        let explicit = tempfile::tempdir().unwrap();
        let ten = tempfile::tempdir().unwrap();
        let expected = digests(&request(default.path(), format, Some(2), 1, 0.01, None));
        for (dir, options) in [
            (&explicit, tsbs_options(None, 2, 10)),
            (&ten, tsbs_options(Some(10), 2, 10)),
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
                expected,
                "{format:?}"
            );
        }
    }
}

#[test]
fn option_row_counts_are_closed_forms_of_hosts_and_timestamps() {
    let counts = |scale, options| {
        row_counts(tsbs(), scale, &options)
            .unwrap()
            .into_iter()
            .map(|(_, rows)| rows)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        counts(0.01, tsbs_options(Some(3), 1, 60)),
        [3, 4_320, 4_320, 8_640, 8_640]
    );
    assert_eq!(
        counts(0.01, tsbs_options(None, 3, 1800)),
        [10, 1_440, 1_440, 2_880, 2_880]
    );
    assert_eq!(
        counts(100.0, tsbs_options(Some(7), 2, 10)),
        [7, 120_960, 120_960, 241_920, 241_920]
    );
    assert_eq!(
        counts(1.0, tsbs_options(None, 1, 7)),
        [100, 1_234_200, 1_234_200, 2_468_400, 2_468_400]
    );
    let rows: Vec<u64> = row_counts(tsbs(), 0.01, &tsbs_options(Some(3), 1, 60))
        .unwrap()
        .into_iter()
        .map(|(_, rows)| rows)
        .collect();
    for (table, expected) in TABLES.iter().zip(rows) {
        let generated: usize = record_batches(&TableRequest {
            options: tsbs_options(Some(3), 1, 60),
            ..table_request(table, 0.01, None)
        })
        .unwrap()
        .map(|batch| batch.unwrap().num_rows())
        .sum();
        assert_eq!(generated as u64, expected, "{table}");
    }
}

#[test]
fn timestamps_follow_the_interval_and_series_follow_num_hosts() {
    let table = |name: &str| {
        let reader = record_batches(&TableRequest {
            options: tsbs_options(Some(3), 1, 60),
            ..table_request(name, 0.01, None)
        })
        .unwrap();
        let schema = arrow::record_batch::RecordBatchReader::schema(&reader);
        let batches: Vec<_> = reader.map(Result::unwrap).collect();
        arrow::compute::concat_batches(&schema, &batches).unwrap()
    };
    let cpu = table("cpu");
    let times = cpu
        .column_by_name("time")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
        .unwrap();
    let hosts = cpu
        .column_by_name("hostname")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    for row in 0..cpu.num_rows() {
        let (host, step) = (row / 1_440, row % 1_440);
        assert_eq!(
            times.value(row),
            1_704_067_200_000_000 + step as i64 * 60_000_000
        );
        assert_eq!(hosts.value(row), format!("host_{host}"));
    }
    assert_eq!(table("tags").num_rows(), 3);
}

#[test]
fn option_parts_concatenate_to_the_single_file() {
    let options = tsbs_options(Some(3), 1, 60);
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
            fs::read(whole.path().join(format!("{table}.csv"))).unwrap(),
            "{table}"
        );
    }
}

#[test]
fn invalid_options_are_rejected_before_any_output() {
    let dir = tempfile::tempdir().unwrap();
    for (options, option) in [
        (tsbs_options(Some(0), 2, 10), "num_hosts"),
        (tsbs_options(None, 0, 10), "duration_days"),
        (tsbs_options(None, 36_501, 10), "duration_days"),
        (tsbs_options(None, 2, 0), "interval_seconds"),
        (tsbs_options(None, 1, 86_401), "interval_seconds"),
        (tsbs_options(Some(u64::MAX), 2, 10), "num_hosts"),
    ] {
        let invalid = |error: Option<Error>| {
            matches!(
                error,
                Some(Error::InvalidOption { benchmark: "tsbs_devops", option: ref found, .. })
                    if found == option
            )
        };
        assert!(
            invalid(row_counts(tsbs(), 0.01, &options).err()),
            "{option}"
        );
        assert!(
            invalid(key_ranges(tsbs(), 0.01, &options).err()),
            "{option}"
        );
        assert!(
            invalid(table_schema(tsbs(), "cpu", &options).err()),
            "{option}"
        );
        assert!(
            invalid(
                record_batches(&TableRequest {
                    options: options.clone(),
                    ..table_request("cpu", 0.01, None)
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
fn options_for_another_benchmark_are_rejected() {
    let vector = GeneratorOptions::VectorSearch(VectorSearchOptions { dimensions: 8 });
    assert!(matches!(
        row_counts(tsbs(), 0.01, &vector),
        Err(Error::OptionsMismatch { .. })
    ));
    let shaped = tsbs_options(Some(3), 1, 60);
    for benchmark in [Benchmark::Tpch, "vector_search".parse().unwrap()] {
        assert!(matches!(
            row_counts(benchmark, 0.01, &shaped),
            Err(Error::OptionsMismatch { .. })
        ));
    }
}

fn starting(year: i64, month: i64, day: i64, hour: i64, microsecond: i64) -> GeneratorOptions {
    GeneratorOptions::TsbsDevops(TsbsDevopsOptions {
        num_hosts: Some(2),
        duration_days: 2,
        interval_seconds: 3_600,
        start_micros: TsbsDevopsOptions::civil_micros(year, month, day, hour, 0, 0, microsecond),
    })
}

fn cpu_with(options: GeneratorOptions) -> arrow::record_batch::RecordBatch {
    let reader = record_batches(&TableRequest {
        options,
        ..table_request("cpu", 0.01, None)
    })
    .unwrap();
    let schema = arrow::record_batch::RecordBatchReader::schema(&reader);
    let batches: Vec<_> = reader.map(Result::unwrap).collect();
    arrow::compute::concat_batches(&schema, &batches).unwrap()
}

#[test]
fn the_default_start_is_2024_01_01_and_explicit_defaults_are_identical() {
    assert_eq!(
        TsbsDevopsOptions::default().start_micros,
        TsbsDevopsOptions::civil_micros(2024, 1, 1, 0, 0, 0, 0)
    );
    assert_eq!(TsbsDevopsOptions::civil_micros(1970, 1, 1, 0, 0, 0, 0), 0);
    let explicit = starting(2024, 1, 1, 0, 0);
    let default = GeneratorOptions::TsbsDevops(TsbsDevopsOptions {
        num_hosts: Some(2),
        duration_days: 2,
        interval_seconds: 3_600,
        ..TsbsDevopsOptions::default()
    });
    assert_eq!(cpu_with(explicit), cpu_with(default));
}

#[test]
fn start_time_shifts_the_timestamps_and_the_diurnal_hour() {
    let times = |batch: &arrow::record_batch::RecordBatch| -> Vec<i64> {
        batch
            .column_by_name("time")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .unwrap()
            .values()
            .to_vec()
    };
    let base = cpu_with(starting(2024, 1, 1, 0, 0));
    let next_day = cpu_with(starting(2024, 1, 2, 0, 0));
    let shifted = cpu_with(starting(2024, 1, 1, 7, 250_000));
    let origin = TsbsDevopsOptions::civil_micros(2024, 1, 1, 7, 0, 0, 250_000);
    assert_eq!(times(&shifted)[0], origin);
    assert_eq!(times(&shifted)[1], origin + 3_600_000_000);
    assert_eq!(times(&shifted)[48], origin);
    let drop_time =
        |batch: &arrow::record_batch::RecordBatch| batch.project(&[1, 2, 3, 4]).unwrap();
    assert_eq!(drop_time(&base), drop_time(&next_day));
    assert_ne!(drop_time(&base), drop_time(&shifted));
}

#[test]
fn the_series_must_stay_within_years_1_to_9999() {
    let valid = [starting(1, 1, 1, 0, 0), starting(9999, 12, 29, 0, 0)];
    for options in valid {
        assert!(row_counts(tsbs(), 0.01, &options).is_ok());
    }
    let invalid = [
        GeneratorOptions::TsbsDevops(TsbsDevopsOptions {
            start_micros: TsbsDevopsOptions::civil_micros(1, 1, 1, 0, 0, 0, 0) - 1,
            ..TsbsDevopsOptions::default()
        }),
        starting(9999, 12, 31, 0, 0),
        starting(9999, 12, 30, 23, 0),
    ];
    for options in invalid {
        assert!(matches!(
            row_counts(tsbs(), 0.01, &options),
            Err(Error::InvalidOption { benchmark: "tsbs_devops", option: ref found, .. })
                if found == "start_time"
        ));
    }
}
