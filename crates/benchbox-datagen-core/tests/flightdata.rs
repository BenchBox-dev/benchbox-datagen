use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;

use arrow::array::{Array, Date32Array, Float64Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use benchbox_datagen_core::{
    Benchmark, Error, Format, GeneratorOptions, OutputRequest, TableRequest, key_ranges,
    record_batches, row_counts, table_schema, write_benchmark,
};
use sha2::{Digest, Sha256};

fn bench() -> Benchmark {
    "flightdata".parse().unwrap()
}

const TABLES: [&str; 3] = ["airlines", "airports", "flights"];
const SEEDED: [&str; 1] = ["flights"];
const SCALE: f64 = 0.01;
const SECOND_SCALE: f64 = 0.05;

const GOLDENS: &[(&str, &str, &str, &str)] = &[
    (
        "tbl",
        "0.01",
        "airlines",
        "153d1c44b7d5da05a57c31775b46c8938fb838d670d575d2eabe084a667069d6",
    ),
    (
        "tbl",
        "0.01",
        "airports",
        "44f236eb2ba3ce8daa2f5fa7e6c3a89cc40a2df6691c78c2967c9cbfba7278ce",
    ),
    (
        "tbl",
        "0.01",
        "flights",
        "78df9fc9d7ce89d8686b4407612fc2dbc28eff67991a95e5a5175bb4d834f136",
    ),
    (
        "tbl",
        "0.05",
        "airlines",
        "153d1c44b7d5da05a57c31775b46c8938fb838d670d575d2eabe084a667069d6",
    ),
    (
        "tbl",
        "0.05",
        "airports",
        "44f236eb2ba3ce8daa2f5fa7e6c3a89cc40a2df6691c78c2967c9cbfba7278ce",
    ),
    (
        "tbl",
        "0.05",
        "flights",
        "e904fdc1f3e3339f759b4ad0445743b86c6407f7d09e9ad1a73d9584cc03d8a7",
    ),
    (
        "parquet",
        "0.01",
        "airlines",
        "240b6702f55f59244b3b300f11d068e498fc6ce16009c0d322441684e5f5dbe4",
    ),
    (
        "parquet",
        "0.01",
        "airports",
        "f854a69e76eb5b6be2f992623523374b46285b4cbf92282eec3babdcdb1adcdc",
    ),
    (
        "parquet",
        "0.01",
        "flights",
        "393b323f52e99cf29ada5c9321eb4334e6d8f6b5b41c0d67110fee1679e846d9",
    ),
    (
        "parquet",
        "0.05",
        "airlines",
        "240b6702f55f59244b3b300f11d068e498fc6ce16009c0d322441684e5f5dbe4",
    ),
    (
        "parquet",
        "0.05",
        "airports",
        "f854a69e76eb5b6be2f992623523374b46285b4cbf92282eec3babdcdb1adcdc",
    ),
    (
        "parquet",
        "0.05",
        "flights",
        "f67fe5a54d119a339f23c45e04c5a745eb094e3299aa3958660821b91141e395",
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
        benchmark: bench(),
        scale_factor,
        format,
        compression: None,
        compression_level: None,
        threads: threads.and_then(NonZeroUsize::new),
        parts,
        seed,
        options: GeneratorOptions::Default,
        output_dir: dir.to_path_buf(),
        layout: Default::default(),
    }
}

fn digests(request: &OutputRequest) -> Vec<(String, String)> {
    digests_of(&write_benchmark(request).unwrap())
}

fn digests_of(stats: &[benchbox_datagen_core::FileStats]) -> Vec<(String, String)> {
    stats
        .iter()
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
        benchmark: bench(),
        table: table.to_owned(),
        scale_factor,
        part: 1,
        parts: 1,
        seed,
        options: GeneratorOptions::Default,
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
fn files_are_identical_for_one_four_and_default_threads() {
    for format in [Format::Tbl, Format::Parquet] {
        let runs: Vec<_> = [Some(1), Some(4), None]
            .into_iter()
            .map(|threads| {
                let dir = tempfile::tempdir().unwrap();
                digests(&request(dir.path(), format, threads, 1, SCALE, None))
            })
            .collect();
        assert_eq!(runs[0], runs[1], "{format:?}");
        assert_eq!(runs[0], runs[2], "{format:?}");
    }
}

#[test]
fn delimited_parts_concatenate_to_the_single_file() {
    let (whole, split) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_benchmark(&request(whole.path(), Format::Tbl, Some(2), 1, SCALE, None)).unwrap();
    let stats =
        write_benchmark(&request(split.path(), Format::Tbl, Some(3), 3, SCALE, None)).unwrap();
    for table in TABLES {
        let files: Vec<_> = stats.iter().filter(|stats| stats.table == table).collect();
        assert_eq!(files.len(), 3, "{table}");
        let single = fs::read_to_string(whole.path().join(format!("{table}.csv"))).unwrap();
        let header = single.lines().next().unwrap();
        for (index, file) in files.iter().enumerate() {
            let text = fs::read_to_string(&file.path).unwrap();
            let first = text.lines().next().unwrap_or_default();
            assert_eq!(first == header, index == 0, "{table} part {}", index + 1);
            assert_eq!(
                text.matches(header).count(),
                usize::from(index == 0),
                "{table} part {}",
                index + 1
            );
        }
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
        digests(&request(dir.path(), Format::Tbl, Some(2), 1, SCALE, seed))
    };
    assert_eq!(hash(None), hash(Some(42)));
    let other = hash(Some(43));
    let default = hash(None);
    for (table, (changed, original)) in TABLES.iter().zip(other.iter().zip(&default)) {
        if SEEDED.contains(table) {
            assert_ne!(changed, original, "{table}");
        } else {
            assert_eq!(changed, original, "{table}");
        }
    }
}

#[test]
fn unseeded_benchmarks_reject_a_seed() {
    let dir = tempfile::tempdir().unwrap();
    let mut request = request(dir.path(), Format::Tbl, Some(1), 1, SCALE, Some(7));
    request.benchmark = Benchmark::Tpch;
    assert_eq!(
        write_benchmark(&request).err(),
        Some(Error::SeedNotSupported(Benchmark::Tpch))
    );
}

#[test]
fn golden_hashes_are_frozen() {
    let mut failures = Vec::new();
    for (format, scale, name) in [
        (Format::Tbl, SCALE, "tbl"),
        (Format::Tbl, SECOND_SCALE, "tbl"),
        (Format::Parquet, SCALE, "parquet"),
        (Format::Parquet, SECOND_SCALE, "parquet"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let stats = write_benchmark(&request(dir.path(), format, Some(3), 1, scale, None)).unwrap();
        let rows: std::collections::HashMap<_, _> =
            stats.iter().map(|s| (s.table, s.rows)).collect();
        let actual = digests_of(&stats);
        for (file, hash) in actual {
            let table = file.split('.').next().unwrap();
            let frozen = GOLDENS
                .iter()
                .find(|(f, s, t, _)| *f == name && *s == scale.to_string() && *t == table);
            if frozen.is_none_or(|golden| golden.3 != hash) {
                let count = rows[table];
                failures.push(format!(
                    "(\"{name}\", \"{scale}\", \"{table}\", \"{hash}\"), // rows {count}"
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "goldens differ or are missing:\n{}",
        failures.join("\n")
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
        let whole = whole_table(table, SCALE);
        let rows = whole.num_rows() as u128;
        for part in 1..=parts {
            let start = (rows * (part as u128 - 1) / parts as u128) as usize;
            let end = (rows * part as u128 / parts as u128) as usize;
            assert_eq!(
                part_table(table, SCALE, part, parts),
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
        SCALE,
        None,
    ))
    .unwrap();
    let stats = write_benchmark(&request(
        split.path(),
        Format::Parquet,
        Some(3),
        3,
        SCALE,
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

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<T>()
        .unwrap()
}

fn is_leap(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

fn days_in(year: i64, month: i64) -> i64 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

fn monday_based_weekday(days: i64) -> i64 {
    (days + 3).rem_euclid(7) + 1
}

fn volume(year: i64, month: i64) -> u64 {
    let (low, high) = match year {
        2020 => (5_000_u64, 12_000_u64),
        2021 => (12_000, 18_000),
        _ => (18_000, 25_000),
    };
    let mut z = ((year * 12 + month) as u64).wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    low + (z ^ (z >> 31)) % (high - low + 1)
}

fn window(scale_factor: f64) -> Vec<(i64, i64)> {
    let wanted = (scale_factor * 41.0).round_ties_even().clamp(1.0, 456.0) as usize;
    let (mut year, mut month) = (2024, 12);
    let mut months = Vec::new();
    while months.len() < wanted && year >= 1987 {
        let unavailable = (year == 1987 && month <= 9) || (1990..=1999).contains(&year);
        if !unavailable {
            months.push((year, month));
        }
        month -= 1;
        if month == 0 {
            month = 12;
            year -= 1;
        }
    }
    months
}

fn day_flights(year: i64, month: i64, day: i64) -> u64 {
    let days = days_from_civil(year, month, day);
    let factor = if monday_based_weekday(days) >= 6 {
        0.85
    } else {
        1.0
    };
    (volume(year, month) as f64 * factor) as u64
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn expected_flights(scale_factor: f64) -> u64 {
    window(scale_factor)
        .into_iter()
        .map(|(year, month)| {
            (1..=days_in(year, month))
                .map(|day| day_flights(year, month, day))
                .sum::<u64>()
        })
        .sum()
}

#[test]
fn row_counts_follow_the_month_window_and_daily_volumes() {
    for scale_factor in [0.01, 0.02, 0.05, 0.1, 0.5, 1.0, 10.0, 100.0] {
        let counts = row_counts(bench(), scale_factor, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            counts.iter().map(|(table, _)| *table).collect::<Vec<_>>(),
            TABLES
        );
        assert_eq!(counts[0].1, 25);
        assert_eq!(counts[1].1, 50);
        assert_eq!(
            counts[2].1,
            expected_flights(scale_factor),
            "sf={scale_factor}"
        );
    }
    assert_eq!(window(0.01), [(2024, 12)]);
    assert_eq!(window(0.05), [(2024, 12), (2024, 11)]);
    assert_eq!(window(1.0).len(), 41);
    assert_eq!(window(100.0).len(), 327);
    assert_eq!(
        row_counts(bench(), 10.0, &GeneratorOptions::Default).unwrap(),
        row_counts(bench(), 100.0, &GeneratorOptions::Default).unwrap()
    );
    for invalid in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        assert!(matches!(
            row_counts(bench(), invalid, &GeneratorOptions::Default),
            Err(Error::InvalidScaleFactor(_))
        ));
    }
}

#[test]
fn generated_rows_equal_the_reported_counts_and_schemas() {
    for (table, rows) in row_counts(bench(), SCALE, &GeneratorOptions::Default).unwrap() {
        let reader = record_batches(&table_request(table, SCALE, None)).unwrap();
        let schema = table_schema(bench(), table, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            arrow::record_batch::RecordBatchReader::schema(&reader),
            schema
        );
        let generated: usize = reader.map(|batch| batch.unwrap().num_rows()).sum();
        assert_eq!(generated as u64, rows, "{table}");
    }
}

#[test]
fn flights_are_internally_consistent_and_follow_the_legacy_rules() {
    let data = whole_table("flights", SCALE);
    let rows = data.num_rows();
    let ids = column::<Int64Array>(&data, "flight_id");
    let date = column::<Date32Array>(&data, "flight_date");
    let year = column::<Int64Array>(&data, "year");
    let month = column::<Int64Array>(&data, "month");
    let day = column::<Int64Array>(&data, "day_of_month");
    let weekday = column::<Int64Array>(&data, "day_of_week");
    let carrier = column::<StringArray>(&data, "reporting_airline");
    let number = column::<Int64Array>(&data, "flight_number");
    let origin = column::<StringArray>(&data, "origin");
    let dest = column::<StringArray>(&data, "dest");
    let crs_dep = column::<Int64Array>(&data, "crs_dep_time");
    let crs_arr = column::<Int64Array>(&data, "crs_arr_time");
    let dep_time = column::<Float64Array>(&data, "dep_time");
    let arr_delay = column::<Float64Array>(&data, "arr_delay");
    let cancelled = column::<Int64Array>(&data, "cancelled");
    let code = column::<StringArray>(&data, "cancellation_code");
    let diverted = column::<Int64Array>(&data, "diverted");
    let crs_elapsed = column::<Float64Array>(&data, "crs_elapsed_time");
    let distance = column::<Float64Array>(&data, "distance");
    let causes: Vec<&Float64Array> = [
        "carrier_delay",
        "weather_delay",
        "nas_delay",
        "security_delay",
        "late_aircraft_delay",
    ]
    .iter()
    .map(|name| column::<Float64Array>(&data, name))
    .collect();
    let airlines = ["AA", "DL", "UA", "WN", "B6", "AS", "NK", "F9", "HA", "OO"];
    let mut per_day = std::collections::BTreeMap::new();
    let (mut cancels, mut late) = (0_usize, 0_usize);
    for row in 0..rows {
        assert_eq!(ids.value(row), row as i64 + 1);
        let (y, m, d) = civil(i64::from(date.value(row)));
        assert_eq!(
            (y, m, d),
            (year.value(row), month.value(row), day.value(row))
        );
        assert_eq!(
            monday_based_weekday(i64::from(date.value(row))),
            weekday.value(row)
        );
        *per_day.entry((y, m, d)).or_insert(0_u64) += 1;
        assert!(airlines.contains(&carrier.value(row)));
        assert!((1..=9_999).contains(&number.value(row)));
        assert_ne!(origin.value(row), dest.value(row));
        assert!((500..=2_259).contains(&crs_dep.value(row)));
        assert!((0..2_400).contains(&crs_arr.value(row)));
        assert!((200.0..=2_500.0).contains(&distance.value(row)));
        let miles = distance.value(row);
        assert_eq!(
            crs_elapsed.value(row),
            (60.0_f64).max((60.0 + miles / 500.0 * 45.0).trunc())
        );
        if origin.value(row) == "ATL" && dest.value(row) == "LAX" {
            assert_eq!(miles, 1_946.0);
        }
        if cancelled.value(row) == 1 {
            cancels += 1;
            assert!(matches!(code.value(row), "A" | "B" | "C" | "D"));
            assert_eq!(diverted.value(row), 0);
            assert!(dep_time.is_null(row) && arr_delay.is_null(row));
            for cause in &causes {
                assert!(cause.is_null(row));
            }
        } else {
            assert_eq!(cancelled.value(row), 0);
            assert!(code.is_null(row) && dep_time.is_valid(row) && arr_delay.is_valid(row));
            if arr_delay.value(row) > 15.0 {
                late += 1;
                let sum: f64 = causes.iter().map(|cause| cause.value(row)).sum();
                assert!((sum - arr_delay.value(row)).abs() < 0.35, "row {row}");
            } else {
                for cause in &causes {
                    assert!(cause.is_null(row));
                }
            }
        }
    }
    let share = cancels as f64 / rows as f64;
    assert!(
        (share - 0.03).abs() < 0.003,
        "December cancellations {share}"
    );
    assert!(late as f64 / rows as f64 > 0.05);
    assert_eq!(per_day.len(), 31);
    for ((y, m, d), count) in per_day {
        assert_eq!(count, day_flights(y, m, d), "{y}-{m}-{d}");
    }
}

#[test]
fn clock_times_are_valid_and_elapsed_time_follows_the_row_delays() {
    let data = whole_table("flights", SECOND_SCALE);
    let crs_dep = column::<Int64Array>(&data, "crs_dep_time");
    let crs_arr = column::<Int64Array>(&data, "crs_arr_time");
    let dep_time = column::<Float64Array>(&data, "dep_time");
    let arr_time = column::<Float64Array>(&data, "arr_time");
    let dep_delay = column::<Float64Array>(&data, "dep_delay");
    let arr_delay = column::<Float64Array>(&data, "arr_delay");
    let crs_elapsed = column::<Float64Array>(&data, "crs_elapsed_time");
    let actual = column::<Float64Array>(&data, "actual_elapsed_time");
    let minutes = |hhmm: i64| hhmm / 100 * 60 + hhmm % 100;
    let wrapped = |total: f64| (total.round_ties_even() as i64).rem_euclid(1_440);
    let mut checked = 0;
    for row in 0..data.num_rows() {
        if dep_time.is_null(row) {
            continue;
        }
        checked += 1;
        for time in [dep_time.value(row), arr_time.value(row)] {
            assert!(
                (0.0..2_400.0).contains(&time) && time % 100.0 < 60.0,
                "row {row}: {time}"
            );
            assert_eq!(time.fract(), 0.0, "row {row}");
        }
        assert_eq!(
            minutes(dep_time.value(row) as i64),
            wrapped((minutes(crs_dep.value(row)) as f64) + dep_delay.value(row)),
            "row {row}"
        );
        assert_eq!(
            minutes(arr_time.value(row) as i64),
            wrapped((minutes(crs_arr.value(row)) as f64) + arr_delay.value(row)),
            "row {row}"
        );
        let expected = ((crs_elapsed.value(row) + arr_delay.value(row) - dep_delay.value(row))
            * 10.0)
            .round_ties_even()
            / 10.0;
        assert!(
            (actual.value(row) - expected).abs() < 1e-9,
            "row {row}: {} != {expected}",
            actual.value(row)
        );
    }
    assert!(checked > 100_000);
}

#[test]
fn months_run_from_the_newest_backwards_and_flight_ids_continue() {
    let data = whole_table("flights", 0.05);
    let ids = column::<Int64Array>(&data, "flight_id");
    let year = column::<Int64Array>(&data, "year");
    let month = column::<Int64Array>(&data, "month");
    let mut order = Vec::new();
    for row in 0..data.num_rows() {
        assert_eq!(ids.value(row), row as i64 + 1);
        let key = (year.value(row), month.value(row));
        if order.last() != Some(&key) {
            order.push(key);
        }
    }
    assert_eq!(order, [(2024, 12), (2024, 11)]);
}

#[test]
fn key_ranges_cover_the_flight_ids() {
    let ranges = key_ranges(bench(), SCALE, &GeneratorOptions::Default).unwrap();
    let rows = row_counts(bench(), SCALE, &GeneratorOptions::Default).unwrap()[2].1 as i64;
    assert_eq!(ranges.len(), 1);
    assert_eq!(
        (
            ranges[0].table,
            ranges[0].column,
            ranges[0].min,
            ranges[0].max
        ),
        ("flights", "flight_id", 1, rows)
    );
}

#[test]
fn reference_tables_are_the_legacy_files() {
    let airlines = whole_table("airlines", SCALE);
    let codes = column::<StringArray>(&airlines, "code");
    assert_eq!(codes.value(0), "AA");
    assert_eq!(codes.value(24), "VX");
    let airports = whole_table("airports", SCALE);
    let latitude = column::<Float64Array>(&airports, "latitude");
    assert_eq!(column::<StringArray>(&airports, "code").value(0), "ATL");
    assert_eq!(latitude.value(0), 33.6407);
    assert_eq!(latitude.null_count(), 0);
}

#[test]
fn delimited_text_matches_the_legacy_csv_layout() {
    let dir = tempfile::tempdir().unwrap();
    write_benchmark(&request(dir.path(), Format::Tbl, Some(2), 1, SCALE, None)).unwrap();
    let mut names: Vec<String> = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, ["airlines.csv", "airports.csv", "flights.csv"]);
    let lines = |table: &str| {
        fs::read_to_string(dir.path().join(format!("{table}.csv")))
            .unwrap()
            .lines()
            .take(3)
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        lines("airlines")[..2],
        ["code,name", "AA,American Airlines"]
    );
    assert_eq!(
        lines("airports")[..2],
        [
            "code,name,city,state,latitude,longitude",
            "ATL,Hartsfield-Jackson Atlanta International,Atlanta,GA,33.6407,-84.4277"
        ]
    );
    let flights = lines("flights");
    assert_eq!(
        flights[0],
        "flight_id,flight_date,year,month,day_of_month,day_of_week,reporting_airline,flight_number,origin,dest,crs_dep_time,dep_time,dep_delay,crs_arr_time,arr_time,arr_delay,cancelled,cancellation_code,diverted,crs_elapsed_time,actual_elapsed_time,air_time,distance,carrier_delay,weather_delay,nas_delay,security_delay,late_aircraft_delay"
    );
    let fields: Vec<&str> = flights[1].split(',').collect();
    assert_eq!(fields.len(), 28);
    assert_eq!(fields[0], "1");
    assert!(fields[1].starts_with("2024-12-"));
    assert_eq!(&fields[2..4], ["2024", "12"]);
    let blank = fields.iter().filter(|field| field.is_empty()).count();
    assert!(blank == 0 || fields[16] == "1" || fields[23].is_empty());
}

#[test]
fn bounded_parquet_equals_the_buffered_table_writer_bytes() {
    use arrow::record_batch::RecordBatchReader;
    use benchbox_datagen_writers::{Compression, ParquetTableWriter, ROW_GROUP_ROWS};

    for (table, scale_factor) in [("flights", 0.01)] {
        let dir = tempfile::tempdir().unwrap();
        let stats = write_benchmark(&request(
            dir.path(),
            Format::Parquet,
            None,
            1,
            scale_factor,
            None,
        ))
        .unwrap();
        let written = fs::read(&stats.iter().find(|s| s.table == table).unwrap().path).unwrap();
        let reader = record_batches(&TableRequest {
            benchmark: bench(),
            table: table.into(),
            scale_factor,
            part: 1,
            parts: 1,
            seed: None,
            options: GeneratorOptions::Default,
        })
        .unwrap();
        let mut writer =
            ParquetTableWriter::new(Vec::new(), reader.schema(), Compression::default(), 1)
                .unwrap();
        let mut rows = 0;
        for batch in reader {
            let batch = batch.unwrap();
            rows += batch.num_rows();
            writer.write(batch).unwrap();
        }
        assert!(
            rows > ROW_GROUP_ROWS,
            "{table} needs more than one row group"
        );
        assert!(writer.finish().unwrap().0 == written, "{table}");
    }
}
