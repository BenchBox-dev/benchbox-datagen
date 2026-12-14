use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;

use arrow::array::{Array, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray};
use arrow::record_batch::RecordBatch;
use benchbox_datagen_core::{
    Benchmark, Error, Format, GeneratorOptions, OutputRequest, TableRequest, key_ranges,
    record_batches, row_counts, table_schema, write_benchmark,
};
use sha2::{Digest, Sha256};

fn bench() -> Benchmark {
    "nyctaxi".parse().unwrap()
}

const TABLES: [&str; 5] = [
    "taxi_zones",
    "trips",
    "green_trips",
    "hvfhv_trips",
    "fhv_trips",
];
const SEEDED: [&str; 4] = ["trips", "green_trips", "hvfhv_trips", "fhv_trips"];
const SCALE: f64 = 0.01;
const SECOND_SCALE: f64 = 0.2;

const GOLDENS: &[(&str, &str, &str, &str)] = &[
    (
        "tbl",
        "0.01",
        "taxi_zones",
        "0d43edf485d9fa36ed1393a5636cd84728b90876af957d09590ae542634fe8c8",
    ),
    (
        "tbl",
        "0.01",
        "trips",
        "4b4c9500003a420cbc401358ef49b2ee21a4d48b0fb0961dbac5016fcab1026a",
    ),
    (
        "tbl",
        "0.01",
        "green_trips",
        "2e41b59630a96e1effb72f52d1c7a5efff1a56396fa6831c03dcfa13bb2e34b1",
    ),
    (
        "tbl",
        "0.01",
        "hvfhv_trips",
        "6b3e9f24f1531e341e6ebea2cdb24b1f37f5f6a2f41e3ed06692f8ed48e708b4",
    ),
    (
        "tbl",
        "0.01",
        "fhv_trips",
        "ab74438a5643472cf54fe8a640771a13a78880405ed0baf0a4c4737cbdff85ab",
    ),
    (
        "tbl",
        "0.2",
        "taxi_zones",
        "0d43edf485d9fa36ed1393a5636cd84728b90876af957d09590ae542634fe8c8",
    ),
    (
        "tbl",
        "0.2",
        "trips",
        "d6e3e0165b4cfd60727a87c23cc2ac823c5b6635ac447797091d804d651c2f74",
    ),
    (
        "tbl",
        "0.2",
        "green_trips",
        "df709ffe9664247b21c185696b1fc5ebe3a4a89b503655b0878b3dffd27b4442",
    ),
    (
        "tbl",
        "0.2",
        "hvfhv_trips",
        "b9a9f488594deef1aeb8db2dd2fa493834e00c3540b5f5abafd304ed591e29bd",
    ),
    (
        "tbl",
        "0.2",
        "fhv_trips",
        "4f90145a59bae22e065b590bf47d06ac691e5ae062b3f7b8e7e619a8913eb256",
    ),
    (
        "parquet",
        "0.01",
        "taxi_zones",
        "cfe1822667b0a2ee8c2dd4868bd652c9ffe8f55cabe2bca9fe3cb1efd659d653",
    ),
    (
        "parquet",
        "0.01",
        "trips",
        "528112005c99e30efaae5813c72fe50e67c763215c5df9dbba25a6170873221d",
    ),
    (
        "parquet",
        "0.01",
        "green_trips",
        "e7f4241c75ff8dfd5dfddf6d197af6d5ade17246c0af775821d3740230e3f848",
    ),
    (
        "parquet",
        "0.01",
        "hvfhv_trips",
        "1d2e1b83ff7af569c00a076aa457c1e32e434d0a2a83ede684cd76053a18ad90",
    ),
    (
        "parquet",
        "0.01",
        "fhv_trips",
        "71f1c47045ed304c471f9557660e43069d42104e64ca87c92b3f07eaed221e27",
    ),
    (
        "parquet",
        "0.2",
        "taxi_zones",
        "cfe1822667b0a2ee8c2dd4868bd652c9ffe8f55cabe2bca9fe3cb1efd659d653",
    ),
    (
        "parquet",
        "0.2",
        "trips",
        "c44482c74fb1a67ac5126af3386aac1149785b3c33148832e7ab7cc1f522507f",
    ),
    (
        "parquet",
        "0.2",
        "green_trips",
        "3aff467cc262e350cd0c81fc47b6abe89c3bd379108793717ef870ecfe5ebc1d",
    ),
    (
        "parquet",
        "0.2",
        "hvfhv_trips",
        "eedce7eb9c77fb0093bcaab87e59d8ce4e7373fddd1663d730c79aa6973ca4f4",
    ),
    (
        "parquet",
        "0.2",
        "fhv_trips",
        "a28421f0af60b427e203cc8cc16b88ebfe79288e7a21fdaca11e77df1e6c6a9b",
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

const MICROS_PER_DAY: i64 = 86_400_000_000;
const START_2019: i64 = 1_546_300_800_000_000;
const END_2019: i64 = START_2019 + 365 * MICROS_PER_DAY;

#[test]
fn row_counts_follow_the_legacy_sampling_rule() {
    let expected = [
        (0.01, [265, 12_000, 2_400, 27_500, 1_200]),
        (0.1, [265, 120_000, 24_000, 275_000, 12_000]),
        (1.0, [265, 1_200_000, 240_000, 2_750_000, 120_000]),
        (10.0, [265, 12_000_000, 2_400_000, 27_500_000, 1_200_000]),
        (100.0, [265, 12_000_000, 2_400_000, 27_500_000, 1_200_000]),
        (1e-9, [265, 1_200, 600, 1_100, 300]),
    ];
    for (scale_factor, rows) in expected {
        let counts = row_counts(bench(), scale_factor, &GeneratorOptions::Default).unwrap();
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
fn trip_ids_are_zero_based_and_key_ranges_are_exact() {
    let ranges = key_ranges(bench(), SCALE, &GeneratorOptions::Default).unwrap();
    for table in &TABLES[1..] {
        let rows = whole_table(table, SCALE);
        let ids = column::<Int64Array>(&rows, "trip_id");
        let expected: Vec<i64> = (0..rows.num_rows() as i64).collect();
        assert_eq!(ids.values().to_vec(), expected, "{table}");
        let range = ranges
            .iter()
            .find(|range| range.table == *table && range.column == "trip_id")
            .unwrap();
        assert_eq!((range.min, range.max), (0, expected.len() as i64 - 1));
    }
    let zones = whole_table("taxi_zones", SCALE);
    let ids = column::<Int64Array>(&zones, "location_id");
    assert_eq!(ids.values().to_vec(), (1..=265).collect::<Vec<i64>>());
    assert!(
        ranges
            .iter()
            .any(|range| range.table == "taxi_zones" && (range.min, range.max) == (1, 265))
    );
}

#[test]
fn metered_trips_stay_inside_the_legacy_domains() {
    for (table, zones, hours) in [
        (
            "trips",
            &[132, 138, 161, 162, 163, 164, 186, 230, 234, 236, 237, 239][..],
            8..=22,
        ),
        ("green_trips", &[][..], 7..=19),
    ] {
        let data = whole_table(table, 0.05);
        let pickup = column::<TimestampMicrosecondArray>(&data, "pickup_datetime");
        let dropoff = column::<TimestampMicrosecondArray>(&data, "dropoff_datetime");
        let pickup_zone = column::<Int64Array>(&data, "pickup_location_id");
        let distance = column::<Float64Array>(&data, "trip_distance");
        let fare = column::<Float64Array>(&data, "fare_amount");
        let total = column::<Float64Array>(&data, "total_amount");
        for row in 0..data.num_rows() {
            assert!((START_2019..END_2019).contains(&pickup.value(row)));
            let hour = pickup.value(row).rem_euclid(MICROS_PER_DAY) / 3_600_000_000;
            assert!(hours.contains(&hour), "{table} hour {hour}");
            assert_eq!(pickup.value(row) % 60_000_000, 0);
            assert!(dropoff.value(row) > pickup.value(row));
            if !zones.is_empty() {
                assert!(zones.contains(&pickup_zone.value(row)));
            } else {
                assert!((1..=265).contains(&pickup_zone.value(row)));
            }
            assert!(distance.value(row) >= 0.1);
            assert!(fare.value(row) >= 2.5);
            assert!(total.value(row) >= fare.value(row));
        }
    }
}

#[test]
fn hvfhv_trips_start_in_february_and_follow_the_fee_rules() {
    let data = whole_table("hvfhv_trips", 0.05);
    let request = column::<TimestampMicrosecondArray>(&data, "request_datetime");
    let on_scene = column::<TimestampMicrosecondArray>(&data, "on_scene_datetime");
    let pickup = column::<TimestampMicrosecondArray>(&data, "pickup_datetime");
    let dropoff = column::<TimestampMicrosecondArray>(&data, "dropoff_datetime");
    let seconds = column::<Int64Array>(&data, "trip_time");
    let fare = column::<Float64Array>(&data, "base_passenger_fare");
    let pay = column::<Float64Array>(&data, "driver_pay");
    let license = column::<StringArray>(&data, "hvfhs_license_num");
    let dispatching = column::<StringArray>(&data, "dispatching_base_num");
    let originating = column::<StringArray>(&data, "originating_base_num");
    let first = START_2019 + 31 * MICROS_PER_DAY;
    let mut counts = std::collections::HashMap::new();
    for row in 0..data.num_rows() {
        assert!(pickup.value(row) >= first, "no January trips");
        assert!(request.value(row) < pickup.value(row));
        assert_eq!(on_scene.value(row), pickup.value(row));
        assert_eq!(
            dropoff.value(row) - pickup.value(row),
            seconds.value(row) * 1_000_000
        );
        assert!((pay.value(row) - fare.value(row) * 0.6).abs() <= 0.02);
        assert_eq!(dispatching.value(row), originating.value(row));
        assert!(dispatching.value(row).starts_with('B'));
        *counts.entry(license.value(row)).or_insert(0_usize) += 1;
    }
    let share = |code: &str| counts[code] as f64 / data.num_rows() as f64;
    assert!((share("HV0003") - 0.55).abs() < 0.03);
    assert!((share("HV0005") - 0.30).abs() < 0.03);
    assert!((share("HV0002") - 0.10).abs() < 0.03);
    assert!((share("HV0004") - 0.05).abs() < 0.03);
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
    assert_eq!(
        names,
        [
            "fhv_trips.csv",
            "green_trips.csv",
            "hvfhv_trips.csv",
            "taxi_zones.csv",
            "trips.csv"
        ]
    );
    let first = |table: &str| {
        let text = fs::read_to_string(dir.path().join(format!("{table}.csv"))).unwrap();
        let mut lines = text.lines();
        (
            lines.next().unwrap().to_owned(),
            lines.next().unwrap().to_owned(),
        )
    };
    assert_eq!(
        first("trips").0,
        "trip_id,vendor_id,pickup_datetime,dropoff_datetime,passenger_count,trip_distance,pickup_location_id,dropoff_location_id,rate_code_id,store_and_fwd_flag,payment_type,fare_amount,extra,mta_tax,tip_amount,tolls_amount,improvement_surcharge,congestion_surcharge,airport_fee,total_amount"
    );
    assert_eq!(
        first("green_trips").0,
        "trip_id,vendor_id,pickup_datetime,dropoff_datetime,store_and_fwd_flag,rate_code_id,pickup_location_id,dropoff_location_id,passenger_count,trip_distance,fare_amount,extra,mta_tax,tip_amount,tolls_amount,ehail_fee,improvement_surcharge,total_amount,payment_type,trip_type,congestion_surcharge"
    );
    assert_eq!(
        first("hvfhv_trips").0,
        "trip_id,hvfhs_license_num,dispatching_base_num,originating_base_num,request_datetime,on_scene_datetime,pickup_datetime,dropoff_datetime,pickup_location_id,dropoff_location_id,trip_miles,trip_time,base_passenger_fare,tolls,bcf,sales_tax,congestion_surcharge,airport_fee,tips,driver_pay,shared_request_flag,shared_match_flag,access_a_ride_flag,wav_request_flag,wav_match_flag"
    );
    assert_eq!(
        first("fhv_trips").0,
        "trip_id,dispatching_base_num,affiliated_base_number,pickup_datetime,dropoff_datetime,pickup_location_id,dropoff_location_id,sr_flag"
    );
    assert_eq!(
        first("taxi_zones").0,
        "location_id,borough,zone,service_zone"
    );
    assert_eq!(first("taxi_zones").1, "1,EWR,Newark Airport,EWR");
    let row = first("trips").1;
    let fields: Vec<&str> = row.split(',').collect();
    assert_eq!(fields.len(), 20);
    assert_eq!(fields[0], "0");
    assert!(fields[2].starts_with("2019-") && fields[2].len() == 19);
    assert!(matches!(fields[4], "1" | "2" | "3"));
    assert_eq!(fields[8], "1");
    assert_eq!(fields[9], "N");
    assert_eq!(fields[13], "0.50");
    assert_eq!(fields[16], "0.30");
    assert_eq!(fields[18], "0.00");
    for index in [5, 11, 12, 14, 15, 17, 19] {
        let (_, fraction) = fields[index].split_once('.').unwrap();
        assert_eq!(fraction.len(), 2, "{}", fields[index]);
    }
}

#[test]
fn the_second_scale_reaches_the_legacy_sample_rate() {
    let counts = row_counts(bench(), SECOND_SCALE, &GeneratorOptions::Default).unwrap();
    assert_eq!(
        counts.iter().map(|(_, rows)| *rows).collect::<Vec<_>>(),
        [265, 240_000, 48_000, 550_000, 24_000]
    );
}

#[test]
fn oversized_scales_saturate_and_invalid_scales_are_rejected() {
    assert_eq!(
        row_counts(bench(), 1e9, &GeneratorOptions::Default).unwrap(),
        row_counts(bench(), 10.0, &GeneratorOptions::Default).unwrap()
    );
    for invalid in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        assert!(matches!(
            row_counts(bench(), invalid, &GeneratorOptions::Default),
            Err(Error::InvalidScaleFactor(_))
        ));
    }
}

#[test]
fn bounded_parquet_equals_the_buffered_table_writer_bytes() {
    use arrow::record_batch::RecordBatchReader;
    use benchbox_datagen_writers::{Compression, ParquetTableWriter, ROW_GROUP_ROWS};

    for (table, scale_factor) in [("trips", 0.2), ("hvfhv_trips", 0.05)] {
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
