use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;

use arrow::array::{Array, Decimal128Array, Int64Array, StringArray, TimestampMicrosecondArray};
use arrow::record_batch::RecordBatch;
use benchbox_datagen_core::{
    Benchmark, Error, Format, GeneratorOptions, OutputRequest, TableRequest, key_ranges,
    record_batches, row_counts, table_scales, table_schema, write_benchmark,
};
use sha2::{Digest, Sha256};

fn h2odb() -> Benchmark {
    "h2odb".parse().unwrap()
}

const GOLDENS: &[(&str, &str, &str)] = &[
    (
        "tbl",
        "0.01",
        "b7b87c6d432f312682ab4894c90f144dd9df2a1706d6f1d54cab8ea35a191964",
    ),
    (
        "tbl",
        "0.1",
        "dfc69518bb3e8d71ab7cf2bfe0a7b6b0a90b7538121c6d80cbfd1505bff02c50",
    ),
    (
        "parquet",
        "0.01",
        "bfad12e6bae237c27658c0ac99e82f38fad7972f93219d23a6ced927b786cf42",
    ),
    (
        "parquet",
        "0.1",
        "e43b000ff50f08db1a954e9a1ecca05b3602b87fe294d0ccaf33e807d24ad91e",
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
        benchmark: h2odb(),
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

fn table_request(scale_factor: f64, part: i32, parts: i32, seed: Option<u64>) -> TableRequest {
    TableRequest {
        benchmark: h2odb(),
        table: "trips".to_owned(),
        scale_factor,
        part,
        parts,
        seed,
        options: GeneratorOptions::default(),
    }
}

fn trips(scale_factor: f64, part: i32, parts: i32, seed: Option<u64>) -> RecordBatch {
    let reader = record_batches(&table_request(scale_factor, part, parts, seed)).unwrap();
    let schema = reader.schema();
    let batches: Vec<_> = reader.map(Result::unwrap).collect();
    arrow::compute::concat_batches(&schema, &batches).unwrap()
}

fn ints<'a>(batch: &'a RecordBatch, column: &str) -> &'a Int64Array {
    batch
        .column_by_name(column)
        .unwrap()
        .as_any()
        .downcast_ref()
        .unwrap()
}

fn cents<'a>(batch: &'a RecordBatch, column: &str) -> &'a Decimal128Array {
    batch
        .column_by_name(column)
        .unwrap()
        .as_any()
        .downcast_ref()
        .unwrap()
}

fn stamps<'a>(batch: &'a RecordBatch, column: &str) -> &'a TimestampMicrosecondArray {
    batch
        .column_by_name(column)
        .unwrap()
        .as_any()
        .downcast_ref()
        .unwrap()
}

#[test]
fn row_counts_are_closed_form_in_the_scale_factor() {
    for (scale_factor, rows) in [
        (0.0001, 1_000),
        (0.01, 100_000),
        (0.1, 1_000_000),
        (1.0, 10_000_000),
        (2.5, 25_000_000),
        (10.0, 100_000_000),
        (1e-9, 1),
    ] {
        assert_eq!(
            row_counts(h2odb(), scale_factor, &GeneratorOptions::Default).unwrap(),
            vec![("trips", rows)]
        );
    }
}

#[test]
fn generated_rows_equal_the_reported_counts_and_schema() {
    let reader = record_batches(&table_request(0.01, 1, 1, None)).unwrap();
    assert_eq!(
        arrow::record_batch::RecordBatchReader::schema(&reader),
        table_schema(h2odb(), "trips", &GeneratorOptions::Default).unwrap()
    );
    let generated: usize = reader.map(|batch| batch.unwrap().num_rows()).sum();
    assert_eq!(generated, 100_000);
}

#[test]
fn rows_follow_the_legacy_domains_and_money_arithmetic() {
    let batch = trips(0.01, 1, 1, None);
    let first = stamps(&batch, "pickup_datetime");
    let last = stamps(&batch, "dropoff_datetime");
    let (low, high) = (1_420_070_400_i64 * 1_000_000, 1_577_836_800_i64 * 1_000_000);
    let flags: &StringArray = batch
        .column_by_name("store_and_fwd_flag")
        .unwrap()
        .as_any()
        .downcast_ref()
        .unwrap();
    let money = |name: &str| cents(&batch, name);
    let mut tipped = 0;
    for row in 0..batch.num_rows() {
        let pickup = first.value(row);
        assert!((low..high).contains(&pickup), "pickup {pickup}");
        assert_eq!(pickup % 1_000_000, 0);
        let minutes = (last.value(row) - pickup) / 60_000_000;
        assert!(
            (5..=120).contains(&minutes) && last.value(row) % 60_000_000 == pickup % 60_000_000
        );
        assert!(matches!(flags.value(row), "Y" | "N"));
        assert!((1..=2).contains(&ints(&batch, "vendor_id").value(row)));
        assert!((1..=6).contains(&ints(&batch, "passenger_count").value(row)));
        assert!((1..=6).contains(&ints(&batch, "rate_code_id").value(row)));
        assert!((1..=263).contains(&ints(&batch, "pickup_location_id").value(row)));
        assert!((1..=263).contains(&ints(&batch, "dropoff_location_id").value(row)));
        let payment = ints(&batch, "payment_type").value(row);
        assert!((1..=4).contains(&payment));
        let distance = money("trip_distance").value(row);
        assert!((10..=5_000).contains(&distance));
        let fare = money("fare_amount").value(row);
        let expected_fare = 250 + ((distance as f64 * 2.5).round_ties_even() as i128);
        assert_eq!(fare, expected_fare);
        assert!([0, 50, 100].contains(&money("extra").value(row)));
        assert_eq!(money("mta_tax").value(row), 50);
        assert_eq!(money("improvement_surcharge").value(row), 30);
        assert!([0, 554, 850].contains(&money("tolls_amount").value(row)));
        assert!([0, 250].contains(&money("congestion_surcharge").value(row)));
        let tip = money("tip_amount").value(row);
        if payment == 1 {
            tipped += 1;
            assert!(
                tip * 10 >= fare - 5 && tip * 4 <= fare + 2,
                "tip {tip} fare {fare}"
            );
        } else {
            assert_eq!(tip, 0);
        }
        let parts: i128 = [
            "fare_amount",
            "extra",
            "mta_tax",
            "tip_amount",
            "tolls_amount",
            "improvement_surcharge",
            "congestion_surcharge",
        ]
        .iter()
        .map(|name| money(name).value(row))
        .sum();
        assert_eq!(money("total_amount").value(row), parts);
        for (column, min, max) in [
            ("pickup_longitude", -74_259_100_i128, -73_700_400),
            ("dropoff_longitude", -74_259_100, -73_700_400),
            ("pickup_latitude", 40_477_400, 40_917_600),
            ("dropoff_latitude", 40_477_400, 40_917_600),
        ] {
            let value = money(column).value(row);
            assert_eq!(value % 100_000_000, 0);
            assert!(
                (min..=max).contains(&(value / 100_000_000)),
                "{column} {value}"
            );
        }
    }
    assert!((22_000..28_000).contains(&tipped), "tipped {tipped}");
    for column in batch.columns() {
        assert_eq!(column.null_count(), 0);
    }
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
fn delimited_output_matches_the_legacy_text_forms() {
    let dir = tempfile::tempdir().unwrap();
    write_benchmark(&request(dir.path(), Format::Tbl, Some(1), 1, 0.001, None)).unwrap();
    let text = fs::read_to_string(dir.path().join("trips.tbl")).unwrap();
    assert_eq!(text.lines().count(), 10_000);
    for line in text.lines().take(200) {
        let fields: Vec<_> = line.split('|').collect();
        assert_eq!(fields.len(), 22, "{line}");
        for stamp in [fields[1], fields[2]] {
            assert_eq!(stamp.len(), 19, "{stamp}");
            assert_eq!(&stamp[10..11], " ");
        }
        assert!(matches!(fields[8], "Y" | "N"));
        assert_eq!(fields[14], "0.5");
        assert_eq!(fields[17], "0.3");
    }
}

#[test]
fn delimited_parts_concatenate_to_the_single_file() {
    let (whole, split) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_benchmark(&request(whole.path(), Format::Tbl, Some(2), 1, 0.1, None)).unwrap();
    let stats =
        write_benchmark(&request(split.path(), Format::Tbl, Some(3), 3, 0.1, None)).unwrap();
    assert_eq!(stats.len(), 3);
    let joined: Vec<u8> = stats
        .iter()
        .flat_map(|file| fs::read(&file.path).unwrap())
        .collect();
    assert_eq!(joined, fs::read(whole.path().join("trips.tbl")).unwrap());
}

#[test]
fn seeds_select_the_stream_and_default_to_42() {
    let hash = |seed| {
        let dir = tempfile::tempdir().unwrap();
        digests(&request(dir.path(), Format::Tbl, Some(2), 1, 0.01, seed))
    };
    assert_eq!(hash(None), hash(Some(42)));
    assert_ne!(hash(Some(43)), hash(None));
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
        for (_, hash) in actual {
            let expected = GOLDENS
                .iter()
                .find(|(f, s, _)| *f == name && *s == scale.to_string());
            if expected.map(|e| e.2) != Some(hash.as_str()) {
                mismatches.push(format!("    (\"{name}\", \"{scale}\", \"{hash}\"),"));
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
    let whole = trips(0.1, 1, 1, None);
    let rows = whole.num_rows() as u128;
    for part in 1..=parts {
        let start = (rows * (part as u128 - 1) / parts as u128) as usize;
        let end = (rows * part as u128 / parts as u128) as usize;
        assert_eq!(
            trips(0.1, part, parts, None),
            whole.slice(start, end - start),
            "part {part}"
        );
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
    assert_eq!(stats.len(), 3);
    let expected = read(&whole.path().join("trips.parquet"));
    let schema = expected[0].schema();
    let expected = arrow::compute::concat_batches(&schema, &expected).unwrap();
    let joined: Vec<_> = stats.iter().flat_map(|file| read(&file.path)).collect();
    assert_eq!(
        arrow::compute::concat_batches(&schema, &joined).unwrap(),
        expected
    );
    assert_eq!(
        stats.iter().map(|file| file.rows).sum::<u64>(),
        expected.num_rows() as u64
    );
}

#[test]
fn scale_bounds_are_checked_before_metadata_and_output() {
    let mut max_scale = ((1_u64 << 53) as f64) / 10_000_000.0;
    while row_counts(h2odb(), max_scale, &GeneratorOptions::Default).is_err() {
        max_scale = max_scale.next_down();
    }
    while row_counts(h2odb(), max_scale.next_up(), &GeneratorOptions::Default).is_ok() {
        max_scale = max_scale.next_up();
    }
    assert!(row_counts(h2odb(), max_scale, &GeneratorOptions::Default).is_ok());
    assert!(table_scales(h2odb(), max_scale, &GeneratorOptions::Default).is_ok());
    assert!(key_ranges(h2odb(), max_scale, &GeneratorOptions::Default).is_ok());

    let dir = tempfile::tempdir().unwrap();
    for scale in [
        0.0,
        -1.0,
        f64::NAN,
        f64::INFINITY,
        max_scale.next_up(),
        1.0e10,
        f64::MAX,
    ] {
        assert!(matches!(
            row_counts(h2odb(), scale, &GeneratorOptions::Default),
            Err(Error::InvalidScaleFactor(_))
        ));
        assert!(matches!(
            table_scales(h2odb(), scale, &GeneratorOptions::Default),
            Err(Error::InvalidScaleFactor(_))
        ));
        assert!(matches!(
            key_ranges(h2odb(), scale, &GeneratorOptions::Default),
            Err(Error::InvalidScaleFactor(_))
        ));
        assert!(matches!(
            record_batches(&table_request(scale, 1, 1, None)),
            Err(Error::InvalidScaleFactor(_))
        ));
        assert!(matches!(
            write_benchmark(&request(dir.path(), Format::Tbl, Some(1), 1, scale, None)),
            Err(Error::InvalidScaleFactor(_))
        ));
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}
