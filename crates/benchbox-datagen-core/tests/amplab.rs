use std::collections::HashSet;
use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;

use arrow::array::{Array, Int64Array};
use benchbox_datagen_core::{
    Benchmark, Error, Format, GeneratorOptions, OutputRequest, TableRequest, key_ranges,
    record_batches, row_counts, table_scales, table_schema, write_benchmark,
};
use sha2::{Digest, Sha256};

fn amplab() -> Benchmark {
    "amplab".parse().unwrap()
}

const TABLES: [&str; 3] = ["rankings", "documents", "uservisits"];

const GOLDENS: &[(&str, &str, &str, &str)] = &[
    (
        "tbl",
        "0.01",
        "rankings",
        "d6e1837d3089e68d82a8b070ac3c8d6b3a84d4191bd3eb23c27db11875847f05",
    ),
    (
        "tbl",
        "0.01",
        "documents",
        "0e9c6a1270752829fd9e0a999c1cb03599094a532e8351e656112b5d638a2a3b",
    ),
    (
        "tbl",
        "0.01",
        "uservisits",
        "81cff07b2a926cd65feff773f2ed241b2971a53ea30a49cec7f6c5d595684607",
    ),
    (
        "tbl",
        "0.1",
        "rankings",
        "8ea5d56756bb8ca055df55a0e6a7aa50dd093e3dd0fa310958d29bfbb5bb888a",
    ),
    (
        "tbl",
        "0.1",
        "documents",
        "bb983f07a7f6175822bcf132f6e68cb332f74dd2e3263a2d6182ad2d78e48697",
    ),
    (
        "tbl",
        "0.1",
        "uservisits",
        "1decf70b642dc25dde01a0ca6710aafe1036cc6e6b1858bcb4ae53b3fceea3f9",
    ),
    (
        "parquet",
        "0.01",
        "rankings",
        "96e59c87c8ca7aa743dbc8276d3d5e2549f4442e695980f5f51fb70044725f47",
    ),
    (
        "parquet",
        "0.01",
        "documents",
        "aebdc90641a5849b58d5313bfb6b64b5d7e61e35acb6f9c125276024075ad2b7",
    ),
    (
        "parquet",
        "0.01",
        "uservisits",
        "f051f7fe2af92e4ec294cd603dd7288db3ede169f98e4fc97d30bbd234067674",
    ),
    (
        "parquet",
        "0.1",
        "rankings",
        "54987b929a7614644ae820e20230f55562907d53d1e4c39b5a99dc4cee068810",
    ),
    (
        "parquet",
        "0.1",
        "documents",
        "fdb0564bb49120ef14faeeb8111337914865711b2a50f1f23b1944df5d51c43f",
    ),
    (
        "parquet",
        "0.1",
        "uservisits",
        "31d103ab90be8453dded2c4a2b8f55b26500840bf0f92055cedf5272e689982f",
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
        benchmark: amplab(),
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
        benchmark: amplab(),
        table: table.to_owned(),
        scale_factor,
        part: 1,
        parts: 1,
        seed,
        options: GeneratorOptions::default(),
    }
}

fn int_column(table: &str, scale_factor: f64, column: &str) -> Vec<i64> {
    let mut values = Vec::new();
    for batch in record_batches(&table_request(table, scale_factor, None)).unwrap() {
        let batch = batch.unwrap();
        let array = batch
            .column_by_name(column)
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .clone();
        assert_eq!(array.null_count(), 0);
        values.extend(array.values().iter().copied());
    }
    values
}

#[test]
fn oversized_scales_are_rejected_by_metadata_stream_and_write_paths() {
    let max_uservisits = u64::MAX - 65_536;
    let mut scale = max_uservisits as f64 / 2_500_000.0;
    while (scale * 2_500_000.0) as u64 > max_uservisits {
        scale = scale.next_down();
    }
    while (scale.next_up() * 2_500_000.0) as u64 <= max_uservisits {
        scale = scale.next_up();
    }
    assert!(row_counts(amplab(), scale, &GeneratorOptions::Default).is_ok());
    assert!(table_scales(amplab(), scale, &GeneratorOptions::Default).is_ok());
    assert!(key_ranges(amplab(), scale, &GeneratorOptions::Default).is_ok());
    let first_batch = record_batches(&table_request("uservisits", scale, None))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let dest_urls = first_batch
        .column_by_name("destURL")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .unwrap();
    assert!(dest_urls.iter().all(|value| {
        value
            .unwrap()
            .rsplit('/')
            .next()
            .unwrap()
            .parse::<i64>()
            .unwrap()
            > 0
    }));

    for invalid in [scale.next_up(), 4e13, f64::MAX] {
        assert!(matches!(
            row_counts(amplab(), invalid, &GeneratorOptions::Default),
            Err(Error::InvalidScaleFactor(_))
        ));
        assert!(matches!(
            table_scales(amplab(), invalid, &GeneratorOptions::Default),
            Err(Error::InvalidScaleFactor(_))
        ));
        assert!(matches!(
            key_ranges(amplab(), invalid, &GeneratorOptions::Default),
            Err(Error::InvalidScaleFactor(_))
        ));
        for table in TABLES {
            assert!(matches!(
                record_batches(&table_request(table, invalid, None)),
                Err(Error::InvalidScaleFactor(_))
            ));
        }
        let dir = tempfile::tempdir().unwrap();
        assert!(matches!(
            write_benchmark(&request(dir.path(), Format::Tbl, Some(1), 1, invalid, None)),
            Err(Error::InvalidScaleFactor(_))
        ));
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[test]
fn row_counts_follow_the_legacy_scale_rules() {
    let expected = [
        (0.01, [2_500, 1_250, 25_000]),
        (0.1, [25_000, 12_500, 250_000]),
        (1.0, [250_000, 125_000, 2_500_000]),
        (10.0, [2_500_000, 1_250_000, 25_000_000]),
        (0.000_001, [0, 0, 2]),
    ];
    for (scale_factor, rows) in expected {
        let counts = row_counts(amplab(), scale_factor, &GeneratorOptions::Default).unwrap();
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
fn generated_rows_equal_the_reported_counts_and_schemas() {
    for (table, rows) in row_counts(amplab(), 0.01, &GeneratorOptions::Default).unwrap() {
        let reader = record_batches(&table_request(table, 0.01, None)).unwrap();
        let schema = table_schema(amplab(), table, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            arrow::record_batch::RecordBatchReader::schema(&reader),
            schema
        );
        let generated: usize = reader.map(|batch| batch.unwrap().num_rows()).sum();
        assert_eq!(generated as u64, rows, "{table}");
    }
}

#[test]
fn ranks_and_durations_stay_in_range_and_page_urls_are_unique() {
    let ranks = int_column("rankings", 0.1, "pageRank");
    assert!(ranks.iter().all(|rank| (10..=10_000).contains(rank)));
    assert!(ranks.iter().filter(|rank| **rank < 20).count() > ranks.len() / 2);
    assert!(
        int_column("rankings", 0.1, "avgDuration")
            .iter()
            .all(|value| (30..=600).contains(value))
    );
    let mut urls = HashSet::new();
    for batch in record_batches(&table_request("rankings", 0.1, None)).unwrap() {
        let batch = batch.unwrap();
        let column = batch
            .column_by_name("pageURL")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap()
            .clone();
        for value in column.iter() {
            assert!(urls.insert(value.unwrap().to_owned()));
        }
    }
    assert_eq!(urls.len(), 25_000);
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
            fs::read(whole.path().join(format!("{table}.tbl"))).unwrap(),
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
    for table in TABLES {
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
