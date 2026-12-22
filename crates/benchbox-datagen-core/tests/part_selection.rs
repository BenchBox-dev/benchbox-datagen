use std::collections::BTreeMap;
use std::fs;
use std::fs::File;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use arrow::compute::concat_batches;
use arrow::record_batch::RecordBatch;
use benchbox_datagen_core::{
    Benchmark, Compression, Error, Format, GeneratorOptions, OutputRequest, part_ranges,
    write_benchmark, write_parts_cancellable, write_tables_cancellable,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn request(
    benchmark: &str,
    dir: &Path,
    format: Format,
    compression: Option<Compression>,
    parts: i32,
    scale_factor: f64,
) -> OutputRequest {
    OutputRequest {
        benchmark: benchmark.parse().unwrap(),
        scale_factor,
        format,
        compression,
        compression_level: None,
        threads: NonZeroUsize::new(3),
        parts,
        seed: None,
        options: GeneratorOptions::default(),
        output_dir: dir.to_path_buf(),
        layout: Default::default(),
        digests: false,
    }
}

fn files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            (
                path.file_name().unwrap().to_string_lossy().into_owned(),
                fs::read(path).unwrap(),
            )
        })
        .collect()
}

fn select(request: &OutputRequest, tables: Option<&[String]>, parts: &[i32]) {
    write_parts_cancellable(request, tables, parts, &AtomicBool::new(false)).unwrap();
}

fn assert_selections_equal_full_run(
    benchmark: &str,
    format: Format,
    compression: Option<Compression>,
    parts: i32,
    scale_factor: f64,
    unsplit: &[&str],
) {
    let full_dir = tempfile::tempdir().unwrap();
    let full_request = request(
        benchmark,
        full_dir.path(),
        format,
        compression,
        parts,
        scale_factor,
    );
    write_benchmark(&full_request).unwrap();
    let full = files(full_dir.path());

    let half = parts / 2;
    let first: Vec<i32> = (1..=half).collect();
    let second: Vec<i32> = (half + 1..=parts).collect();
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    select(
        &OutputRequest {
            output_dir: a.path().into(),
            ..full_request.clone()
        },
        None,
        &first,
    );
    select(
        &OutputRequest {
            output_dir: b.path().into(),
            ..full_request.clone()
        },
        None,
        &second,
    );
    let (first_files, second_files) = (files(a.path()), files(b.path()));

    let mut union = first_files.clone();
    for (name, bytes) in second_files.iter() {
        assert!(
            union.insert(name.clone(), bytes.clone()).is_none(),
            "{name} written twice"
        );
    }
    assert_eq!(union, full);
    for table in unsplit {
        let whole = |name: &String| name.starts_with(&format!("{table}."));
        assert!(
            first_files.keys().any(whole),
            "{table} missing from part 1 selection"
        );
        assert!(
            !second_files.keys().any(whole),
            "{table} written without part 1"
        );
    }
}

#[test]
fn tpch_tbl_selections_union_to_the_full_run() {
    assert_selections_equal_full_run("tpch", Format::Tbl, None, 4, 0.01, &["nation", "region"]);
}

#[test]
fn tpch_compressed_tbl_selections_union_to_the_full_run() {
    assert_selections_equal_full_run(
        "tpch",
        Format::Tbl,
        Some(Compression::Zstd),
        4,
        0.01,
        &["nation", "region"],
    );
}

#[test]
fn ssb_selections_union_to_the_full_run() {
    assert_selections_equal_full_run("ssb", Format::Tbl, None, 4, 0.01, &["date"]);
}

#[test]
fn a_non_contiguous_selection_writes_exactly_those_parts() {
    let (full, picked) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_benchmark(&request("tpch", full.path(), Format::Tbl, None, 4, 0.01)).unwrap();
    let tables = ["lineitem".to_string()];
    select(
        &request("tpch", picked.path(), Format::Tbl, None, 4, 0.01),
        Some(&tables),
        &[4, 2],
    );
    let full = files(full.path());
    let picked = files(picked.path());
    assert_eq!(
        picked.keys().collect::<Vec<_>>(),
        ["lineitem.tbl.2", "lineitem.tbl.4"]
    );
    for (name, bytes) in &picked {
        assert_eq!(bytes, &full[name]);
    }
}

fn read_parquet(paths: &[std::path::PathBuf]) -> RecordBatch {
    let mut batches = Vec::new();
    for path in paths {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
            .unwrap()
            .build()
            .unwrap();
        batches.extend(reader.map(Result::unwrap));
    }
    concat_batches(&batches[0].schema(), &batches).unwrap()
}

#[test]
fn tpch_parquet_parts_in_order_equal_the_single_file() {
    let (whole, split) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_benchmark(&request(
        "tpch",
        whole.path(),
        Format::Parquet,
        None,
        1,
        0.01,
    ))
    .unwrap();
    let stats = write_benchmark(&request(
        "tpch",
        split.path(),
        Format::Parquet,
        None,
        4,
        0.01,
    ))
    .unwrap();
    for table in Benchmark::Tpch.tables() {
        let paths: Vec<_> = stats
            .iter()
            .filter(|file| file.table == *table)
            .map(|file| file.path.clone())
            .collect();
        let expected = read_parquet(&[whole.path().join(format!("{table}.parquet"))]);
        assert_eq!(read_parquet(&paths), expected, "{table}");
    }
}

#[test]
fn tpcds_customer_demographics_parts_concatenate_to_the_single_file() {
    let (whole, split) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let tables = ["customer_demographics".to_string()];
    let all = |dir: &Path, parts| {
        select_all(
            &request("tpcds", dir, Format::Tbl, None, parts, 1.0),
            &tables,
        )
    };
    all(whole.path(), 1);
    all(split.path(), 4);
    let mut joined = Vec::new();
    for part in 1..=4 {
        joined.extend(
            fs::read(
                split
                    .path()
                    .join(format!("customer_demographics.tbl.{part}")),
            )
            .unwrap(),
        );
    }
    assert_eq!(
        joined,
        fs::read(whole.path().join("customer_demographics.tbl")).unwrap()
    );
}

fn select_all(request: &OutputRequest, tables: &[String]) {
    benchbox_datagen_core::write_tables_cancellable(request, tables, &AtomicBool::new(false))
        .unwrap();
}

#[test]
fn invalid_selections_are_rejected_before_any_output() {
    let dir = tempfile::tempdir().unwrap();
    let run = |parts: i32, selection: &[i32]| {
        write_parts_cancellable(
            &request("tpch", dir.path(), Format::Tbl, None, parts, 0.01),
            None,
            selection,
            &AtomicBool::new(false),
        )
        .err()
    };
    assert_eq!(run(4, &[]), Some(Error::EmptyPartSelection));
    assert_eq!(run(4, &[2, 3, 2]), Some(Error::DuplicatePart(2)));
    assert_eq!(run(4, &[0]), Some(Error::InvalidPart { part: 0, parts: 4 }));
    assert_eq!(run(4, &[5]), Some(Error::InvalidPart { part: 5, parts: 4 }));
    assert_eq!(run(1, &[1]), Some(Error::PartSelectionNeedsParts(1)));
    assert_eq!(run(0, &[1]), Some(Error::InvalidParts(0)));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn part_ranges_match_the_rows_each_part_file_holds() {
    for (benchmark, scale_factor) in [
        ("tpch", 0.01),
        ("ssb", 0.01),
        ("amplab", 0.001),
        ("tpcds", 1.0),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let request = request(benchmark, dir.path(), Format::Tbl, None, 3, scale_factor);
        let stats = if benchmark == "tpcds" {
            let tables = ["customer_demographics".to_string()];
            write_tables_cancellable(&request, &tables, &AtomicBool::new(false)).unwrap()
        } else {
            write_benchmark(&request).unwrap()
        };
        let ranges = part_ranges(
            request.benchmark,
            scale_factor,
            3,
            &GeneratorOptions::default(),
        )
        .unwrap();
        for (table, parts) in ranges {
            let files: Vec<_> = stats.iter().filter(|file| file.table == table).collect();
            if files.is_empty() || (benchmark == "tpch" && table == "lineitem") {
                continue;
            }
            let rows_per_source = if benchmark == "tpch" && table == "partsupp" {
                4
            } else {
                1
            };
            let expected: Vec<u64> = parts
                .iter()
                .take(files.len())
                .map(|rows| (rows.end - rows.start) * rows_per_source)
                .collect();
            let written: Vec<u64> = files.iter().map(|file| file.rows).collect();
            assert_eq!(written, expected, "{benchmark} {table}");
        }
    }
}
