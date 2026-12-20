use std::collections::BTreeMap;
use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use benchbox_datagen_core::{
    Compression, Format, GeneratorOptions, OutputRequest, write_parts_cancellable,
    write_tables_cancellable,
};

const SUFFIXES: [(Option<Compression>, &str); 3] = [
    (None, ""),
    (Some(Compression::Gzip), ".gz"),
    (Some(Compression::Zstd), ".zst"),
];

struct Case<'a> {
    benchmark: &'a str,
    scale_factor: f64,
    tables: &'a [&'a str],
    unsplit: &'a [&'a str],
    parts: i32,
}

fn request(case: &Case, dir: &Path, compression: Option<Compression>) -> OutputRequest {
    OutputRequest {
        benchmark: case.benchmark.parse().unwrap(),
        scale_factor: case.scale_factor,
        format: Format::Tbl,
        compression,
        compression_level: None,
        threads: NonZeroUsize::new(3),
        parts: case.parts,
        seed: None,
        options: GeneratorOptions::default(),
        output_dir: dir.to_path_buf(),
    }
}

fn names(dir: &Path) -> BTreeMap<String, PathBuf> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            (
                path.file_name().unwrap().to_string_lossy().into_owned(),
                path,
            )
        })
        .collect()
}

fn expected_names(case: &Case, suffix: &str, selection: &[i32]) -> Vec<String> {
    let mut expected = Vec::new();
    for table in case.tables {
        if case.unsplit.contains(table) {
            if selection.contains(&1) {
                expected.push(format!("{table}.tbl{suffix}"));
            }
        } else {
            expected.extend(
                selection
                    .iter()
                    .map(|part| format!("{table}.tbl.{part}{suffix}")),
            );
        }
    }
    expected.sort();
    expected
}

fn write_selection(case: &Case, dir: &Path, compression: Option<Compression>, selection: &[i32]) {
    let tables: Vec<String> = case.tables.iter().map(|table| table.to_string()).collect();
    let stats = write_parts_cancellable(
        &request(case, dir, compression),
        Some(&tables),
        selection,
        &AtomicBool::new(false),
    )
    .unwrap();
    for stat in stats {
        assert_eq!(stat.bytes, fs::metadata(&stat.path).unwrap().len());
    }
}

fn assert_files_match(reference: &BTreeMap<String, PathBuf>, dir: &Path, expected: &[String]) {
    let written = names(dir);
    assert_eq!(written.keys().cloned().collect::<Vec<_>>(), expected);
    for (name, path) in &written {
        assert_eq!(
            fs::metadata(path).unwrap().len(),
            fs::metadata(&reference[name]).unwrap().len(),
            "{name} size"
        );
        assert!(
            fs::read(path).unwrap() == fs::read(&reference[name]).unwrap(),
            "{name} bytes"
        );
    }
}

fn check(case: Case) {
    for (compression, suffix) in SUFFIXES {
        let all: Vec<i32> = (1..=case.parts).collect();
        let reference_dir = tempfile::tempdir().unwrap();
        let tables: Vec<String> = case.tables.iter().map(|table| table.to_string()).collect();
        write_tables_cancellable(
            &request(&case, reference_dir.path(), compression),
            &tables,
            &AtomicBool::new(false),
        )
        .unwrap();
        let reference = names(reference_dir.path());
        assert_eq!(
            reference.keys().cloned().collect::<Vec<_>>(),
            expected_names(&case, suffix, &all)
        );

        let reversed: Vec<i32> = all.iter().rev().copied().collect();
        let odd: Vec<i32> = all.iter().copied().filter(|part| part % 2 == 1).collect();
        let even: Vec<i32> = all.iter().copied().filter(|part| part % 2 == 0).collect();
        let range: Vec<i32> = (2..case.parts).collect();
        let tail = vec![case.parts];
        let selections = [reversed, odd, even, range, tail];

        for selection in &selections {
            let dir = tempfile::tempdir().unwrap();
            write_selection(&case, dir.path(), compression, selection);
            assert_files_match(
                &reference,
                dir.path(),
                &expected_names(&case, suffix, selection),
            );
        }

        let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let selection = [case.parts, 2];
        write_selection(&case, first.path(), compression, &selection);
        write_selection(&case, second.path(), compression, &selection);
        write_selection(&case, second.path(), compression, &selection);
        let expected = expected_names(&case, suffix, &selection);
        assert_files_match(&reference, first.path(), &expected);
        assert_files_match(&reference, second.path(), &expected);

        let mut union = BTreeMap::new();
        for part in [&selections[1], &selections[2]] {
            let dir = tempfile::tempdir().unwrap();
            write_selection(&case, dir.path(), compression, part);
            for (name, path) in names(dir.path()) {
                assert!(
                    union
                        .insert(name.clone(), fs::read(path).unwrap())
                        .is_none(),
                    "{name}"
                );
            }
        }
        assert_eq!(
            union.keys().cloned().collect::<Vec<_>>(),
            expected_names(&case, suffix, &all)
        );
        for (name, bytes) in union {
            assert!(
                bytes == fs::read(&reference[&name]).unwrap(),
                "{name} union bytes"
            );
        }
    }
}

#[test]
fn tpch_selections_match_a_three_part_run() {
    check(Case {
        benchmark: "tpch",
        scale_factor: 0.01,
        tables: &["lineitem", "orders", "nation", "region"],
        unsplit: &["nation", "region"],
        parts: 3,
    });
}

#[test]
fn tpch_selections_match_a_seven_part_run() {
    check(Case {
        benchmark: "tpch",
        scale_factor: 0.01,
        tables: &["customer", "nation"],
        unsplit: &["nation"],
        parts: 7,
    });
}

#[test]
fn tpcds_selections_match_a_three_part_run() {
    check(Case {
        benchmark: "tpcds",
        scale_factor: 1.0,
        tables: &[
            "customer_demographics",
            "web_sales",
            "web_returns",
            "call_center",
        ],
        unsplit: &["web_sales", "web_returns", "call_center"],
        parts: 3,
    });
}

#[test]
fn tpcds_selections_match_a_five_part_run() {
    check(Case {
        benchmark: "tpcds",
        scale_factor: 1.0,
        tables: &["customer_demographics", "web_sales", "web_returns"],
        unsplit: &["web_sales", "web_returns"],
        parts: 5,
    });
}

#[test]
fn tpcds_sales_and_returns_stay_together() {
    let case = Case {
        benchmark: "tpcds",
        scale_factor: 1.0,
        tables: &[
            "store_sales",
            "store_returns",
            "catalog_sales",
            "catalog_returns",
        ],
        unsplit: &[
            "store_sales",
            "store_returns",
            "catalog_sales",
            "catalog_returns",
        ],
        parts: 4,
    };
    let reference_dir = tempfile::tempdir().unwrap();
    let tables: Vec<String> = case.tables.iter().map(|table| table.to_string()).collect();
    write_tables_cancellable(
        &request(&case, reference_dir.path(), None),
        &tables,
        &AtomicBool::new(false),
    )
    .unwrap();
    let reference = names(reference_dir.path());
    for selection in [vec![1], vec![3, 1], vec![4, 2, 1]] {
        let dir = tempfile::tempdir().unwrap();
        write_selection(&case, dir.path(), None, &selection);
        assert_files_match(
            &reference,
            dir.path(),
            &expected_names(&case, "", &selection),
        );
    }
    for selection in [vec![2], vec![4, 3]] {
        let dir = tempfile::tempdir().unwrap();
        write_selection(&case, dir.path(), None, &selection);
        assert!(names(dir.path()).is_empty());
    }
}
