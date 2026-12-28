//! Byte-identity checks against the DIGen 1.1.0 goldens in
//! `tests/data/tpcdi_digen_sha256.json`.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Read;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::thread;

use sha2::{Digest, Sha256};

use super::{
    Dir, Workers, WrittenFile, count_tpcdi, split_records, write_file, write_history_file,
    write_tpcdi,
};

static NOT_CANCELLED: AtomicBool = AtomicBool::new(false);

fn workers(threads: usize) -> Workers<'static> {
    Workers {
        threads,
        cancel: &NOT_CANCELLED,
    }
}

const GOLDENS: &str = include_str!("../../../../tests/data/tpcdi_digen_sha256.json");

/// The files written besides the quarterly `FINWIRE` ones, as golden keys.
const FILES: [&str; 70] = [
    "Batch1/StatusType.txt",
    "Batch1/StatusType_audit.csv",
    "Batch1/TaxRate.txt",
    "Batch1/TaxRate_audit.csv",
    "Batch1/Date.txt",
    "Batch1/Date_audit.csv",
    "Batch1/Time.txt",
    "Batch1/Time_audit.csv",
    "Batch1/HR.csv",
    "Batch1/HR_audit.csv",
    "Batch1/Industry.txt",
    "Batch1/Industry_audit.csv",
    "Batch1/TradeType.txt",
    "Batch1/TradeType_audit.csv",
    "Batch1/BatchDate.txt",
    "Batch2/BatchDate.txt",
    "Batch3/BatchDate.txt",
    "Batch1/Prospect.csv",
    "Batch1/Prospect_audit.csv",
    "Batch2/Prospect.csv",
    "Batch2/Prospect_audit.csv",
    "Batch3/Prospect.csv",
    "Batch3/Prospect_audit.csv",
    "Batch1/CustomerMgmt.xml",
    "Batch1/CustomerMgmt_audit.csv",
    "Batch2/Customer.txt",
    "Batch2/Customer_audit.csv",
    "Batch2/Account.txt",
    "Batch2/Account_audit.csv",
    "Batch3/Customer.txt",
    "Batch3/Customer_audit.csv",
    "Batch3/Account.txt",
    "Batch3/Account_audit.csv",
    "Batch1/DailyMarket.txt",
    "Batch1/DailyMarket_audit.csv",
    "Batch2/DailyMarket.txt",
    "Batch2/DailyMarket_audit.csv",
    "Batch3/DailyMarket.txt",
    "Batch3/DailyMarket_audit.csv",
    "Batch1/WatchHistory.txt",
    "Batch1/WatchHistory_audit.csv",
    "Batch2/WatchHistory.txt",
    "Batch2/WatchHistory_audit.csv",
    "Batch3/WatchHistory.txt",
    "Batch3/WatchHistory_audit.csv",
    "Batch1/Trade.txt",
    "Batch1/Trade_audit.csv",
    "Batch1/CashTransaction.txt",
    "Batch1/CashTransaction_audit.csv",
    "Batch1/HoldingHistory.txt",
    "Batch1/HoldingHistory_audit.csv",
    "Batch1/TradeHistory.txt",
    "Batch1/TradeHistory_audit.csv",
    "Batch2/Trade.txt",
    "Batch2/Trade_audit.csv",
    "Batch2/CashTransaction.txt",
    "Batch2/CashTransaction_audit.csv",
    "Batch2/HoldingHistory.txt",
    "Batch2/HoldingHistory_audit.csv",
    "Batch3/Trade.txt",
    "Batch3/Trade_audit.csv",
    "Batch3/CashTransaction.txt",
    "Batch3/CashTransaction_audit.csv",
    "Batch3/HoldingHistory.txt",
    "Batch3/HoldingHistory_audit.csv",
    "Batch1_audit.csv",
    "Batch2_audit.csv",
    "Batch3_audit.csv",
    "Generator_audit.csv",
    "digen_report.txt",
];

/// Every file written: the ones above and the data and audit files of each quarter from
/// `FINWIRE1967Q1` to `FINWIRE2017Q3`.
fn files() -> Vec<String> {
    let quarters = (0..203).flat_map(|n| {
        let name = format!("Batch1/FINWIRE{}Q{}", 1967 + n / 4, n % 4 + 1);
        [format!("{name}_audit.csv"), name]
    });
    FILES
        .iter()
        .map(|&name| name.to_owned())
        .chain(quarters)
        .collect()
}

fn golden(scale: u32) -> BTreeMap<String, (String, u64)> {
    let all: serde_json::Value = serde_json::from_str(GOLDENS).unwrap();
    let entries = all["scale_factors"][scale.to_string()].as_object().unwrap();
    files()
        .into_iter()
        .map(|name| {
            let entry = &entries[&name];
            (
                name,
                (
                    entry["sha256"].as_str().unwrap().to_owned(),
                    entry["rows"].as_u64().unwrap(),
                ),
            )
        })
        .collect()
}

fn generate(scale: u32, threads: usize) -> (tempfile::TempDir, Vec<WrittenFile>) {
    let dir = tempfile::tempdir().unwrap();
    let written = write_tpcdi(dir.path(), scale, None, workers(threads)).unwrap();
    (dir, written)
}

const REPORT: &str = "digen_report.txt";

/// The report as the goldens hold it: without the lines that differ on every run (times, the
/// command line, the Java version), without the records-per-second figure, and with the line
/// naming this generator replaced by DIGen's `PDGF Version` line. Those are the only
/// differences from DIGen's own report.
fn normalise_report(raw: &str) -> String {
    let all: serde_json::Value = serde_json::from_str(GOLDENS).unwrap();
    let pdgf = all["pdgf_version"].as_str().unwrap();
    let mut out = String::new();
    for line in raw.lines() {
        if [
            "Start Time:",
            "End Time:",
            "Command options used:",
            "Java version:",
        ]
        .iter()
        .any(|prefix| line.starts_with(prefix))
        {
            continue;
        }
        if line.starts_with("Generator: benchbox-datagen ") {
            out.push_str(&format!("PDGF Version: {pdgf}\n"));
        } else if let Some((head, tail)) = line.split_once("TotalRecords all Batches: ") {
            let records = tail.split(' ').next().unwrap();
            out.push_str(&format!("{head}TotalRecords all Batches: {records}\n"));
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

fn digest(dir: &Path, rel: &str) -> String {
    let mut hasher = Sha256::new();
    if rel == REPORT {
        let text = fs::read_to_string(dir.join(rel)).unwrap();
        hasher.update(normalise_report(&text).as_bytes());
    } else {
        hash_file(&mut hasher, &dir.join(rel));
    }
    hex(hasher)
}

fn hash_file(hasher: &mut Sha256, path: &Path) {
    let mut file = File::open(path).unwrap();
    let mut buffer = vec![0; 1 << 20];
    loop {
        let read = file.read(&mut buffer).unwrap();
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
}

fn hex(hasher: Sha256) -> String {
    hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn assert_matches_goldens(scale: u32, threads: usize) {
    let expected = golden(scale);
    let (dir, written) = generate(scale, threads);
    let names: Vec<_> = written.iter().map(|f| f.path.as_str()).collect();
    assert_eq!(names.len(), expected.len());
    for name in expected.keys() {
        assert!(names.contains(&name.as_str()), "{name} was not written");
    }
    for file in &written {
        let (sha, rows) = &expected[&file.path];
        if file.path != REPORT {
            assert_eq!(file.rows, *rows, "{} rows at SF {scale}", file.path);
        }
        assert_eq!(
            &digest(dir.path(), &file.path),
            sha,
            "{} digest at SF {scale}",
            file.path
        );
    }
}

#[test]
fn sf3_matches_digen_with_default_threads() {
    let threads = thread::available_parallelism().map_or(1, usize::from);
    assert_matches_goldens(3, threads);
}

#[test]
fn sf3_output_does_not_depend_on_the_thread_count() {
    // Compared with the goldens, so a thread-dependent result fails here and not only
    // against its own single-threaded run.
    assert_matches_goldens(3, 1);
    assert_matches_goldens(3, 4);
}

/// Run on the maintainer host with
/// `cargo test -p benchbox-datagen-core --release tpcdi::tests::sf5_sf10 -- --ignored`.
/// `TMPDIR` names where the generated trees go.
#[test]
#[ignore = "larger scale factors; run on the maintainer host"]
fn sf5_sf10_match_digen() {
    let threads = thread::available_parallelism().map_or(1, usize::from);
    assert_matches_goldens(5, threads);
    assert_matches_goldens(10, threads);
    assert_matches_goldens(10, 1);
}

/// `cargo test -p benchbox-datagen-core --release tpcdi::tests::sf100 -- --ignored`; the tree
/// is tens of gigabytes under `TMPDIR`.
#[test]
#[ignore = "scale factor 100 writes tens of gigabytes; run on the maintainer host"]
fn sf100_matches_digen() {
    let threads = thread::available_parallelism().map_or(1, usize::from);
    assert_matches_goldens(100, threads);
}

#[test]
fn scale_factors_below_three_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    assert!(write_tpcdi(dir.path(), 2, None, workers(1)).is_err());
    assert!(count_tpcdi(2, workers(1)).is_err());
}

#[test]
fn counting_reports_what_writing_writes_without_creating_files() {
    let (_dir, written) = generate(3, 2);
    let counted = count_tpcdi(3, workers(2)).unwrap();
    let key = |files: &[WrittenFile]| {
        files
            .iter()
            .filter(|file| file.path != REPORT)
            .map(|file| (file.path.clone(), file.rows, file.bytes))
            .collect::<Vec<_>>()
    };
    assert_eq!(key(&counted), key(&written));
}

#[test]
fn generation_stops_when_cancelled() {
    let cancel = AtomicBool::new(true);
    let dir = tempfile::tempdir().unwrap();
    let workers = Workers {
        threads: 2,
        cancel: &cancel,
    };
    assert!(matches!(
        write_tpcdi(dir.path(), 3, None, workers),
        Err(super::TpcdiError::Cancelled)
    ));
}

#[test]
fn report_names_this_generator_instead_of_pdgf_and_java() {
    let (dir, _) = generate(3, 2);
    let report = fs::read_to_string(dir.path().join(REPORT)).unwrap();
    assert!(report.contains("\nGenerator: benchbox-datagen "));
    assert!(!report.contains("PDGF Version:"));
    assert!(!report.contains("Java version:"));
    assert!(report.contains("DIGen Version: 1.1.0\nScale Factor: 3\n"));
}

fn joined(files: &[Vec<Vec<u8>>]) -> Vec<String> {
    files
        .iter()
        .map(|chunks| String::from_utf8(chunks.concat()).unwrap())
        .collect()
}

#[test]
fn records_split_whole_and_in_order_without_empty_parts() {
    let chunks = || -> Vec<Vec<u8>> {
        ["", "a|1\r\nb|2\r\n", "", "c|3\r\nd|4\r\ne|5\r\nf|6\r\n", ""]
            .map(|chunk| chunk.as_bytes().to_vec())
            .to_vec()
    };
    let whole = String::from_utf8(chunks().concat()).unwrap();
    for (parts, expected) in [(2, 2), (3, 3), (6, 6), (20, 6)] {
        let files = joined(&split_records(chunks(), parts));
        assert_eq!(files.len(), expected, "{parts} parts");
        assert_eq!(files.concat(), whole);
        assert!(files.iter().all(|file| file.ends_with("\r\n")));
    }
    // One chunk is cut inside, so a file that never filled a second chunk still splits.
    let one = vec![b"a\r\nb\r\nc\r\nd\r\n".to_vec()];
    assert_eq!(joined(&split_records(one, 2)), ["a\r\nb\r\n", "c\r\nd\r\n"]);
}

#[test]
fn split_history_files_keep_their_table() {
    let root = tempfile::tempdir().unwrap();
    let write = |parts: usize, number: usize| {
        let dir = Dir {
            path: Some(root.path().to_path_buf()),
            writer: None,
            parts: NonZeroUsize::new(parts),
        };
        let mut written = Vec::new();
        let chunks = vec![b"1\r\n2\r\n3\r\n4\r\n".to_vec()];
        write_history_file(&dir, number, "Trade", chunks, &mut written).unwrap();
        written
    };

    let mut written = write(3, 1);
    let paths: Vec<_> = written.iter().map(|file| file.path.as_str()).collect();
    assert_eq!(
        paths,
        [
            "Batch1/Trade_00.txt",
            "Batch1/Trade_01.txt",
            "Batch1/Trade_02.txt"
        ]
    );
    assert_eq!(written.iter().map(|file| file.rows).sum::<u64>(), 4);
    let audit = write_file(
        &Dir {
            path: None,
            writer: None,
            parts: None,
        },
        1,
        "Trade_audit.csv",
        vec![Vec::new()],
    )
    .unwrap();
    written.push(audit);
    assert_eq!(super::report::batch_records(&written, 0)[0], 4);
    for file in written.into_iter().take(3) {
        assert_eq!(crate::SourceFile::from(file).table, "Trade");
    }

    // A run without parts leaves a file that only looks like a part, and batches after the
    // first are never split.
    fs::write(root.path().join("Trade_00.txt"), "mine").unwrap();
    assert_eq!(write(1, 1)[0].path, "Batch1/Trade.txt");
    assert_eq!(write(3, 2)[0].path, "Batch2/Trade.txt");
    assert_eq!(
        fs::read_to_string(root.path().join("Trade_00.txt")).unwrap(),
        "mine"
    );
}

#[test]
fn a_split_run_refuses_a_used_directory() {
    let dir = tempfile::tempdir().unwrap();
    let batch = dir.path().join("Batch1");
    fs::create_dir(&batch).unwrap();
    fs::write(batch.join("Trade_00.txt"), "mine").unwrap();
    let refused = crate::write_tpcdi_source_files_in_parts(
        3.0,
        dir.path(),
        NonZeroUsize::new(2),
        None,
        &AtomicBool::new(false),
    );
    assert!(matches!(refused, Err(crate::Error::Write(_))));
    assert_eq!(fs::read_dir(&batch).unwrap().count(), 1);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    assert_eq!(
        fs::read_to_string(batch.join("Trade_00.txt")).unwrap(),
        "mine"
    );
}

#[test]
fn sf3_split_parts_concatenate_to_the_digen_files_and_keep_the_report() {
    let expected = golden(3);
    let dir = tempfile::tempdir().unwrap();
    let written = write_tpcdi(dir.path(), 3, NonZeroUsize::new(3), workers(4)).unwrap();
    let tables = [
        "Trade",
        "TradeHistory",
        "CashTransaction",
        "HoldingHistory",
        "WatchHistory",
        "DailyMarket",
    ];
    for table in tables {
        let plain = format!("Batch1/{table}.txt");
        assert!(!dir.path().join(&plain).exists(), "{plain}");
        let mut hasher = Sha256::new();
        let mut rows = 0;
        for index in 0..3 {
            let part = format!("Batch1/{table}_{index:02}.txt");
            let file = written.iter().find(|file| file.path == part).unwrap();
            assert!(file.rows > 0, "{part}");
            rows += file.rows;
            hash_file(&mut hasher, &dir.path().join(&part));
        }
        let (sha, whole_rows) = &expected[&plain];
        assert_eq!(rows, *whole_rows, "{plain}");
        assert_eq!(&hex(hasher), sha, "{plain}");
    }
    // Every other file, the report and its totals included, is the DIGen file.
    assert_eq!(written.len(), expected.len() + 2 * tables.len());
    for (name, (sha, _)) in &expected {
        if dir.path().join(name).exists() {
            assert_eq!(&digest(dir.path(), name), sha, "{name}");
        }
    }
}
