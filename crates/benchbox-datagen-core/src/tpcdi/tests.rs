//! Byte-identity checks against the DIGen 1.1.0 goldens in
//! `tests/data/tpcdi_digen_sha256.json`.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::thread;

use sha2::{Digest, Sha256};

use super::{WrittenFile, write_files};

const GOLDENS: &str = include_str!("../../../../tests/data/tpcdi_digen_sha256.json");

/// The files this module writes besides the quarterly `FINWIRE` ones, as golden keys.
const FILES: [&str; 65] = [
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
    let written = write_files(dir.path(), scale, threads).unwrap();
    (dir, written)
}

fn digest(dir: &Path, rel: &str) -> String {
    let bytes = fs::read(dir.join(rel)).unwrap();
    Sha256::digest(&bytes)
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
        assert_eq!(file.rows, *rows, "{} rows at SF {scale}", file.path);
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
#[test]
#[ignore = "larger scale factors; run on the maintainer host"]
fn sf5_sf10_match_digen() {
    let threads = thread::available_parallelism().map_or(1, usize::from);
    assert_matches_goldens(5, threads);
    assert_matches_goldens(10, threads);
    assert_matches_goldens(10, 1);
}

#[test]
fn scale_factors_below_three_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    assert!(write_files(dir.path(), 2, 1).is_err());
}
