//! The native TPC-DS OBT at scale factor 0.01 equals the delimited export of BenchBox's DuckDB build, the oracle it
//! replaces: `tests/data/tpcds_obt_sf0.01_sha256.json` records, per dimension mode, the SHA-256 of that export with its
//! lines sorted as bytes (committed zstd-compressed beside it) and the row counts. The committed export keeps the
//! oracle once the BenchBox transformer is deleted.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use benchbox_datagen_core::{ObtFormat, TpcdsObtOptions, write_tpcds_obt_source_files};
use serde_json::Value;
use sha2::{Digest, Sha256};

const GOLDENS: &str = include_str!("../../../tests/data/tpcds_obt_sf0.01_sha256.json");
const SCALE_FACTOR: f64 = 0.01;

fn sha256(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn goldens() -> Value {
    serde_json::from_str(GOLDENS).expect("the golden file is JSON")
}

fn data_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/data")
}

fn reference_export(file: &str) -> Vec<u8> {
    zstd::decode_all(fs::File::open(data_dir().join(file)).expect("the committed export exists"))
        .expect("the committed export is zstd")
}

fn sorted_lines(bytes: &[u8]) -> Vec<u8> {
    let mut lines: Vec<&[u8]> = bytes.split_inclusive(|byte| *byte == b'\n').collect();
    lines.sort_unstable();
    lines.concat()
}

fn first_difference(left: &[u8], right: &[u8]) -> String {
    let (left, right) = (sorted_lines(left), sorted_lines(right));
    let mut right_lines = right.split(|byte| *byte == b'\n');
    for (row, line) in left.split(|byte| *byte == b'\n').enumerate() {
        let other = right_lines.next().unwrap_or_default();
        if line != other {
            let fields = line.split(|byte| *byte == b'|');
            let others = other.split(|byte| *byte == b'|');
            for (column, (a, b)) in fields.zip(others).enumerate() {
                if a != b {
                    return format!(
                        "sorted row {row}, column {}: reference {:?}, native {:?}",
                        column + 1,
                        String::from_utf8_lossy(a),
                        String::from_utf8_lossy(b)
                    );
                }
            }
            return format!("sorted row {row} differs in its field count");
        }
    }
    "the files have different row counts".to_owned()
}

#[test]
fn the_committed_reference_exports_match_their_recorded_hashes() {
    let goldens = goldens();
    for mode in ["full", "minimal"] {
        let golden = &goldens["modes"][mode];
        let export = reference_export(golden["file"].as_str().unwrap());
        assert_eq!(
            sha256(&export),
            golden["sha256"].as_str().unwrap(),
            "{mode}"
        );
        assert_eq!(
            export.len() as u64,
            golden["bytes"].as_u64().unwrap(),
            "{mode}"
        );
        assert_eq!(sorted_lines(&export), export, "{mode} export is sorted");
        assert_eq!(
            export.iter().filter(|byte| **byte == b'\n').count() as u64,
            golden["rows_total"].as_u64().unwrap(),
            "{mode}"
        );
    }
}

#[test]
fn the_native_delimited_output_is_the_reference_export_in_both_modes() {
    let goldens = goldens();
    for mode in ["full", "minimal"] {
        let golden = &goldens["modes"][mode];
        let dir = tempfile::tempdir().unwrap();
        let options = TpcdsObtOptions {
            dimension_mode: mode.to_owned(),
            format: ObtFormat::Delimited,
            ..TpcdsObtOptions::default()
        };
        write_tpcds_obt_source_files(
            SCALE_FACTOR,
            dir.path(),
            &options,
            None,
            None,
            &AtomicBool::new(false),
        )
        .unwrap();
        let native = fs::read(dir.path().join("tpcds_sales_returns_obt.dat")).unwrap();
        let expected = reference_export(golden["file"].as_str().unwrap());
        let native_sorted = sorted_lines(&native);
        assert_eq!(
            sha256(&native_sorted),
            golden["sha256"].as_str().unwrap(),
            "{mode}: {}",
            first_difference(&expected, &native)
        );

        let manifest: Value = serde_json::from_slice(
            &fs::read(dir.path().join("tpcds_sales_returns_obt_manifest.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(manifest["rows_total"], golden["rows_total"], "{mode}");
        assert_eq!(
            manifest["rows_by_channel"], golden["rows_by_channel"],
            "{mode}"
        );
        assert_eq!(
            manifest["rows_with_returns"], golden["rows_with_returns"],
            "{mode}"
        );
        assert_eq!(
            manifest["output_files"][0]["rows"], golden["rows_total"],
            "{mode}"
        );
        assert_eq!(manifest["output_files"][0]["bytes"], native.len(), "{mode}");
    }
}
