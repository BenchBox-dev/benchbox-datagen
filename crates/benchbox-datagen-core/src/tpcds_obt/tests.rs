use std::sync::atomic::AtomicBool;

use sha2::{Digest, Sha256};

use super::*;

fn generate(
    scale_factor: f64,
    options: &TpcdsObtOptions,
    threads: usize,
) -> (tempfile::TempDir, Vec<SourceFile>) {
    let dir = tempfile::tempdir().unwrap();
    let files = write(
        scale_factor,
        dir.path(),
        options,
        threads,
        &AtomicBool::new(false),
    )
    .unwrap();
    (dir, files)
}

fn sha256(path: &Path) -> String {
    Sha256::digest(fs::read(path).unwrap())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn delimited(mode: &str, channels: &[&str]) -> TpcdsObtOptions {
    TpcdsObtOptions {
        dimension_mode: mode.to_owned(),
        channels: channels.iter().map(|c| (*c).to_owned()).collect(),
        format: ObtFormat::Delimited,
        ..TpcdsObtOptions::default()
    }
}

#[test]
fn output_does_not_depend_on_the_thread_count() {
    for format in [ObtFormat::Delimited, ObtFormat::Parquet] {
        let options = TpcdsObtOptions {
            format,
            ..TpcdsObtOptions::default()
        };
        let mut digests = Vec::new();
        for threads in [1, 4, 7] {
            let (dir, _) = generate(0.01, &options, threads);
            digests.push((
                sha256(
                    &dir.path()
                        .join(format!("{OBT_TABLE_NAME}.{}", format.name())),
                ),
                sha256(&dir.path().join(format!("{OBT_TABLE_NAME}_manifest.json"))),
            ));
        }
        assert!(
            digests.windows(2).all(|pair| pair[0] == pair[1]),
            "{format:?}"
        );
    }
}

#[test]
fn every_row_has_the_columns_of_its_mode_and_the_manifest_counts_them() {
    for (mode, columns) in [("full", 715), ("minimal", 424)] {
        let (dir, files) = generate(0.01, &delimited(mode, &[]), 2);
        let data = fs::read_to_string(dir.path().join(format!("{OBT_TABLE_NAME}.dat"))).unwrap();
        let rows = data.lines().count() as u64;
        assert_eq!(files[0].rows, rows);
        assert!(
            data.lines()
                .all(|line| line.matches('|').count() == columns - 1)
        );
        let manifest =
            fs::read_to_string(dir.path().join(format!("{OBT_TABLE_NAME}_manifest.json"))).unwrap();
        assert!(manifest.contains(&format!("\"column_count\": {columns},")));
        assert!(manifest.contains(&format!("\"rows_total\": {rows},")));
    }
}

#[test]
fn item_columns_are_required_where_the_item_table_has_no_null_as_in_the_reference() {
    let plan = Plan::new("full");
    let dims = Dimensions::build(&plan, 0.01, 2, &AtomicBool::new(false)).unwrap();
    let schema = plan.schema(&dims);
    let required = |name: &str| !schema.field_with_name(name).unwrap().is_nullable();
    assert!(required("item_i_item_sk") && required("item_i_item_id"));
    assert!(required("channel") && required("sale_id") && required("has_return"));
    // The current row of an item has no end date, so the column holds NULLs.
    assert!(!required("item_i_rec_end_date"));
    assert!(!required("store_s_store_sk"));
}
