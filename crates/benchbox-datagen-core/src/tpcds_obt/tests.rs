use std::sync::atomic::AtomicBool;

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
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
        None,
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

#[test]
fn a_table_that_fits_one_part_keeps_the_plain_name_and_the_manifest_lists_it() {
    for format in [ObtFormat::Parquet, ObtFormat::Delimited] {
        let options = TpcdsObtOptions {
            dimension_mode: "minimal".to_owned(),
            format,
            ..TpcdsObtOptions::default()
        };
        let (dir, files) = generate(0.01, &options, 2);
        let name = format!("{OBT_TABLE_NAME}.{}", format.name());
        assert_eq!(
            files
                .iter()
                .map(|file| file.path.to_str().unwrap())
                .collect::<Vec<_>>(),
            [name.as_str(), "tpcds_sales_returns_obt_manifest.json"]
        );
        assert_eq!(
            files[0].bytes,
            fs::metadata(dir.path().join(&name)).unwrap().len()
        );
        assert!(!dir.path().join(format!("{name}.1")).exists());
        let manifest: serde_json::Value = serde_json::from_slice(
            &fs::read(dir.path().join(format!("{OBT_TABLE_NAME}_manifest.json"))).unwrap(),
        )
        .unwrap();
        assert_eq!(manifest["output_file"], name);
        assert_eq!(manifest["file_size_bytes"], files[0].bytes);
        assert_eq!(
            manifest["output_files"],
            serde_json::json!([{"file": name, "rows": files[0].rows, "bytes": files[0].bytes}])
        );
    }
}

#[test]
fn parts_of_an_earlier_run_do_not_survive_a_new_one() {
    let dir = tempfile::tempdir().unwrap();
    let name = format!("{OBT_TABLE_NAME}.parquet");
    for index in 1..=3 {
        fs::write(dir.path().join(format!("{name}.{index}")), b"stale").unwrap();
    }
    let options = TpcdsObtOptions {
        dimension_mode: "minimal".to_owned(),
        channels: vec!["web".to_owned()],
        ..TpcdsObtOptions::default()
    };
    write(0.01, dir.path(), &options, None, 2, &AtomicBool::new(false)).unwrap();
    assert!(dir.path().join(&name).exists());
    for index in 1..=3 {
        assert!(!dir.path().join(format!("{name}.{index}")).exists());
    }
}

/// Accepts at most three bytes per call, as a pipe or an interrupted write may.
struct ShortWriter(Vec<u8>);

impl Write for ShortWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = buf.len().min(3);
        self.0.extend_from_slice(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn the_sink_counts_only_the_bytes_the_inner_writer_accepted() {
    let mut sink = Sink {
        file: Some(BufWriter::with_capacity(1, ShortWriter(Vec::new()))),
        bytes: 0,
    };
    sink.write_all(b"0123456789").unwrap();
    sink.flush().unwrap();
    assert_eq!(sink.bytes, 10);
    assert_eq!(
        sink.file.unwrap().into_inner().ok().unwrap().0,
        b"0123456789"
    );
}

#[test]
fn every_part_of_the_table_reports_the_table_name() {
    let (_dir, files) = generate(0.01, &TpcdsObtOptions::default(), 2);
    assert_eq!(files[0].table, OBT_TABLE_NAME);
    assert_eq!(files[1].table, format!("{OBT_TABLE_NAME}_manifest"));
}

#[test]
fn default_workers_are_capped_and_explicit_workers_are_not() {
    let default = default_threads(None);
    assert!((1..=MAX_DEFAULT_THREADS).contains(&default));
    assert_eq!(default_threads(NonZeroUsize::new(64)), 64);
    assert_eq!(default_threads(NonZeroUsize::new(1)), 1);
}

fn read_parquet(path: &Path) -> (Vec<RecordBatch>, u64) {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
    let rows = reader.metadata().file_metadata().num_rows() as u64;
    (reader.build().unwrap().map(Result::unwrap).collect(), rows)
}

fn split(dir: &Path, options: &TpcdsObtOptions, parts: usize) -> Vec<SourceFile> {
    let parts = NonZeroUsize::new(parts);
    let mut files = write(0.01, dir, options, parts, 3, &AtomicBool::new(false)).unwrap();
    files.pop();
    files
}

fn names(files: &[SourceFile]) -> Vec<String> {
    files
        .iter()
        .map(|file| file.path.to_string_lossy().into_owned())
        .collect()
}

#[test]
fn requested_parts_hold_the_rows_of_the_single_file_in_order() {
    for format in [ObtFormat::Delimited, ObtFormat::Parquet] {
        let extension = format.name();
        let options = TpcdsObtOptions {
            format,
            ..delimited("minimal", &[])
        };
        let (whole, single) = generate(0.01, &options, 2);
        let whole = whole.path().join(&single[0].path);
        let dir = tempfile::tempdir().unwrap();
        let files = split(dir.path(), &options, 4);
        let expected: Vec<_> = (1..=4)
            .map(|n| format!("{OBT_TABLE_NAME}.{n}.{extension}"))
            .collect();
        assert_eq!(names(&files), expected);
        let paths: Vec<_> = files.iter().map(|f| dir.path().join(&f.path)).collect();
        if format == ObtFormat::Delimited {
            let mut joined = Vec::new();
            for (file, path) in files.iter().zip(&paths) {
                let bytes = fs::read(path).unwrap();
                assert_eq!(bytes.len() as u64, file.bytes);
                let lines = bytes.iter().filter(|&&b| b == b'\n').count() as u64;
                assert!(lines > 0 && lines == file.rows);
                joined.extend(bytes);
            }
            assert!(joined == fs::read(&whole).unwrap());
        } else {
            let mut batches = Vec::new();
            for (file, path) in files.iter().zip(&paths) {
                let (read, rows) = read_parquet(path);
                assert!(rows > 0 && rows == file.rows);
                batches.extend(read);
            }
            let whole = read_parquet(&whole).0;
            let schema = whole[0].schema();
            assert!(
                concat_batches(&schema, &batches).unwrap()
                    == concat_batches(&schema, &whole).unwrap()
            );
        }
    }
}

#[test]
fn a_split_run_refuses_a_used_directory_and_a_default_run_leaves_other_files() {
    for format in [ObtFormat::Delimited, ObtFormat::Parquet] {
        let options = TpcdsObtOptions {
            format,
            ..delimited("minimal", &["web"])
        };
        let dir = tempfile::tempdir().unwrap();
        let unrelated = [
            format!("{OBT_TABLE_NAME}.1.{}", format.name()),
            "notes_00.txt".to_owned(),
        ];
        for name in &unrelated {
            fs::write(dir.path().join(name), "mine").unwrap();
        }
        let untouched = || {
            for name in &unrelated {
                assert_eq!(fs::read_to_string(dir.path().join(name)).unwrap(), "mine");
            }
        };

        let refused = write(
            0.01,
            dir.path(),
            &options,
            NonZeroUsize::new(2),
            2,
            &AtomicBool::new(false),
        );
        assert!(matches!(refused, Err(Error::Write(_))));
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), unrelated.len());
        untouched();

        write(0.01, dir.path(), &options, None, 2, &AtomicBool::new(false)).unwrap();
        untouched();
    }
}

#[test]
fn more_parts_than_a_chunk_count_still_split_by_source_row() {
    let options = delimited("minimal", &["web"]);
    let dir = tempfile::tempdir().unwrap();
    let rows = tpcds::source_rows("web_sales", 0.01);
    let asked = rows.div_ceil(CHUNK_SOURCE_ROWS) as usize + 2;
    let files = split(dir.path(), &options, asked);
    assert_eq!(files.len(), asked);
    assert!(files.iter().all(|file| file.rows > 0));
}
