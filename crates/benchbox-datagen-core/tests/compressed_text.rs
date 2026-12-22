use std::fs::{self, File};
use std::io::{BufReader, Read};
use std::num::NonZeroUsize;
use std::path::Path;

use benchbox_datagen_core::{
    Compression, Error, FileStats, Format, GeneratorOptions, OutputRequest, write_benchmark,
};
use flate2::read::MultiGzDecoder;

const CODECS: [(Compression, &str); 2] = [(Compression::Gzip, "gz"), (Compression::Zstd, "zst")];

fn request(
    benchmark: &str,
    dir: &Path,
    scale_factor: f64,
    parts: i32,
    compression: Option<Compression>,
    level: Option<i32>,
) -> OutputRequest {
    OutputRequest {
        benchmark: benchmark.parse().unwrap(),
        scale_factor,
        format: Format::Tbl,
        compression,
        compression_level: level,
        threads: NonZeroUsize::new(4),
        parts,
        seed: None,
        options: GeneratorOptions::default(),
        output_dir: dir.to_path_buf(),
        layout: Default::default(),
        digests: false,
    }
}

fn decoder(path: &Path, codec: Compression) -> Box<dyn Read> {
    let file = BufReader::new(File::open(path).unwrap());
    match codec {
        Compression::Gzip => Box::new(MultiGzDecoder::new(file)),
        _ => Box::new(zstd::Decoder::new(file).unwrap()),
    }
}

fn same_bytes(mut left: impl Read, mut right: impl Read, label: &str) {
    let (mut a, mut b) = (vec![0u8; 1 << 20], vec![0u8; 1 << 20]);
    let mut offset = 0u64;
    loop {
        let (x, y) = (fill(&mut left, &mut a), fill(&mut right, &mut b));
        assert_eq!(x, y, "{label}: lengths differ near byte {offset}");
        assert!(a[..x] == b[..y], "{label}: bytes differ near byte {offset}");
        if x == 0 {
            return;
        }
        offset += x as u64;
    }
}

fn fill(reader: &mut impl Read, buffer: &mut [u8]) -> usize {
    let mut filled = 0;
    while filled < buffer.len() {
        match reader.read(&mut buffer[filled..]).unwrap() {
            0 => break,
            read => filled += read,
        }
    }
    filled
}

fn assert_decodes_to_plain(benchmark: &str, scale_factor: f64, parts: i32) {
    let plain_dir = tempfile::tempdir().unwrap();
    let plain = write_benchmark(&request(
        benchmark,
        plain_dir.path(),
        scale_factor,
        parts,
        None,
        None,
    ))
    .unwrap();
    for (codec, extension) in CODECS {
        let dir = tempfile::tempdir().unwrap();
        let packed = write_benchmark(&request(
            benchmark,
            dir.path(),
            scale_factor,
            parts,
            Some(codec),
            Some(9),
        ))
        .unwrap();
        assert_eq!(plain.len(), packed.len());
        for (plain, packed) in plain.iter().zip(&packed) {
            let label = format!("{benchmark} {codec} {}", packed.path.display());
            assert_eq!(plain.table, packed.table);
            assert_eq!(plain.rows, packed.rows, "{label}");
            let name = plain.path.file_name().unwrap().to_string_lossy();
            assert_eq!(
                packed.path.file_name().unwrap().to_string_lossy(),
                format!("{name}.{extension}"),
                "{label}"
            );
            assert_eq!(packed.bytes, fs::metadata(&packed.path).unwrap().len());
            assert!(packed.bytes < plain.bytes || plain.bytes < 512, "{label}");
            same_bytes(
                File::open(&plain.path).unwrap(),
                decoder(&packed.path, codec),
                &label,
            );
        }
    }
}

#[test]
fn tpch_decodes_to_the_plain_output() {
    assert_decodes_to_plain("tpch", 0.01, 1);
    assert_decodes_to_plain("tpch", 0.01, 3);
}

#[test]
fn tpcds_decodes_to_the_plain_output() {
    assert_decodes_to_plain("tpcds", 0.01, 1);
    assert_decodes_to_plain("tpcds", 0.01, 3);
}

#[test]
fn ssb_decodes_to_the_plain_output() {
    assert_decodes_to_plain("ssb", 0.01, 1);
    assert_decodes_to_plain("ssb", 0.01, 2);
}

#[test]
#[ignore = "scale factor 1 takes minutes; the compressed-text CI job runs it"]
fn tpch_scale_factor_one_decodes_to_the_plain_output() {
    assert_decodes_to_plain("tpch", 1.0, 1);
}

#[test]
#[ignore = "scale factor 1 takes minutes; the compressed-text CI job runs it"]
fn tpcds_scale_factor_one_decodes_to_the_plain_output() {
    assert_decodes_to_plain("tpcds", 1.0, 1);
}

#[test]
fn default_levels_and_part_names_follow_the_plain_conventions() {
    let dir = tempfile::tempdir().unwrap();
    let files: Vec<FileStats> = write_benchmark(&request(
        "tpch",
        dir.path(),
        0.01,
        3,
        Some(Compression::Zstd),
        None,
    ))
    .unwrap();
    assert!(dir.path().join("lineitem.tbl.2.zst").exists());
    assert!(dir.path().join("nation.tbl.zst").exists());
    let names: Vec<_> = files
        .iter()
        .map(|file| {
            file.path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    assert!(names.iter().all(|name| name.ends_with(".zst")));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), names.len());
}

#[test]
fn levels_are_validated_and_only_apply_to_text_codecs() {
    let dir = tempfile::tempdir().unwrap();
    let run = |compression, level| {
        write_benchmark(&request("tpch", dir.path(), 0.01, 1, compression, level)).err()
    };
    assert!(matches!(
        run(Some(Compression::Gzip), Some(10)),
        Some(Error::InvalidCompressionLevel { level: 10, .. })
    ));
    assert!(matches!(
        run(Some(Compression::Zstd), Some(99)),
        Some(Error::InvalidCompressionLevel { level: 99, .. })
    ));
    assert!(matches!(
        run(None, Some(3)),
        Some(Error::UnsupportedCompressionLevel { .. })
    ));
    assert!(matches!(
        run(Some(Compression::Snappy), None),
        Some(Error::UnsupportedCompression { .. })
    ));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    let mut parquet = request(
        "tpch",
        dir.path(),
        0.01,
        1,
        Some(Compression::Zstd),
        Some(3),
    );
    parquet.format = Format::Parquet;
    assert!(matches!(
        write_benchmark(&parquet),
        Err(Error::UnsupportedCompressionLevel { .. })
    ));
}

#[test]
fn a_higher_level_does_not_change_the_decoded_bytes() {
    let low = tempfile::tempdir().unwrap();
    let high = tempfile::tempdir().unwrap();
    for (dir, level) in [(&low, 1), (&high, 19)] {
        write_benchmark(&request(
            "tpch",
            dir.path(),
            0.01,
            1,
            Some(Compression::Zstd),
            Some(level),
        ))
        .unwrap();
    }
    let size = |dir: &tempfile::TempDir| {
        fs::metadata(dir.path().join("lineitem.tbl.zst"))
            .unwrap()
            .len()
    };
    assert!(size(&high) < size(&low));
    same_bytes(
        decoder(&low.path().join("lineitem.tbl.zst"), Compression::Zstd),
        decoder(&high.path().join("lineitem.tbl.zst"), Compression::Zstd),
        "levels",
    );
}
