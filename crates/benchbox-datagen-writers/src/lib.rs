//! Parquet and delimited file writers for benchbox-datagen table streams.

mod parallel;
mod receipt;
mod text;

use std::fmt::{self, Display};
use std::io::{self, Write};
use std::str::FromStr;
use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use parquet::basic::{Compression as ParquetCompression, GzipLevel, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::metadata::KeyValue;
pub use parquet::file::metadata::SortingColumn;
use parquet::file::properties::WriterProperties;

pub const ROW_GROUP_ROWS: usize = 122_880;
pub const PARQUET_WRITER_KEY: &str = "benchbox.parquet_writer";
pub const ROW_GROUP_ROWS_KEY: &str = "benchbox.parquet_row_group_rows";
pub const ROW_GROUP_BYTES_KEY: &str = "benchbox.parquet_row_group_bytes";
const VECTOR_ROW_GROUP_BYTES: usize = 128 << 20;
pub const LAYOUT_SPEC_KEY: &str = "benchbox.layout_spec";
pub const LAYOUT_HASH_KEY: &str = "benchbox.layout_hash";

/// Identity recorded in every Parquet file. It carries only the major version,
/// so Parquet bytes change only when generation changes, not on every release.
pub fn parquet_writer_identity() -> String {
    format!("benchbox-datagen-{}", env!("CARGO_PKG_VERSION_MAJOR"))
}

pub use parallel::{EncoderThreads, ParallelParquetWriter};
pub use receipt::{DigestWriter, file_metrics};
pub use text::{TextCodec, TextCompression, TextEncoder};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Written {
    pub rows: u64,
    pub row_groups: u64,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("unknown compression {0:?}; supported: none, snappy, gzip, zstd")]
    UnknownCompression(String),
    #[error("{codec} compression level {level} is outside {min}..={max}")]
    InvalidCompressionLevel {
        codec: &'static str,
        level: i32,
        min: i32,
        max: i32,
    },
    #[error(transparent)]
    Arrow(#[from] ArrowError),
    #[error(transparent)]
    Parquet(#[from] ParquetError),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("invalid parquet metadata: {0}")]
    Metadata(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Compression {
    None,
    #[default]
    Snappy,
    Gzip,
    Zstd,
}

impl Compression {
    pub fn name(self) -> &'static str {
        match self {
            Compression::None => "none",
            Compression::Snappy => "snappy",
            Compression::Gzip => "gzip",
            Compression::Zstd => "zstd",
        }
    }

    fn parquet(self) -> ParquetCompression {
        match self {
            Compression::None => ParquetCompression::UNCOMPRESSED,
            Compression::Snappy => ParquetCompression::SNAPPY,
            Compression::Gzip => ParquetCompression::GZIP(GzipLevel::default()),
            Compression::Zstd => ParquetCompression::ZSTD(ZstdLevel::default()),
        }
    }
}

impl fmt::Display for Compression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for Compression {
    type Err = Error;

    fn from_str(name: &str) -> Result<Self, Error> {
        [
            Compression::None,
            Compression::Snappy,
            Compression::Gzip,
            Compression::Zstd,
        ]
        .into_iter()
        .find(|compression| compression.name().eq_ignore_ascii_case(name))
        .ok_or_else(|| Error::UnknownCompression(name.to_owned()))
    }
}

#[derive(Debug, Default)]
pub struct DelimitedBuffer {
    bytes: Vec<u8>,
    rows: u64,
}

impl DelimitedBuffer {
    pub fn push<R: Display>(&mut self, row: &R) {
        write!(self.bytes, "{row}").expect("writing to a Vec cannot fail");
        match self.bytes.last_mut() {
            Some(last @ b'|') => *last = b'\n',
            _ => self.bytes.push(b'\n'),
        }
        self.rows += 1;
    }

    pub fn rows(&self) -> u64 {
        self.rows
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn buffered(&self) -> usize {
        self.bytes.len()
    }

    pub fn flush_to<W: Write>(&mut self, sink: &mut W) -> io::Result<()> {
        sink.write_all(&self.bytes)?;
        self.bytes.clear();
        Ok(())
    }
}

fn properties_with_rows(
    compression: Compression,
    max_rows: usize,
    extra_metadata: &[(String, String)],
    sorting_columns: Option<Vec<SortingColumn>>,
) -> WriterProperties {
    let mut metadata = Vec::with_capacity(1 + extra_metadata.len());
    metadata.push(KeyValue::new(
        PARQUET_WRITER_KEY.to_owned(),
        parquet_writer_identity(),
    ));
    for (key, value) in extra_metadata {
        metadata.push(KeyValue::new(key.clone(), value.clone()));
    }
    let mut builder = WriterProperties::builder()
        .set_compression(compression.parquet())
        .set_max_row_group_row_count(Some(max_rows))
        .set_created_by(parquet_writer_identity())
        .set_key_value_metadata(Some(metadata));
    if let Some(columns) = sorting_columns {
        builder = builder.set_sorting_columns(Some(columns));
    }
    builder.build()
}

pub fn effective_row_group_rows(schema: &SchemaRef, row_group_rows: Option<usize>) -> usize {
    if let Some(rows) = row_group_rows {
        return rows.max(1);
    }
    let vector_bytes: usize = schema
        .fields()
        .iter()
        .filter_map(|field| match field.data_type() {
            DataType::FixedSizeList(item, width) if item.data_type() == &DataType::Float32 => {
                Some(*width as usize * size_of::<f32>())
            }
            _ => None,
        })
        .sum();
    if vector_bytes == 0 {
        ROW_GROUP_ROWS
    } else {
        (VECTOR_ROW_GROUP_BYTES / (vector_bytes + 128)).clamp(1, ROW_GROUP_ROWS)
    }
}

struct Sink<W>(Option<W>);

impl<W: Write> Write for Sink<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.0.as_mut() {
            Some(sink) => sink.write(buf),
            None => Err(io::ErrorKind::BrokenPipe.into()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self.0.as_mut() {
            Some(sink) => sink.flush(),
            None => Ok(()),
        }
    }
}

/// Writes one table as a sequence of Parquet part files of at most `part_row_groups` row groups each, so the
/// footer metadata a file holds until it is closed stays the same size however large the table is.
///
/// Each part is a [`ParallelParquetWriter`] file: its row groups, writer properties, schema, values and provenance are
/// those of a single-file write; only the file count differs. Parts break on row-group boundaries (a part holds
/// `part_row_groups * ROW_GROUP_ROWS` rows, the last one the rest), so they depend only on the rows written, never on
/// the encoder threads or on how the caller splits its batches. A part is opened by `open` (given its 1-based index) when its
/// first row arrives, and handed to `close` with its row count the moment it is full or the table ends, so no
/// finished part stays open. A table with no rows still produces one empty part.
pub struct PartedParquetWriter<W, R, O, C>
where
    W: Write + Send,
    O: FnMut(usize) -> Result<W, Error>,
    C: FnMut(W, u64) -> Result<R, Error>,
{
    open: O,
    close: C,
    schema: SchemaRef,
    compression: Compression,
    encoders: Arc<EncoderThreads>,
    part_rows: usize,
    current: Option<ParallelParquetWriter<W>>,
    current_rows: usize,
    closed: Vec<R>,
}

impl<W, R, O, C> PartedParquetWriter<W, R, O, C>
where
    W: Write + Send,
    O: FnMut(usize) -> Result<W, Error>,
    C: FnMut(W, u64) -> Result<R, Error>,
{
    /// `part_row_groups` is the row-group cap of a part and must be at least 1.
    pub fn new(
        schema: SchemaRef,
        compression: Compression,
        encoders: Arc<EncoderThreads>,
        part_row_groups: usize,
        open: O,
        close: C,
    ) -> Self {
        Self {
            open,
            close,
            schema,
            compression,
            encoders,
            part_rows: part_row_groups.max(1) * ROW_GROUP_ROWS,
            current: None,
            current_rows: 0,
            closed: Vec::new(),
        }
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let take = (self.part_rows - self.current_rows).min(batch.num_rows() - offset);
            self.part()?.write(&batch.slice(offset, take))?;
            offset += take;
            self.current_rows += take;
            if self.current_rows == self.part_rows {
                self.close_part()?;
            }
        }
        Ok(())
    }

    fn part(&mut self) -> Result<&mut ParallelParquetWriter<W>, Error> {
        if self.current.is_none() {
            let sink = (self.open)(self.closed.len() + 1)?;
            let writer = ParallelParquetWriter::new(
                sink,
                self.schema.clone(),
                self.compression,
                &[],
                None,
                Some(ROW_GROUP_ROWS),
                self.encoders.clone(),
            )?;
            self.current = Some(writer.one_batch_at_a_time());
        }
        Ok(self.current.as_mut().expect("the part was just opened"))
    }

    /// Ends the open part, if any; the next row written starts a new one.
    pub fn next_part(&mut self) -> Result<(), Error> {
        self.close_part()
    }

    fn close_part(&mut self) -> Result<(), Error> {
        if let Some(writer) = self.current.take() {
            let (sink, written) = writer.finish_counted()?;
            self.closed.push((self.close)(sink, written.rows)?);
            self.current_rows = 0;
        }
        Ok(())
    }

    /// Closes the last part and returns what `close` returned for every part, in order.
    pub fn finish(mut self) -> Result<Vec<R>, Error> {
        if self.closed.is_empty() && self.current.is_none() {
            self.part()?;
        }
        self.close_part()?;
        Ok(self.closed)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int64Array, StringArray};
    use arrow::compute::concat_batches;
    use arrow::datatypes::{DataType, Field, Schema};
    use bytes::Bytes;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("note", DataType::Utf8, true),
        ]))
    }

    fn batch(range: std::ops::Range<i64>) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(range.clone())),
                Arc::new(StringArray::from_iter_values(
                    range.map(|value| format!("n{value}")),
                )),
            ],
        )
        .unwrap()
    }

    fn write_all(
        splits: impl IntoIterator<Item = std::ops::Range<i64>>,
        compression: Compression,
        threads: usize,
    ) -> Vec<u8> {
        let mut writer = ParallelParquetWriter::new(
            Vec::new(),
            schema(),
            compression,
            &[],
            None,
            None,
            EncoderThreads::new(threads).unwrap(),
        )
        .unwrap()
        .whole_row_groups(threads);
        for split in splits {
            writer.write(&batch(split)).unwrap();
        }
        writer.finish_counted().unwrap().0
    }

    #[test]
    fn delimited_rows_drop_the_trailing_separator() {
        struct Row;
        impl Display for Row {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("1|two|3|")
            }
        }
        let mut buffer = DelimitedBuffer::default();
        buffer.push(&Row);
        buffer.push(&Row);
        assert_eq!(buffer.as_bytes(), b"1|two|3\n1|two|3\n");
        assert_eq!(buffer.rows(), 2);
    }

    #[test]
    fn compression_names_parse_case_insensitively() {
        assert_eq!("ZSTD".parse::<Compression>().unwrap(), Compression::Zstd);
        assert!(matches!(
            "lz4".parse::<Compression>(),
            Err(Error::UnknownCompression(_))
        ));
    }

    #[test]
    fn row_groups_hold_the_fixed_row_count_whatever_the_batch_sizes() {
        let total = (ROW_GROUP_ROWS * 2 + 77) as i64;
        let coarse = write_all(std::iter::once(0..total), Compression::Zstd, 1);
        let fine_splits: Vec<_> = (0..total)
            .step_by(10_007)
            .map(|start| start..(start + 10_007).min(total))
            .collect();
        let fine = write_all(fine_splits.clone(), Compression::Zstd, 1);
        assert_eq!(coarse, fine);
        assert_eq!(coarse, write_all(fine_splits, Compression::Zstd, 4));

        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(coarse)).unwrap();
        let metadata = builder.metadata().file_metadata();
        assert_eq!(metadata.num_rows(), total);
        let groups: Vec<_> = builder
            .metadata()
            .row_groups()
            .iter()
            .map(|group| group.num_rows() as usize)
            .collect();
        assert_eq!(groups, [ROW_GROUP_ROWS, ROW_GROUP_ROWS, 77]);
        let writer = metadata
            .key_value_metadata()
            .unwrap()
            .iter()
            .find(|entry| entry.key == PARQUET_WRITER_KEY)
            .and_then(|entry| entry.value.clone());
        assert_eq!(writer, Some(parquet_writer_identity()));
    }

    #[test]
    fn every_compression_round_trips() {
        for compression in [
            Compression::None,
            Compression::Snappy,
            Compression::Gzip,
            Compression::Zstd,
        ] {
            let bytes = write_all(std::iter::once(0..1000), compression, 2);
            let rows: usize = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
                .unwrap()
                .build()
                .unwrap()
                .map(|batch| batch.unwrap().num_rows())
                .sum();
            assert_eq!(rows, 1000, "{compression}");
        }
    }

    fn read_back(bytes: Vec<u8>) -> (Vec<RecordBatch>, Vec<usize>) {
        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)).unwrap();
        let groups = builder
            .metadata()
            .row_groups()
            .iter()
            .map(|group| group.num_rows() as usize)
            .collect();
        let batches = builder
            .build()
            .unwrap()
            .map(|batch| batch.unwrap())
            .collect();
        (batches, groups)
    }

    fn write_parts(
        total: i64,
        step: usize,
        cap: usize,
        threads: usize,
    ) -> Vec<(Vec<u8>, u64, Vec<usize>)> {
        let mut indexes = Vec::new();
        let mut writer = PartedParquetWriter::new(
            schema(),
            Compression::Snappy,
            EncoderThreads::new(threads).unwrap(),
            cap,
            |index| {
                indexes.push(index);
                Ok(Vec::new())
            },
            |bytes, rows| {
                let groups = read_back(bytes.clone()).1;
                Ok((bytes, rows, groups))
            },
        );
        for start in (0..total).step_by(step) {
            writer
                .write(&batch(start..(start + step as i64).min(total)))
                .unwrap();
        }
        let parts = writer.finish().unwrap();
        assert_eq!(indexes, (1..=parts.len()).collect::<Vec<_>>());
        parts
    }

    #[test]
    fn parted_writer_breaks_on_row_group_boundaries_whatever_the_threads_and_batches() {
        let total = (ROW_GROUP_ROWS * 5 + 100) as i64;
        let parts = write_parts(total, 70_001, 2, 1);
        let groups: Vec<_> = parts.iter().map(|part| part.2.clone()).collect();
        assert_eq!(
            groups,
            [
                vec![ROW_GROUP_ROWS; 2],
                vec![ROW_GROUP_ROWS; 2],
                vec![ROW_GROUP_ROWS, 100]
            ]
        );
        assert_eq!(
            parts.iter().map(|part| part.1).collect::<Vec<_>>(),
            [
                2 * ROW_GROUP_ROWS as u64,
                2 * ROW_GROUP_ROWS as u64,
                ROW_GROUP_ROWS as u64 + 100
            ]
        );
        // The bytes depend on the batches written, as for one file, and not on the threads.
        for threads in [3, 8] {
            let other = write_parts(total, 70_001, 2, threads);
            assert!(other.iter().map(|p| &p.0).eq(parts.iter().map(|p| &p.0)));
        }
        // Other batch sizes move no part boundary.
        for step in [12_345, 400_000] {
            let other = write_parts(total, step, 2, 2);
            assert_eq!(
                other.iter().map(|p| (&p.1, &p.2)).collect::<Vec<_>>(),
                parts.iter().map(|p| (&p.1, &p.2)).collect::<Vec<_>>()
            );
        }
        let rows: Vec<_> = parts
            .into_iter()
            .flat_map(|part| read_back(part.0).0)
            .collect();
        let single = write_all(std::iter::once(0..total), Compression::Snappy, 1);
        assert_eq!(
            concat_batches(&schema(), &rows).unwrap(),
            concat_batches(&schema(), &read_back(single).0).unwrap()
        );
    }

    #[test]
    fn parted_writer_opens_no_part_after_an_exact_multiple_and_one_for_an_empty_table() {
        let exact = write_parts((ROW_GROUP_ROWS * 2) as i64, 50_000, 1, 2);
        assert_eq!(exact.len(), 2);
        let empty = write_parts(0, 1, 1, 2);
        assert_eq!(empty.len(), 1);
        assert_eq!(empty[0].1, 0);
    }
}
