//! Parquet and delimited file writers for benchbox-datagen table streams.

mod parallel;
mod receipt;
mod text;

use std::collections::VecDeque;
use std::fmt::{self, Display};
use std::io::{self, Write};
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;

use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::{
    ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory, compute_leaves,
};
use parquet::basic::{Compression as ParquetCompression, GzipLevel, ZstdLevel};
use parquet::errors::ParquetError;
pub use parquet::file::metadata::SortingColumn;
use parquet::file::metadata::{KeyValue, ParquetMetaData};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;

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

type Encoded = Result<Vec<ArrowColumnChunk>, Error>;

struct EncodeJob {
    group: usize,
    batch: RecordBatch,
    reply: mpsc::Sender<Encoded>,
}

fn encode_group(
    factory: &ArrowRowGroupWriterFactory,
    schema: &SchemaRef,
    group: usize,
    batch: &RecordBatch,
) -> Encoded {
    let mut writers = factory.create_column_writers(group)?;
    let mut targets = writers.iter_mut();
    for (field, array) in schema.fields().iter().zip(batch.columns()) {
        for leaf in compute_leaves(field, array)? {
            targets
                .next()
                .expect("one column writer per Parquet leaf")
                .write(&leaf)?;
        }
    }
    Ok(writers
        .into_iter()
        .map(ArrowColumnWriter::close)
        .collect::<Result<_, _>>()?)
}

struct EncodePool {
    jobs: Option<mpsc::Sender<EncodeJob>>,
    workers: Vec<thread::JoinHandle<()>>,
}

impl EncodePool {
    fn new(threads: usize, factory: &Arc<ArrowRowGroupWriterFactory>, schema: &SchemaRef) -> Self {
        let (jobs, queue) = mpsc::channel::<EncodeJob>();
        let queue = Arc::new(Mutex::new(queue));
        let workers = (0..threads)
            .map(|_| {
                let (queue, factory, schema) = (queue.clone(), factory.clone(), schema.clone());
                thread::spawn(move || {
                    loop {
                        let job = match queue.lock() {
                            Ok(queue) => queue.recv(),
                            Err(_) => return,
                        };
                        let Ok(job) = job else { return };
                        let encoded = encode_group(&factory, &schema, job.group, &job.batch);
                        if job.reply.send(encoded).is_err() {
                            return;
                        }
                    }
                })
            })
            .collect();
        Self {
            jobs: Some(jobs),
            workers,
        }
    }
}

impl Drop for EncodePool {
    fn drop(&mut self) {
        self.jobs.take();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

fn properties(
    compression: Compression,
    extra_metadata: &[(String, String)],
    sorting_columns: Option<Vec<SortingColumn>>,
) -> WriterProperties {
    properties_with_rows(compression, ROW_GROUP_ROWS, extra_metadata, sorting_columns)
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

/// Streams batches through one Arrow writer. Fixed-width float vectors use a lower row ceiling
/// when their estimated uncompressed size would exceed the byte cap.
pub struct IncrementalParquetWriter<W: Write + Send> {
    writer: ArrowWriter<Sink<W>>,
    rows: u64,
    max_rows: usize,
    byte_capped: bool,
}

impl<W: Write + Send> IncrementalParquetWriter<W> {
    pub fn new(sink: W, schema: SchemaRef, compression: Compression) -> Result<Self, Error> {
        Self::with_options(sink, schema, compression, &[], None)
    }

    pub fn with_metadata(
        sink: W,
        schema: SchemaRef,
        compression: Compression,
        extra_metadata: &[(String, String)],
    ) -> Result<Self, Error> {
        Self::with_options(sink, schema, compression, extra_metadata, None)
    }

    pub fn with_options(
        sink: W,
        schema: SchemaRef,
        compression: Compression,
        extra_metadata: &[(String, String)],
        sorting_columns: Option<Vec<SortingColumn>>,
    ) -> Result<Self, Error> {
        Self::with_options_and_row_group_rows(
            sink,
            schema,
            compression,
            extra_metadata,
            sorting_columns,
            None,
        )
    }

    pub fn with_options_and_row_group_rows(
        sink: W,
        schema: SchemaRef,
        compression: Compression,
        extra_metadata: &[(String, String)],
        sorting_columns: Option<Vec<SortingColumn>>,
        row_group_rows: Option<usize>,
    ) -> Result<Self, Error> {
        let max_rows = effective_row_group_rows(&schema, row_group_rows);
        let byte_capped = row_group_rows.is_none() && max_rows < ROW_GROUP_ROWS;
        Ok(Self {
            writer: ArrowWriter::try_new(
                Sink(Some(sink)),
                schema,
                Some(properties_with_rows(
                    compression,
                    max_rows,
                    extra_metadata,
                    sorting_columns,
                )),
            )?,
            rows: 0,
            max_rows,
            byte_capped,
        })
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        self.writer.write(batch)?;
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    pub fn finish(self) -> Result<(W, u64), Error> {
        let (sink, written) = self.finish_counted()?;
        Ok((sink, written.rows))
    }

    pub fn finish_counted(self) -> Result<(W, Written), Error> {
        let rows = self.rows;
        let (sink, metadata) = self.finish_with_metadata()?;
        let row_groups = metadata.num_row_groups() as u64;
        Ok((sink, Written { rows, row_groups }))
    }

    pub fn finish_with_metadata(mut self) -> Result<(W, ParquetMetaData), Error> {
        if self.byte_capped && self.rows > self.max_rows as u64 {
            self.writer.append_key_value_metadata(KeyValue::new(
                ROW_GROUP_BYTES_KEY.to_owned(),
                VECTOR_ROW_GROUP_BYTES.to_string(),
            ));
        }
        let metadata = self.writer.finish()?;
        let sink = self
            .writer
            .inner_mut()
            .0
            .take()
            .ok_or_else(|| Error::Metadata("sink already taken".to_owned()))?;
        Ok((sink, metadata))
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

pub struct ParquetTableWriter<W: Write + Send> {
    file: SerializedFileWriter<W>,
    factory: Arc<ArrowRowGroupWriterFactory>,
    schema: SchemaRef,
    pool: Option<EncodePool>,
    in_flight: VecDeque<mpsc::Receiver<Encoded>>,
    max_in_flight: usize,
    groups: usize,
    pending: Vec<RecordBatch>,
    pending_rows: usize,
    rows: u64,
}

impl<W: Write + Send> ParquetTableWriter<W> {
    pub fn new(
        sink: W,
        schema: SchemaRef,
        compression: Compression,
        threads: usize,
    ) -> Result<Self, Error> {
        Self::with_options(sink, schema, compression, threads, &[], None)
    }

    pub fn with_metadata(
        sink: W,
        schema: SchemaRef,
        compression: Compression,
        threads: usize,
        extra_metadata: &[(String, String)],
    ) -> Result<Self, Error> {
        Self::with_options(sink, schema, compression, threads, extra_metadata, None)
    }

    pub fn with_options(
        sink: W,
        schema: SchemaRef,
        compression: Compression,
        threads: usize,
        extra_metadata: &[(String, String)],
        sorting_columns: Option<Vec<SortingColumn>>,
    ) -> Result<Self, Error> {
        let properties = properties(compression, extra_metadata, sorting_columns);
        let (file, factory) = ArrowWriter::try_new(sink, schema.clone(), Some(properties))?
            .into_serialized_writer()?;
        let factory = Arc::new(factory);
        let threads = threads.max(1);
        let pool = (threads > 1).then(|| EncodePool::new(threads, &factory, &schema));
        Ok(Self {
            file,
            factory,
            schema,
            pool,
            in_flight: VecDeque::new(),
            max_in_flight: threads + 1,
            groups: 0,
            pending: Vec::new(),
            pending_rows: 0,
            rows: 0,
        })
    }

    pub fn write(&mut self, batch: RecordBatch) -> Result<(), Error> {
        self.pending_rows += batch.num_rows();
        self.pending.push(batch);
        if self.pending_rows < ROW_GROUP_ROWS {
            return Ok(());
        }
        let merged = concat_batches(&self.schema, &self.pending)?;
        self.pending.clear();
        let mut offset = 0;
        while merged.num_rows() - offset >= ROW_GROUP_ROWS {
            self.submit(merged.slice(offset, ROW_GROUP_ROWS))?;
            offset += ROW_GROUP_ROWS;
        }
        self.pending_rows = merged.num_rows() - offset;
        if self.pending_rows > 0 {
            self.pending.push(merged.slice(offset, self.pending_rows));
        }
        Ok(())
    }

    fn submit(&mut self, group: RecordBatch) -> Result<(), Error> {
        self.rows += group.num_rows() as u64;
        let index = self.groups;
        self.groups += 1;
        let Some(pool) = &self.pool else {
            let chunks = encode_group(&self.factory, &self.schema, index, &group)?;
            return self.append(chunks);
        };
        let (reply, encoded) = mpsc::channel();
        let job = EncodeJob {
            group: index,
            batch: group,
            reply,
        };
        pool.jobs
            .as_ref()
            .expect("the job queue is open until the writer is finished")
            .send(job)
            .map_err(|_| Error::Io(io::Error::other("Parquet encoder thread stopped")))?;
        self.in_flight.push_back(encoded);
        while self.in_flight.len() > self.max_in_flight {
            self.drain_one()?;
        }
        Ok(())
    }

    fn drain_one(&mut self) -> Result<(), Error> {
        let Some(encoded) = self.in_flight.pop_front() else {
            return Ok(());
        };
        let chunks = encoded
            .recv()
            .map_err(|_| Error::Io(io::Error::other("Parquet encoder thread stopped")))??;
        self.append(chunks)
    }

    fn append(&mut self, chunks: Vec<ArrowColumnChunk>) -> Result<(), Error> {
        let mut group = self.file.next_row_group()?;
        for chunk in chunks {
            chunk.append_to_row_group(&mut group)?;
        }
        group.close()?;
        Ok(())
    }

    pub fn finish(self) -> Result<(W, u64), Error> {
        let (sink, written) = self.finish_counted()?;
        Ok((sink, written.rows))
    }

    pub fn finish_counted(mut self) -> Result<(W, Written), Error> {
        if self.pending_rows > 0 {
            let merged = concat_batches(&self.schema, &self.pending)?;
            self.pending.clear();
            self.submit(merged)?;
        }
        while !self.in_flight.is_empty() {
            self.drain_one()?;
        }
        let written = Written {
            rows: self.rows,
            row_groups: self.groups as u64,
        };
        Ok((self.file.into_inner()?, written))
    }
}

/// Parquet writer for very wide tables that keeps one open row group in memory instead of whole row groups
/// of Arrow data.
///
/// The file has the row groups of [`ROW_GROUP_ROWS`] rows, the writer properties, the schema, the values and the
/// provenance that [`ParquetTableWriter`] gives it. Only the memory differs: each batch is split at the row-group
/// boundary with zero-copy slices and streamed into the per-column writers of the open row group (columns encoded in
/// parallel on `threads` threads), and a row group closes the moment it is full, so resident memory is the compressed
/// pages of one group plus the batches the caller holds. Page boundaries follow the batch sequence the caller writes;
/// they do not depend on `threads`, so the same batches give the same bytes at any thread count.
pub struct BoundedParquetWriter<W: Write + Send> {
    file: SerializedFileWriter<W>,
    factory: ArrowRowGroupWriterFactory,
    schema: SchemaRef,
    threads: usize,
    open: Vec<Mutex<ArrowColumnWriter>>,
    open_rows: usize,
    groups: usize,
    rows: u64,
}

impl<W: Write + Send> BoundedParquetWriter<W> {
    pub fn new(
        sink: W,
        schema: SchemaRef,
        compression: Compression,
        threads: usize,
    ) -> Result<Self, Error> {
        let (file, factory) = ArrowWriter::try_new(
            sink,
            schema.clone(),
            Some(properties(compression, &[], None)),
        )?
        .into_serialized_writer()?;
        Ok(Self {
            file,
            factory,
            schema,
            threads: threads.max(1),
            open: Vec::new(),
            open_rows: 0,
            groups: 0,
            rows: 0,
        })
    }

    /// Feeds rows to the open row group, closing it whenever it reaches [`ROW_GROUP_ROWS`].
    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let take = (ROW_GROUP_ROWS - self.open_rows).min(batch.num_rows() - offset);
            self.encode(&batch.slice(offset, take))?;
            offset += take;
            self.rows += take as u64;
            self.open_rows += take;
            if self.open_rows == ROW_GROUP_ROWS {
                self.close_group()?;
            }
        }
        Ok(())
    }

    fn encode(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        if self.open.is_empty() {
            self.open = self
                .factory
                .create_column_writers(self.groups)?
                .into_iter()
                .map(Mutex::new)
                .collect();
        }
        let mut leaves = Vec::with_capacity(self.open.len());
        for (field, array) in self.schema.fields().iter().zip(batch.columns()) {
            leaves.extend(compute_leaves(field, array)?);
        }
        let writers = &self.open;
        for_each_parallel(self.threads, leaves.len(), |index| {
            let mut writer = writers[index].lock().unwrap_or_else(|p| p.into_inner());
            Ok(writer.write(&leaves[index])?)
        })
    }

    fn close_group(&mut self) -> Result<(), Error> {
        let writers: Vec<Mutex<Option<ArrowColumnWriter>>> = std::mem::take(&mut self.open)
            .into_iter()
            .map(|writer| Mutex::new(Some(writer.into_inner().unwrap_or_else(|p| p.into_inner()))))
            .collect();
        let chunks: Vec<Mutex<Option<ArrowColumnChunk>>> =
            writers.iter().map(|_| Mutex::new(None)).collect();
        for_each_parallel(self.threads, writers.len(), |index| {
            let writer = writers[index]
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take()
                .expect("each column writer closes once");
            *chunks[index].lock().unwrap_or_else(|p| p.into_inner()) = Some(writer.close()?);
            Ok(())
        })?;
        let mut group = self.file.next_row_group()?;
        for chunk in chunks {
            chunk
                .into_inner()
                .unwrap_or_else(|p| p.into_inner())
                .expect("every column closed")
                .append_to_row_group(&mut group)?;
        }
        group.close()?;
        self.groups += 1;
        self.open_rows = 0;
        Ok(())
    }

    pub fn finish(mut self) -> Result<(W, u64), Error> {
        if self.open_rows > 0 {
            self.close_group()?;
        }
        let rows = self.rows;
        Ok((self.file.into_inner()?, rows))
    }
}

/// Writes one table as a sequence of Parquet part files of at most `part_row_groups` row groups each, so the
/// footer metadata a file holds until it is closed stays the same size however large the table is.
///
/// Each part is a [`BoundedParquetWriter`] file: its row groups, writer properties, schema, values and provenance are
/// those of a single-file write; only the file count differs. Parts break on row-group boundaries (a part holds
/// `part_row_groups * ROW_GROUP_ROWS` rows, the last one the rest), so they depend only on the rows written, never on
/// `threads` or on how the caller splits its batches. A part is opened by `open` (given its 1-based index) when its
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
    threads: usize,
    part_rows: usize,
    current: Option<BoundedParquetWriter<W>>,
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
        threads: usize,
        part_row_groups: usize,
        open: O,
        close: C,
    ) -> Self {
        Self {
            open,
            close,
            schema,
            compression,
            threads,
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

    fn part(&mut self) -> Result<&mut BoundedParquetWriter<W>, Error> {
        if self.current.is_none() {
            let sink = (self.open)(self.closed.len() + 1)?;
            self.current = Some(BoundedParquetWriter::new(
                sink,
                self.schema.clone(),
                self.compression,
                self.threads,
            )?);
        }
        Ok(self.current.as_mut().expect("the part was just opened"))
    }

    fn close_part(&mut self) -> Result<(), Error> {
        if let Some(writer) = self.current.take() {
            let (sink, rows) = writer.finish()?;
            self.closed.push((self.close)(sink, rows)?);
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

/// Runs `task(0..count)` on up to `threads` scoped threads, each claiming the next index, and returns the first
/// error. With one thread it runs on the caller's.
fn for_each_parallel(
    threads: usize,
    count: usize,
    task: impl Fn(usize) -> Result<(), Error> + Sync,
) -> Result<(), Error> {
    if threads <= 1 || count <= 1 {
        return (0..count).try_for_each(task);
    }
    let next = AtomicUsize::new(0);
    let failure: Mutex<Option<Error>> = Mutex::new(None);
    thread::scope(|scope| {
        for _ in 0..threads.min(count) {
            scope.spawn(|| {
                loop {
                    let index = next.fetch_add(1, Ordering::Relaxed);
                    if index >= count {
                        return;
                    }
                    if let Err(error) = task(index) {
                        failure
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .get_or_insert(error);
                        next.store(count, Ordering::Relaxed);
                        return;
                    }
                }
            });
        }
    });
    match failure.into_inner().unwrap_or_else(|p| p.into_inner()) {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int64Array, StringArray};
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
        let mut writer =
            ParquetTableWriter::new(Vec::new(), schema(), compression, threads).unwrap();
        for split in splits {
            writer.write(batch(split)).unwrap();
        }
        writer.finish().unwrap().0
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
    fn incremental_writer_preserves_layout_and_metadata() {
        for compression in [
            Compression::None,
            Compression::Snappy,
            Compression::Gzip,
            Compression::Zstd,
        ] {
            let mut writer =
                IncrementalParquetWriter::new(Vec::new(), schema(), compression).unwrap();
            let total = ROW_GROUP_ROWS as i64 + 2120;
            for start in (0..total).step_by(4000) {
                writer
                    .write(&batch(start..(start + 4000).min(total)))
                    .unwrap();
            }
            let (bytes, rows) = writer.finish().unwrap();
            assert_eq!(rows, total as u64);
            let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)).unwrap();
            let groups: Vec<_> = builder
                .metadata()
                .row_groups()
                .iter()
                .map(|group| group.num_rows() as usize)
                .collect();
            assert_eq!(groups, [ROW_GROUP_ROWS, 2120]);
            assert_eq!(
                builder
                    .metadata()
                    .file_metadata()
                    .key_value_metadata()
                    .unwrap()
                    .iter()
                    .find(|entry| entry.key == PARQUET_WRITER_KEY)
                    .unwrap()
                    .value
                    .as_deref(),
                Some(parquet_writer_identity().as_str())
            );
            assert_eq!(
                builder
                    .build()
                    .unwrap()
                    .map(|batch| batch.unwrap().num_rows())
                    .sum::<usize>(),
                total as usize
            );
        }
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

    #[test]
    fn bounded_writer_keeps_the_table_writers_layout_values_and_provenance() {
        let total = (ROW_GROUP_ROWS * 2 + 3_333) as i64;
        for compression in [Compression::Snappy, Compression::Zstd] {
            let expected = write_all(std::iter::once(0..total), compression, 1);
            let (expected_batches, expected_groups) = read_back(expected.clone());
            let expected_rows = concat_batches(&schema(), &expected_batches).unwrap();
            let mut outputs = Vec::new();
            for threads in [1, 3, 8] {
                let mut writer =
                    BoundedParquetWriter::new(Vec::new(), schema(), compression, threads).unwrap();
                for start in (0..total).step_by(6_001) {
                    writer
                        .write(&batch(start..(start + 6_001).min(total)))
                        .unwrap();
                }
                let (bytes, rows) = writer.finish().unwrap();
                assert_eq!(rows, total as u64);
                outputs.push(bytes);
            }
            assert!(
                outputs.windows(2).all(|pair| pair[0] == pair[1]),
                "thread count changed the bytes"
            );
            let (batches, groups) = read_back(outputs.remove(0));
            assert_eq!(groups, expected_groups);
            assert_eq!(groups, [ROW_GROUP_ROWS, ROW_GROUP_ROWS, 3_333]);
            assert_eq!(concat_batches(&schema(), &batches).unwrap(), expected_rows);
        }
    }

    #[test]
    fn bounded_writer_records_the_writer_provenance_and_the_schema() {
        let mut writer =
            BoundedParquetWriter::new(Vec::new(), schema(), Compression::Snappy, 2).unwrap();
        writer.write(&batch(0..10)).unwrap();
        let (bytes, _) = writer.finish().unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)).unwrap();
        assert_eq!(builder.schema().fields(), schema().fields());
        let provenance = builder
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .iter()
            .find(|entry| entry.key == PARQUET_WRITER_KEY)
            .and_then(|entry| entry.value.clone());
        assert_eq!(provenance, Some(parquet_writer_identity()));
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
            threads,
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
