use std::collections::BTreeMap;
use std::fmt::Display;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use arrow::compute::partition;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use benchbox_datagen_writers::{
    Compression, EncoderThreads, Error as WriterError, LAYOUT_HASH_KEY, LAYOUT_SPEC_KEY,
    ParallelParquetWriter, ROW_GROUP_ROWS_KEY, SortingColumn, TextCodec, TextCompression,
    TextEncoder, Written, effective_row_group_rows,
};
use parquet::errors::ParquetError;
use sha2::{Digest, Sha256};

use crate::generate;
use crate::hive::{
    compute_partition_array, format_partition_value, partition_dir_key, project_batch,
    projected_schema_and_indices,
};
use crate::layout::{
    ClusteringSpec, LayoutSpec, NormalizedTableLayout, SortKey, hex, is_generation_order,
    parquet_sorting_columns, validate_layout,
};
use crate::sort::{SortConfig, sort_table_into};
use crate::synthetic;
use crate::{Benchmark, Error, GeneratorOptions, conformed, pipeline, validate_scale_factor};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Format {
    Tbl,
    Parquet,
}

impl Format {
    pub fn name(self) -> &'static str {
        match self {
            Format::Tbl => "tbl",
            Format::Parquet => "parquet",
        }
    }
}

impl FromStr for Format {
    type Err = Error;

    fn from_str(name: &str) -> Result<Self, Error> {
        [Format::Tbl, Format::Parquet]
            .into_iter()
            .find(|format| format.name().eq_ignore_ascii_case(name))
            .ok_or_else(|| Error::UnknownFormat(name.to_owned()))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct OutputRequest {
    pub benchmark: Benchmark,
    pub scale_factor: f64,
    pub format: Format,
    pub compression: Option<Compression>,
    pub compression_level: Option<i32>,
    pub threads: Option<NonZeroUsize>,
    pub parts: i32,
    pub seed: Option<u64>,
    pub options: GeneratorOptions,
    pub output_dir: PathBuf,
    pub layout: LayoutSpec,
    pub digests: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileStats {
    pub table: &'static str,
    pub path: PathBuf,
    pub rows: u64,
    pub bytes: u64,
    pub layout_hash: Option<String>,
    pub row_groups: Option<u64>,
    pub sha256: Option<String>,
}

struct Sink {
    file: BufWriter<File>,
    digest: Option<Sha256>,
}

impl Sink {
    fn close(mut self) -> io::Result<Option<String>> {
        self.file.flush()?;
        Ok(self.digest.map(|digest| hex(digest.finalize())))
    }
}

impl Write for Sink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.file.write(buf)?;
        if let Some(digest) = &mut self.digest {
            digest.update(&buf[..written]);
        }
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

struct Counts {
    rows: u64,
    row_groups: Option<u64>,
}

impl From<u64> for Counts {
    fn from(rows: u64) -> Self {
        Self {
            rows,
            row_groups: None,
        }
    }
}

impl From<Written> for Counts {
    fn from(written: Written) -> Self {
        Self {
            rows: written.rows,
            row_groups: Some(written.row_groups),
        }
    }
}

const MAX_BUFFERED_THREADS: usize = 4;
const MAX_WORKERS: usize = 16;

/// Threads that generate or encode a table's data, and the smaller number whose blocks or row groups
/// may be held in memory at once.
pub(crate) fn thread_counts(threads: Option<NonZeroUsize>) -> (usize, usize) {
    let threads = threads
        .or_else(|| thread::available_parallelism().ok())
        .map_or(1, NonZeroUsize::get);
    (threads.min(MAX_WORKERS), threads.min(MAX_BUFFERED_THREADS))
}

fn io_error(path: &Path, error: impl Display) -> Error {
    Error::Write(format!("{}: {error}", path.display()))
}

fn encode_error(path: &Path, error: impl Display) -> Error {
    Error::Encode(format!("{}: {error}", path.display()))
}

fn writer_error(path: &Path, error: WriterError) -> Error {
    match error {
        WriterError::Io(error) => io_error(path, error),
        WriterError::Parquet(ParquetError::External(source)) => {
            match source.downcast::<io::Error>() {
                Ok(error) => io_error(path, error),
                Err(source) => encode_error(path, source),
            }
        }
        other => encode_error(path, other),
    }
}

fn rows_to_take(available: usize, remaining: u64) -> usize {
    remaining.min(available as u64) as usize
}

fn file_path(
    dir: &Path,
    benchmark: Benchmark,
    table: &str,
    part: Option<i32>,
    format: Format,
    text: Option<TextCompression>,
) -> PathBuf {
    let extension = match format {
        Format::Tbl => generate::delimited_extension(benchmark, table),
        Format::Parquet => format.name(),
    };
    let suffix = text.map_or(String::new(), |text| {
        format!(".{}", text.codec().extension())
    });
    match part {
        None => dir.join(format!("{table}.{extension}{suffix}")),
        Some(part) => dir.join(format!("{table}.{extension}.{part}{suffix}")),
    }
}

fn text_compression(request: &OutputRequest) -> Result<Option<TextCompression>, Error> {
    let level_error = || Error::UnsupportedCompressionLevel {
        format: request.format,
    };
    match (
        request.format,
        request.compression,
        request.compression_level,
    ) {
        (Format::Tbl, None | Some(Compression::None), None) => Ok(None),
        (Format::Tbl, None | Some(Compression::None), Some(_)) => Err(level_error()),
        (Format::Tbl, Some(compression @ (Compression::Gzip | Compression::Zstd)), level) => {
            let codec = if compression == Compression::Gzip {
                TextCodec::Gzip
            } else {
                TextCodec::Zstd
            };
            TextCompression::new(codec, level)
                .map(Some)
                .map_err(|error| match error {
                    WriterError::InvalidCompressionLevel {
                        codec,
                        level,
                        min,
                        max,
                    } => Error::InvalidCompressionLevel {
                        codec,
                        level,
                        min,
                        max,
                    },
                    other => Error::Encode(other.to_string()),
                })
        }
        (Format::Tbl, Some(compression), _) => Err(Error::UnsupportedCompression {
            format: Format::Tbl,
            compression: compression.name(),
        }),
        (Format::Parquet, _, None) => Ok(None),
        (Format::Parquet, _, Some(_)) => Err(level_error()),
    }
}

struct Cancellable<'a, W> {
    inner: W,
    cancel: &'a AtomicBool,
}

impl<W: Write> Write for Cancellable<'_, W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.cancel.load(Ordering::Relaxed) {
            return Err(io::Error::other("cancelled"));
        }
        self.inner.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

pub fn write_benchmark(request: &OutputRequest) -> Result<Vec<FileStats>, Error> {
    write_benchmark_cancellable(request, &AtomicBool::new(false))
}

pub fn write_benchmark_cancellable(
    request: &OutputRequest,
    cancel: &AtomicBool,
) -> Result<Vec<FileStats>, Error> {
    write_with(request, None, None, cancel, None)
}

pub fn write_tables_cancellable(
    request: &OutputRequest,
    tables: &[String],
    cancel: &AtomicBool,
) -> Result<Vec<FileStats>, Error> {
    write_with(request, Some(tables), None, cancel, None)
}

pub fn write_parts_cancellable(
    request: &OutputRequest,
    tables: Option<&[String]>,
    parts: &[i32],
    cancel: &AtomicBool,
) -> Result<Vec<FileStats>, Error> {
    let selection = validated_parts(request.parts, parts)?;
    write_with(request, tables, Some(&selection), cancel, None)
}

fn validated_parts(total: i32, parts: &[i32]) -> Result<Vec<i32>, Error> {
    if total < 1 {
        return Err(Error::InvalidParts(total));
    }
    if total == 1 {
        return Err(Error::PartSelectionNeedsParts(total));
    }
    if parts.is_empty() {
        return Err(Error::EmptyPartSelection);
    }
    let mut selection = parts.to_vec();
    if let Some(&part) = selection.iter().find(|part| !(1..=total).contains(*part)) {
        return Err(Error::InvalidPart { part, parts: total });
    }
    selection.sort_unstable();
    if let Some(pair) = selection.windows(2).find(|pair| pair[0] == pair[1]) {
        return Err(Error::DuplicatePart(pair[0]));
    }
    Ok(selection)
}

fn selected_tables(
    benchmark: Benchmark,
    tables: Option<&[String]>,
) -> Result<Vec<&'static str>, Error> {
    let Some(names) = tables else {
        return Ok(benchmark.tables().to_vec());
    };
    if names.is_empty() {
        return Err(Error::EmptyTableSelection);
    }
    let requested = names
        .iter()
        .map(|name| benchmark.table(name))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(benchmark
        .tables()
        .iter()
        .copied()
        .filter(|table| requested.contains(table))
        .collect())
}

fn write_with(
    request: &OutputRequest,
    tables: Option<&[String]>,
    selection: Option<&[i32]>,
    cancel: &AtomicBool,
    chunk_rows: Option<u64>,
) -> Result<Vec<FileStats>, Error> {
    validate_scale_factor(request.benchmark, &request.options, request.scale_factor)?;
    if request.format == Format::Tbl
        && matches!(request.options, GeneratorOptions::CoffeeshopTime(_))
    {
        return Err(Error::InvalidOption {
            benchmark: "coffeeshop",
            option: "order_time_unit".to_owned(),
            message: "requires Arrow or Parquet output".to_owned(),
        });
    }
    if request.parts < 1 {
        return Err(Error::InvalidParts(request.parts));
    }
    let text = text_compression(request)?;
    let compression = match request.format {
        Format::Tbl => Compression::None,
        Format::Parquet => request.compression.unwrap_or_default(),
    };
    let tables = selected_tables(request.benchmark, tables)?;
    let seed = request.benchmark.resolve_seed(request.seed)?;
    let layouts = validate_layout(
        request.benchmark,
        request.format,
        &request.options,
        &request.layout,
    )?;
    if selection.is_some() && !layouts.is_empty() {
        return Err(Error::InvalidLayout(
            "organized layout cannot be combined with part selection; independent parts cannot guarantee global order".to_owned(),
        ));
    }
    for (name, spec) in &request.layout.tables {
        let unsupported_parquet = spec.parquet.has_unimplemented_options();
        let unsupported_partition = !spec.hive_partitioning && !spec.partition_by.is_empty();
        if unsupported_partition || unsupported_parquet {
            return Err(Error::InvalidLayout(format!(
                "only sorting, clustering, hive_partitioning, and parquet.row_group_rows are supported when writing table {name:?}"
            )));
        }
        if spec.clustering.is_some() && request.format != Format::Parquet {
            return Err(Error::InvalidLayout(format!(
                "clustering for table {name:?} requires format=\"parquet\", got {}",
                request.format.name()
            )));
        }
    }
    let (workers, buffered) = thread_counts(request.threads);
    fs::create_dir_all(&request.output_dir).map_err(|e| io_error(&request.output_dir, e))?;
    let job = TableJob {
        benchmark: request.benchmark,
        seed,
        options: &request.options,
        scale_factor: request.scale_factor,
        format: request.format,
        compression,
        text,
        layouts: &layouts,
        workers,
        buffered,
        chunk_rows,
        cancel,
        dir: &request.output_dir,
        created: Mutex::new(Vec::new()),
        digests: request.digests,
    };
    let mut stats = Vec::new();
    let outcome = (|| {
        for table in tables {
            let split = request.parts > 1
                && generate::splittable(request.benchmark, table, request.scale_factor);
            if let Some(layout) = layouts.get(table).filter(|layout| layout.hive_partitioning) {
                job.write_hive_partitioned(table, request.parts, layout, &mut stats)?;
                continue;
            }
            let effective_sort = layouts
                .get(table)
                .map(NormalizedTableLayout::effective_sort)
                .unwrap_or_default();
            let clustering = layouts
                .get(table)
                .and_then(|layout| layout.clustering.as_ref());
            let row_group_rows = layouts.get(table).and_then(|layout| layout.row_group_rows);
            let needs_sort = clustering.is_some()
                || (!effective_sort.is_empty()
                    && !is_generation_order(request.benchmark, table, &effective_sort));
            if needs_sort || (row_group_rows.is_some() && request.format == Format::Parquet) {
                let output_parts = if split { request.parts } else { 1 };
                job.write_sorted(
                    table,
                    output_parts,
                    &effective_sort,
                    clustering,
                    row_group_rows,
                    &mut stats,
                )?;
            } else if split
                && selection.is_none()
                && job.format == Format::Tbl
                && job.text.is_none()
                && let Benchmark::Synthetic(id) = job.benchmark
                && id.generator().bounded_output(table)
            {
                job.write_text_blocks(table, id.generator(), request.parts, &mut stats)?;
            } else if split {
                let all: Vec<i32>;
                let wanted = match selection {
                    Some(selection) => selection,
                    None => {
                        all = (1..=request.parts).collect();
                        &all
                    }
                };
                job.write_parts(table, request.parts, wanted, &mut stats)?;
            } else if selection.is_none_or(|selection| selection.contains(&1)) {
                stats.push(job.write_single(table)?);
            }
        }
        Ok(())
    })();
    match outcome {
        Ok(()) => Ok(stats),
        Err(error) => {
            let created = job.created.into_inner().unwrap_or_else(|e| e.into_inner());
            for path in created {
                let _ = fs::remove_file(&path);
                for parent in path.ancestors().skip(1) {
                    if parent == request.output_dir || fs::remove_dir(parent).is_err() {
                        break;
                    }
                }
            }
            Err(if cancel.load(Ordering::Relaxed) {
                Error::Cancelled
            } else {
                error
            })
        }
    }
}

enum PartSink<'a> {
    Parquet(Box<ParallelParquetWriter<Sink>>),
    Tbl(Box<Cancellable<'a, TextEncoder<Sink>>>),
}

/// Opens, writes and closes the files that the sorted rows of one table are split into.
struct PartFiles<'a> {
    job: &'a TableJob<'a>,
    table: &'static str,
    schema: SchemaRef,
    sorting: Option<Vec<SortingColumn>>,
    row_group_rows: Option<usize>,
    encoders: Option<Arc<EncoderThreads>>,
    text_format: synthetic::delimited::TextFormat,
}

impl<'a> PartFiles<'a> {
    fn new(
        job: &'a TableJob<'a>,
        table: &'static str,
        schema: SchemaRef,
        sorting: Option<Vec<SortingColumn>>,
        row_group_rows: Option<usize>,
    ) -> Result<Self, Error> {
        if job.format == Format::Tbl {
            synthetic::delimited::check(&schema).map_err(|e| io_error(job.dir, e))?;
        }
        Ok(Self {
            job,
            table,
            schema,
            sorting,
            row_group_rows,
            encoders: job.encoders(table)?,
            text_format: generate::text_format(job.benchmark, table),
        })
    }

    fn open(&self, path: &Path, file: Sink, header: bool) -> Result<PartSink<'a>, Error> {
        Ok(match self.job.format {
            Format::Parquet => PartSink::Parquet(Box::new(
                self.job
                    .parquet_writer(
                        self.table,
                        file,
                        self.schema.clone(),
                        self.sorting.clone(),
                        self.row_group_rows,
                        self.encoders.as_ref(),
                    )
                    .map_err(|e| writer_error(path, e))?,
            )),
            Format::Tbl => {
                let mut sink = Cancellable {
                    inner: TextEncoder::new(file, self.job.text).map_err(|e| io_error(path, e))?,
                    cancel: self.job.cancel,
                };
                if header && self.text_format.header {
                    let mut line = Vec::new();
                    synthetic::delimited::encode_header(&self.schema, &self.text_format, &mut line);
                    sink.write_all(&line).map_err(|e| io_error(path, e))?;
                }
                PartSink::Tbl(Box::new(sink))
            }
        })
    }

    fn write(
        &self,
        path: &Path,
        sink: &mut PartSink<'a>,
        batch: &RecordBatch,
        buf: &mut Vec<u8>,
    ) -> Result<(), Error> {
        match sink {
            PartSink::Parquet(writer) => writer.write(batch).map_err(|e| writer_error(path, e)),
            PartSink::Tbl(out) => {
                buf.clear();
                synthetic::delimited::encode(batch, &self.text_format, buf)
                    .map_err(|e| io_error(path, e))?;
                out.write_all(buf).map_err(|e| io_error(path, e))
            }
        }
    }

    fn close(&self, path: PathBuf, sink: PartSink<'a>, rows: u64) -> Result<FileStats, Error> {
        match sink {
            PartSink::Parquet(writer) => {
                let (out, written) = writer
                    .finish_counted()
                    .map_err(|e| writer_error(&path, e))?;
                self.job.stats(self.table, path, written, out)
            }
            PartSink::Tbl(sink) => {
                let out = sink.inner.finish().map_err(|e| io_error(&path, e))?;
                self.job.stats(self.table, path, rows, out)
            }
        }
    }
}

struct TableJob<'a> {
    benchmark: Benchmark,
    seed: u64,
    options: &'a GeneratorOptions,
    scale_factor: f64,
    format: Format,
    compression: Compression,
    text: Option<TextCompression>,
    layouts: &'a BTreeMap<&'static str, NormalizedTableLayout>,
    workers: usize,
    buffered: usize,
    chunk_rows: Option<u64>,
    cancel: &'a AtomicBool,
    dir: &'a Path,
    created: Mutex<Vec<PathBuf>>,
    digests: bool,
}

impl TableJob<'_> {
    fn bounded(&self, table: &str) -> bool {
        matches!(self.benchmark, Benchmark::Synthetic(id) if id.generator().bounded_output(table))
    }

    fn incremental(&self, table: &str) -> bool {
        match self.benchmark {
            Benchmark::Synthetic(id) => {
                let generator = id.generator();
                generator.bounded_output(table) && !generator.row_group_parquet(table)
            }
            _ => false,
        }
    }

    fn create_new(&self, path: &Path) -> Result<Sink, Error> {
        self.sink(path, File::create_new(path))
    }

    fn create(&self, path: &Path) -> Result<Sink, Error> {
        self.sink(path, File::create(path))
    }

    fn sink(&self, path: &Path, file: io::Result<File>) -> Result<Sink, Error> {
        let file = file.map_err(|e| io_error(path, e))?;
        self.created
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(path.to_path_buf());
        Ok(Sink {
            file: BufWriter::new(file),
            digest: self.digests.then(Sha256::new),
        })
    }

    fn write_text_blocks(
        &self,
        table: &'static str,
        generator: &dyn synthetic::Generator,
        parts: i32,
        stats: &mut Vec<FileStats>,
    ) -> Result<(), Error> {
        let source = generator.open(table, self.scale_factor, self.seed, self.options);
        let rows = source.rows();
        let block_rows = source.block_rows();
        let format = generator.text_format(table);
        let schema = source.schema();
        synthetic::delimited::check(&schema).map_err(|e| io_error(self.dir, e))?;
        let open = |part| {
            let path = file_path(
                self.dir,
                self.benchmark,
                table,
                Some(part),
                Format::Tbl,
                None,
            );
            let file = self.create(&path)?;
            Ok::<_, Error>((path, file))
        };
        let (mut path, mut file) = open(1)?;
        if format.header {
            let mut header = Vec::new();
            synthetic::delimited::encode_header(&schema, &format, &mut header);
            file.write_all(&header).map_err(|e| io_error(&path, e))?;
        }
        let mut part = 1;
        let mut part_start = 0;
        let window_with_file_rollover = self.buffered + 1;
        pipeline::ordered(
            rows.div_ceil(block_rows),
            self.buffered,
            window_with_file_rollover,
            self.cancel,
            Error::worker_failure,
            |index| {
                if !source.warm(index, self.cancel) {
                    return Err(Error::Cancelled);
                }
                synthetic::delimited::encode_part_block(
                    &source.block(index),
                    &format,
                    index * block_rows,
                    rows,
                    parts,
                )
                .map_err(|e| io_error(self.dir, e))
            },
            |block| {
                let bytes = block.bytes;
                let mut offset = 0;
                for (stop, boundary) in block.cuts {
                    file.write_all(&bytes[offset..stop])
                        .map_err(|e| io_error(&path, e))?;
                    part += 1;
                    let (next_path, next_file) = open(part)?;
                    stats.push(self.stats(
                        table,
                        std::mem::replace(&mut path, next_path),
                        boundary - part_start,
                        std::mem::replace(&mut file, next_file),
                    )?);
                    offset = stop;
                    part_start = boundary;
                }
                file.write_all(&bytes[offset..])
                    .map_err(|e| io_error(&path, e))
            },
        )?;
        stats.push(self.stats(table, path, rows - part_start, file)?);
        while part < parts {
            part += 1;
            let (path, file) = open(part)?;
            stats.push(self.stats(table, path, 0_u64, file)?);
        }
        Ok(())
    }

    fn write_parts(
        &self,
        table: &'static str,
        parts: i32,
        wanted: &[i32],
        stats: &mut Vec<FileStats>,
    ) -> Result<(), Error> {
        let workers = if self.bounded(table) {
            if self.format == Format::Tbl {
                self.buffered
            } else {
                1
            }
        } else {
            self.workers
        };
        let encoders = self.encoders(table)?;
        pipeline::ordered(
            wanted.len() as u64,
            workers,
            workers,
            self.cancel,
            Error::worker_failure,
            |index| {
                let part = wanted[index as usize];
                let path = file_path(
                    self.dir,
                    self.benchmark,
                    table,
                    Some(part),
                    self.format,
                    self.text,
                );
                let (counts, sink) =
                    self.stream_file(table, part, parts, &path, encoders.as_ref())?;
                self.stats(table, path, counts, sink)
            },
            |file: FileStats| {
                stats.push(file);
                Ok(())
            },
        )
    }

    fn layout_metadata(
        &self,
        table: &str,
        schema: &arrow::datatypes::SchemaRef,
    ) -> Vec<(String, String)> {
        match self.layouts.get(table) {
            Some(layout) => vec![
                (LAYOUT_SPEC_KEY.to_owned(), layout.spec_json.clone()),
                (LAYOUT_HASH_KEY.to_owned(), layout.hash.clone()),
                (
                    ROW_GROUP_ROWS_KEY.to_owned(),
                    effective_row_group_rows(schema, layout.row_group_rows).to_string(),
                ),
            ],
            None => Vec::new(),
        }
    }

    fn sorting_columns(
        &self,
        table: &str,
        schema: &arrow::datatypes::SchemaRef,
    ) -> Option<Vec<SortingColumn>> {
        self.layouts
            .get(table)
            .and_then(|layout| parquet_sorting_columns(schema, &layout.effective_sort()))
    }

    fn encoders(&self, table: &str) -> Result<Option<Arc<EncoderThreads>>, Error> {
        (self.format == Format::Parquet)
            .then(|| {
                let threads = if self.incremental(table) {
                    self.buffered
                } else {
                    self.workers
                };
                EncoderThreads::new(threads)
            })
            .transpose()
            .map_err(|e| Error::Write(format!("could not start Parquet encoders: {e}")))
    }

    fn parquet_writer(
        &self,
        table: &str,
        file: Sink,
        schema: SchemaRef,
        sorting: Option<Vec<SortingColumn>>,
        row_group_rows: Option<usize>,
        encoders: Option<&Arc<EncoderThreads>>,
    ) -> Result<ParallelParquetWriter<Sink>, WriterError> {
        let extra_metadata = self.layout_metadata(table, &schema);
        ParallelParquetWriter::new(
            file,
            schema,
            self.compression,
            &extra_metadata,
            sorting,
            row_group_rows,
            encoders.expect("Parquet output has encoders").clone(),
        )
    }

    fn write_sorted(
        &self,
        table: &'static str,
        parts: i32,
        sort_keys: &[SortKey],
        clustering: Option<&ClusteringSpec>,
        row_group_rows: Option<usize>,
        stats: &mut Vec<FileStats>,
    ) -> Result<(), Error> {
        let schema = generate::schema(self.benchmark, table, self.options);
        let slices = generate::plan(
            self.benchmark,
            table,
            self.scale_factor,
            self.chunk_rows,
            self.seed,
            self.options,
        );
        let (workers, window) = if self.bounded(table) {
            (self.buffered, self.buffered)
        } else {
            (self.workers, self.buffered * 2)
        };
        let config = SortConfig {
            benchmark: self.benchmark,
            table,
            scale_factor: self.scale_factor,
            options: self.options,
            slices: &slices,
            partition_keys: &[],
            partitions: crate::sort::Partitions::Stream,
            sort_keys,
            clustering,
            spill_parent: self.dir,
            workers,
            window,
            sort_workers: self.workers,
            cancel: self.cancel,
        };
        let sorting = self.sorting_columns(table, &schema);
        let files = PartFiles::new(self, table, schema, sorting, row_group_rows)?;
        let mut current_part = 1i32;
        let mut current_end = 0u64;
        let mut emitted_global = 0u64;
        let mut active: Option<(PathBuf, PartSink<'_>, u64)> = None;
        let mut buf = Vec::new();
        let open_part = |part: i32| -> Result<(PathBuf, PartSink<'_>), Error> {
            let path = file_path(
                self.dir,
                self.benchmark,
                table,
                (parts > 1).then_some(part),
                self.format,
                self.text,
            );
            let sink = files.open(&path, self.create(&path)?, part == 1)?;
            Ok((path, sink))
        };

        sort_table_into(&config, |total_rows, batch| {
            let mut offset = 0usize;
            while offset < batch.num_rows() {
                if active.is_none() {
                    let (_start, end) = synthetic::part_rows(total_rows, current_part, parts);
                    current_end = end;
                    let (path, sink) = open_part(current_part)?;
                    active = Some((path, sink, 0));
                }
                let take_rows = rows_to_take(
                    batch.num_rows() - offset,
                    current_end.saturating_sub(emitted_global),
                );
                if take_rows == 0 {
                    let (path, sink, rows) = active.take().expect("active part is open");
                    stats.push(files.close(path, sink, rows)?);
                    current_part += 1;
                    continue;
                }
                let piece = if offset == 0 && take_rows == batch.num_rows() {
                    batch.clone()
                } else {
                    batch.slice(offset, take_rows)
                };
                let (path, sink, rows) = active.as_mut().expect("active part is open");
                files.write(path, sink, &piece, &mut buf)?;
                *rows += take_rows as u64;
                emitted_global += take_rows as u64;
                offset += take_rows;
                if emitted_global == current_end {
                    let (path, sink, rows) = active.take().expect("active part is open");
                    stats.push(files.close(path, sink, rows)?);
                    current_part += 1;
                }
            }
            Ok(())
        })?;

        if let Some((path, sink, rows)) = active.take() {
            stats.push(files.close(path, sink, rows)?);
            current_part += 1;
        }
        while current_part <= parts {
            let (path, sink) = open_part(current_part)?;
            stats.push(files.close(path, sink, 0)?);
            current_part += 1;
        }
        Ok(())
    }

    fn write_hive_partitioned(
        &self,
        table: &'static str,
        parts: i32,
        layout: &NormalizedTableLayout,
        stats: &mut Vec<FileStats>,
    ) -> Result<(), Error> {
        let schema = generate::schema(self.benchmark, table, self.options);
        let (projected_schema, projected_indices) = projected_schema_and_indices(
            &schema,
            &layout.partition_by,
            layout.drop_partition_columns,
        );
        let slices = generate::plan(
            self.benchmark,
            table,
            self.scale_factor,
            self.chunk_rows,
            self.seed,
            self.options,
        );
        let (workers, window) = if self.bounded(table) {
            (self.buffered, self.buffered)
        } else {
            (self.workers, self.buffered * 2)
        };
        let config = SortConfig {
            benchmark: self.benchmark,
            table,
            scale_factor: self.scale_factor,
            options: self.options,
            slices: &slices,
            partition_keys: &layout.partition_by,
            partitions: crate::sort::Partitions::Hive,
            sort_keys: &layout.sort,
            clustering: layout.clustering.as_ref(),
            spill_parent: self.dir,
            workers,
            window,
            sort_workers: self.workers,
            cancel: self.cancel,
        };
        let sorting = parquet_sorting_columns(&projected_schema, &layout.sort);
        let files = PartFiles::new(
            self,
            table,
            projected_schema.clone(),
            sorting,
            layout.row_group_rows,
        )?;
        let dir_keys: Vec<String> = layout.partition_by.iter().map(partition_dir_key).collect();
        let extension = match self.format {
            Format::Tbl => generate::delimited_extension(self.benchmark, table),
            Format::Parquet => self.format.name(),
        };
        let suffix = self.text.map_or(String::new(), |text| {
            format!(".{}", text.codec().extension())
        });
        let table_root = self.dir.join(table);

        let open_partition_file =
            |segments: &[String], file_idx: usize| -> Result<(PathBuf, PartSink<'_>), Error> {
                let mut dir = table_root.clone();
                for seg in segments {
                    dir.push(seg);
                }
                fs::create_dir_all(&dir).map_err(|e| io_error(&dir, e))?;
                let path = dir.join(format!("part-{file_idx:05}.{extension}{suffix}"));
                let sink = files.open(&path, self.create_new(&path)?, true)?;
                Ok((path, sink))
            };

        let mut current_segments: Option<Vec<String>> = None;
        let mut next_part_by_dir: BTreeMap<Vec<String>, usize> = BTreeMap::new();
        let mut part_in_dir = 0usize;
        let mut active: Option<(PathBuf, PartSink<'_>, u64)> = None;
        let mut buf = Vec::new();

        let total_rows = sort_table_into(&config, |total_rows, batch| {
            let target_rows = if parts > 1 {
                total_rows.div_ceil(parts as u64).max(1)
            } else {
                u64::MAX
            };
            let part_arrays = layout
                .partition_by
                .iter()
                .map(|key| compute_partition_array(&batch, key, true))
                .collect::<Result<Vec<_>, _>>()?;
            let projected = project_batch(&batch, &projected_schema, &projected_indices)?;
            let segments_at = |row: usize| {
                dir_keys
                    .iter()
                    .zip(&part_arrays)
                    .map(|(key_name, arr)| {
                        Ok(format!("{key_name}={}", format_partition_value(arr, row)?))
                    })
                    .collect::<Result<Vec<_>, Error>>()
            };
            let mut runs: Vec<(Vec<String>, std::ops::Range<usize>)> = Vec::new();
            for run in partition(&part_arrays)
                .map_err(|e| Error::Encode(format!("failed to divide partitions: {e}")))?
                .ranges()
            {
                let segments = segments_at(run.start)?;
                match runs.last_mut() {
                    Some((last, rows)) if *last == segments => rows.end = run.end,
                    _ => runs.push((segments, run)),
                }
            }
            for (segments, run) in runs {
                if current_segments.as_ref() != Some(&segments) {
                    if let Some((path, sink, written)) = active.take() {
                        stats.push(files.close(path, sink, written)?);
                    }
                    if let Some(prev) = current_segments.take() {
                        next_part_by_dir.insert(prev, part_in_dir + 1);
                    }
                    part_in_dir = if let Some(next) = next_part_by_dir.get(&segments) {
                        *next
                    } else {
                        layout.check_partitions(next_part_by_dir.len() + 1)?;
                        0
                    };
                    current_segments = Some(segments);
                }
                let mut offset = run.start;
                while offset < run.end {
                    if active.is_none() {
                        let segs = current_segments.as_ref().expect("segments set");
                        let (path, sink) = open_partition_file(segs, part_in_dir)?;
                        active = Some((path, sink, 0));
                    }
                    let remaining = {
                        let (_, _, written) = active.as_ref().expect("active file");
                        target_rows.saturating_sub(*written)
                    };
                    if remaining == 0 {
                        let (path, sink, written) = active.take().expect("active file");
                        stats.push(files.close(path, sink, written)?);
                        part_in_dir += 1;
                        continue;
                    }
                    let take_rows = rows_to_take(run.end - offset, remaining);
                    let piece = projected.slice(offset, take_rows);
                    let (path, sink, written) = active.as_mut().expect("active file");
                    files.write(path, sink, &piece, &mut buf)?;
                    *written += take_rows as u64;
                    offset += take_rows;
                    if *written == target_rows {
                        let (path, sink, written) = active.take().expect("active file");
                        stats.push(files.close(path, sink, written)?);
                        part_in_dir += 1;
                    }
                }
            }
            Ok(())
        })?;

        if let Some((path, sink, written)) = active.take() {
            stats.push(files.close(path, sink, written)?);
        }
        if total_rows == 0 {
            fs::create_dir_all(&table_root).map_err(|e| io_error(&table_root, e))?;
        }
        Ok(())
    }

    fn stats(
        &self,
        table: &'static str,
        path: PathBuf,
        counts: impl Into<Counts>,
        sink: Sink,
    ) -> Result<FileStats, Error> {
        let Counts { rows, row_groups } = counts.into();
        let sha256 = sink.close().map_err(|e| io_error(&path, e))?;
        let bytes = fs::metadata(&path).map_err(|e| io_error(&path, e))?.len();
        let layout_hash = self.layouts.get(table).map(|layout| layout.hash.clone());
        Ok(FileStats {
            table,
            path,
            rows,
            bytes,
            layout_hash,
            row_groups,
            sha256,
        })
    }

    fn stream_file(
        &self,
        table: &str,
        part: i32,
        parts: i32,
        path: &Path,
        encoders: Option<&Arc<EncoderThreads>>,
    ) -> Result<(Counts, Sink), Error> {
        if self.cancel.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }
        let file = self.create(path)?;
        let slice = generate::part_slice(
            self.benchmark,
            table,
            self.scale_factor,
            part,
            parts,
            self.seed,
            self.options,
        );
        generate::warm(&slice, self.cancel)?;
        match self.format {
            Format::Tbl => {
                let mut sink = Cancellable {
                    inner: TextEncoder::new(file, self.text).map_err(|e| io_error(path, e))?,
                    cancel: self.cancel,
                };
                let rows = generate::write_delimited(
                    self.benchmark,
                    table,
                    self.scale_factor,
                    &slice,
                    &mut sink,
                )
                .map_err(|e| io_error(path, e))?;
                let sink = sink.inner.finish().map_err(|e| io_error(path, e))?;
                Ok((rows.into(), sink))
            }
            Format::Parquet => {
                let reader = conformed(
                    self.benchmark,
                    table,
                    self.scale_factor,
                    self.options,
                    &slice,
                );
                let schema = reader.schema_ref();
                let sorting = self.sorting_columns(table, &schema);
                let mut writer = self
                    .parquet_writer(table, file, schema, sorting, None, encoders)
                    .map_err(|e| writer_error(path, e))?;
                if self.incremental(table) {
                    writer = writer.in_flight_bytes(32 << 20);
                } else {
                    writer = writer.whole_row_groups(0);
                }
                for batch in reader {
                    if self.cancel.load(Ordering::Relaxed) {
                        return Err(Error::Cancelled);
                    }
                    writer
                        .write(&batch.map_err(|e| encode_error(path, e))?)
                        .map_err(|e| writer_error(path, e))?;
                }
                let (sink, written) = writer.finish_counted().map_err(|e| writer_error(path, e))?;
                Ok((written.into(), sink))
            }
        }
    }

    fn write_single(&self, table: &'static str) -> Result<FileStats, Error> {
        let path = file_path(
            self.dir,
            self.benchmark,
            table,
            None,
            self.format,
            self.text,
        );
        let slices = generate::plan(
            self.benchmark,
            table,
            self.scale_factor,
            self.chunk_rows,
            self.seed,
            self.options,
        );
        let file = self.create(&path)?;
        let (counts, sink): (Counts, Sink) = match self.format {
            Format::Tbl => {
                let (workers, window) = if self.bounded(table) {
                    (self.buffered, self.buffered)
                } else {
                    (self.workers, self.buffered * 2)
                };
                let mut file = file;
                let mut rows = 0;
                let mut wrote_member = false;
                pipeline::ordered(
                    slices.count(),
                    workers,
                    window,
                    self.cancel,
                    Error::worker_failure,
                    |index| {
                        let mut bytes = Vec::new();
                        let rows = generate::encode_delimited_into(
                            self.benchmark,
                            table,
                            self.scale_factor,
                            &slices.at(index),
                            &mut bytes,
                        )
                        .map_err(|e| io_error(&path, e))?;
                        let member = match self.text {
                            Some(text) if !bytes.is_empty() => text
                                .compress_member(&bytes)
                                .map_err(|e| io_error(&path, e))?,
                            _ => bytes,
                        };
                        Ok((member, rows))
                    },
                    |(member, count): (Vec<u8>, u64)| {
                        rows += count;
                        wrote_member |= !member.is_empty();
                        file.write_all(&member).map_err(|e| io_error(&path, e))
                    },
                )?;
                if let (Some(text), false) = (self.text, wrote_member) {
                    let empty = text.compress_member(&[]).map_err(|e| io_error(&path, e))?;
                    file.write_all(&empty).map_err(|e| io_error(&path, e))?;
                }
                (rows.into(), file)
            }
            Format::Parquet => {
                let incremental = self.incremental(table);
                let (workers, window) = if incremental {
                    let blocks = self.buffered.min(2);
                    (blocks, blocks)
                } else if self.bounded(table) {
                    (1, 2)
                } else {
                    (self.workers, self.buffered * 2)
                };
                let schema = generate::schema(self.benchmark, table, self.options);
                let sorting = self.sorting_columns(table, &schema);
                let encoders = self.encoders(table)?;
                let mut writer = self
                    .parquet_writer(table, file, schema, sorting, None, encoders.as_ref())
                    .map_err(|e| writer_error(&path, e))?;
                if incremental {
                    writer = writer.in_flight_bytes(32 << 20);
                    generate::warm(&slices.at(0), self.cancel)?;
                } else {
                    let waiting = if self.bounded(table) {
                        0
                    } else {
                        self.buffered
                    };
                    writer = writer.whole_row_groups(waiting);
                }
                pipeline::ordered(
                    slices.count(),
                    workers,
                    window,
                    self.cancel,
                    Error::worker_failure,
                    |index| {
                        conformed(
                            self.benchmark,
                            table,
                            self.scale_factor,
                            self.options,
                            &slices.at(index),
                        )
                        .collect::<Result<Vec<RecordBatch>, _>>()
                        .map_err(|e| encode_error(&path, e))
                    },
                    |batches: Vec<RecordBatch>| {
                        for batch in batches {
                            writer.write(&batch).map_err(|e| writer_error(&path, e))?;
                        }
                        Ok(())
                    },
                )?;
                let (sink, written) = writer
                    .finish_counted()
                    .map_err(|e| writer_error(&path, e))?;
                (written.into(), sink)
            }
        };
        self.stats(table, path, counts, sink)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::num::NonZeroUsize;

    use arrow::datatypes::DataType;
    use benchbox_datagen_writers::{PARQUET_WRITER_KEY, ROW_GROUP_ROWS, parquet_writer_identity};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;
    use crate::{row_counts, table_schema};

    fn request(
        dir: &Path,
        format: Format,
        threads: usize,
        parts: i32,
        scale_factor: f64,
    ) -> OutputRequest {
        OutputRequest {
            benchmark: Benchmark::Tpch,
            scale_factor,
            format,
            compression: None,
            compression_level: None,
            threads: NonZeroUsize::new(threads),
            parts,
            seed: None,
            options: GeneratorOptions::default(),
            output_dir: dir.to_path_buf(),
            layout: Default::default(),
            digests: false,
        }
    }

    fn written(request: &OutputRequest) -> Vec<(FileStats, Vec<u8>)> {
        write_benchmark(request)
            .unwrap()
            .into_iter()
            .map(|stats| {
                let bytes = fs::read(&stats.path).unwrap();
                (stats, bytes)
            })
            .collect()
    }

    fn hashes(files: &[(FileStats, Vec<u8>)]) -> Vec<(String, &Vec<u8>)> {
        files
            .iter()
            .map(|(stats, bytes)| {
                (
                    stats.path.file_name().unwrap().to_string_lossy().into(),
                    bytes,
                )
            })
            .collect()
    }

    #[test]
    fn delimited_files_are_identical_for_any_thread_count() {
        let (one, four) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let single = written(&request(one.path(), Format::Tbl, 1, 1, 0.01));
        let many = written(&request(four.path(), Format::Tbl, 4, 1, 0.01));
        assert_eq!(hashes(&single), hashes(&many));
        let counts = row_counts(Benchmark::Tpch, 0.01, &GeneratorOptions::Default).unwrap();
        for ((stats, bytes), (table, rows)) in single.iter().zip(counts) {
            assert_eq!(stats.table, table);
            assert_eq!(stats.rows, rows, "{table}");
            assert_eq!(stats.bytes as usize, bytes.len(), "{table}");
            assert_eq!(
                bytes.iter().filter(|byte| **byte == b'\n').count() as u64,
                rows
            );
            assert!(!bytes.windows(2).any(|pair| pair == b"|\n"), "{table}");
        }
    }

    #[test]
    fn bounded_text_matches_independent_parts_across_block_boundaries() {
        let whole = tempfile::tempdir().unwrap();
        let selected = tempfile::tempdir().unwrap();
        for (name, scale, parts) in [("h2odb", 0.007, 3), ("vector_search", 0.0001, 111)] {
            let mut job = request(whole.path(), Format::Tbl, 4, parts, scale);
            job.benchmark = name.parse().unwrap();
            job.digests = true;
            let files = write_benchmark(&job).unwrap();
            job.output_dir = selected.path().to_path_buf();
            job.threads = NonZeroUsize::new(1);
            let wanted: Vec<_> = (1..=parts).collect();
            let expected =
                write_parts_cancellable(&job, None, &wanted, &AtomicBool::new(false)).unwrap();
            assert_eq!(files.len(), expected.len());
            for (file, reference) in files.iter().zip(expected) {
                assert_eq!(file.path.file_name(), reference.path.file_name());
                assert_eq!(file.rows, reference.rows);
                assert_eq!(file.sha256, reference.sha256);
            }
        }
    }

    #[test]
    fn delimited_parts_concatenate_to_the_single_file() {
        let (whole, split) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        written(&request(whole.path(), Format::Tbl, 2, 1, 0.01));
        let stats = write_benchmark(&request(split.path(), Format::Tbl, 3, 4, 0.01)).unwrap();
        for table in Benchmark::Tpch.tables() {
            let expected = fs::read(whole.path().join(format!("{table}.tbl"))).unwrap();
            let files: Vec<_> = stats.iter().filter(|stats| stats.table == *table).collect();
            let mut joined = Vec::new();
            for file in &files {
                joined.extend(fs::read(&file.path).unwrap());
            }
            assert_eq!(joined, expected, "{table}");
            let single = matches!(*table, "nation" | "region");
            assert_eq!(files.len(), if single { 1 } else { 4 }, "{table}");
        }
    }

    #[test]
    fn parquet_bytes_do_not_depend_on_threads() {
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let runs: Vec<_> = [1, 4, 9]
            .into_iter()
            .zip(&dirs)
            .map(|(threads, dir)| written(&request(dir.path(), Format::Parquet, threads, 1, 0.1)))
            .collect();
        assert_eq!(hashes(&runs[0]), hashes(&runs[1]));
        assert_eq!(hashes(&runs[0]), hashes(&runs[2]));
    }

    #[test]
    fn parquet_files_carry_benchbox_types_row_groups_and_writer_identity() {
        let dir = tempfile::tempdir().unwrap();
        let files = write_benchmark(&request(dir.path(), Format::Parquet, 2, 1, 0.1)).unwrap();
        assert_eq!(files.len(), 8);
        let counts = row_counts(Benchmark::Tpch, 0.1, &GeneratorOptions::Default).unwrap();
        for (file, (table, rows)) in files.iter().zip(counts) {
            assert_eq!(file.rows, rows, "{table}");
            let builder =
                ParquetRecordBatchReaderBuilder::try_new(File::open(&file.path).unwrap()).unwrap();
            assert_eq!(
                builder.schema().fields(),
                table_schema(Benchmark::Tpch, table, &GeneratorOptions::Default)
                    .unwrap()
                    .fields(),
                "{table}"
            );
            assert!(
                !builder
                    .schema()
                    .fields()
                    .iter()
                    .any(|field| matches!(field.data_type(), DataType::Utf8View | DataType::Int32))
            );
            let metadata = builder.metadata();
            let identity = metadata
                .file_metadata()
                .key_value_metadata()
                .unwrap()
                .iter()
                .find(|entry| entry.key == PARQUET_WRITER_KEY)
                .and_then(|entry| entry.value.clone());
            assert_eq!(identity, Some(parquet_writer_identity()));
            let groups: Vec<usize> = metadata
                .row_groups()
                .iter()
                .map(|group| group.num_rows() as usize)
                .collect();
            assert!(
                groups
                    .iter()
                    .rev()
                    .skip(1)
                    .all(|rows| *rows == ROW_GROUP_ROWS)
            );
            assert_eq!(groups.iter().sum::<usize>() as u64, rows);
            assert_eq!(file.bytes, fs::metadata(&file.path).unwrap().len());
        }
        let lineitem = files.iter().find(|file| file.table == "lineitem").unwrap();
        let groups = ParquetRecordBatchReaderBuilder::try_new(File::open(&lineitem.path).unwrap())
            .unwrap()
            .metadata()
            .num_row_groups();
        assert_eq!(groups as u64, lineitem.rows.div_ceil(ROW_GROUP_ROWS as u64));
    }

    #[test]
    fn parquet_parts_write_one_file_per_part() {
        let dir = tempfile::tempdir().unwrap();
        let files = write_benchmark(&request(dir.path(), Format::Parquet, 3, 3, 0.01)).unwrap();
        let counts = row_counts(Benchmark::Tpch, 0.01, &GeneratorOptions::Default).unwrap();
        for (table, rows) in counts {
            let parts: Vec<_> = files.iter().filter(|file| file.table == table).collect();
            let single = matches!(table, "nation" | "region");
            assert_eq!(parts.len(), if single { 1 } else { 3 }, "{table}");
            assert_eq!(parts.iter().map(|file| file.rows).sum::<u64>(), rows);
        }
        assert!(dir.path().join("lineitem.parquet.2").exists());
    }

    #[test]
    fn unsupported_requests_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let mut bad = request(dir.path(), Format::Tbl, 1, 1, 0.01);
        bad.compression = Some(Compression::Snappy);
        assert!(matches!(
            write_benchmark(&bad),
            Err(Error::UnsupportedCompression { .. })
        ));
        assert_eq!(
            write_benchmark(&request(dir.path(), Format::Tbl, 1, 0, 0.01)).err(),
            Some(Error::InvalidParts(0))
        );
        assert_eq!(
            write_benchmark(&request(dir.path(), Format::Tbl, 1, 1, 0.0)).err(),
            Some(Error::InvalidScaleFactor(0.0))
        );
        assert_eq!("PARQUET".parse::<Format>(), Ok(Format::Parquet));
        assert!(matches!(
            "csv".parse::<Format>(),
            Err(Error::UnknownFormat(_))
        ));
    }

    #[test]
    fn a_table_selection_writes_only_those_tables_with_the_bytes_of_a_full_write() {
        for (format, parts) in [(Format::Tbl, 1), (Format::Parquet, 1), (Format::Tbl, 3)] {
            let (full, part) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let all = written(&request(full.path(), format, 2, parts, 0.01));
            let names: Vec<String> = ["orders", "NATION", "orders"].map(String::from).into();
            let stats = write_tables_cancellable(
                &request(part.path(), format, 3, parts, 0.01),
                &names,
                &AtomicBool::new(false),
            )
            .unwrap();
            let tables: Vec<_> = stats.iter().map(|stats| stats.table).collect();
            assert!(
                tables
                    .iter()
                    .all(|table| ["nation", "orders"].contains(table))
            );
            assert!(tables.contains(&"nation") && tables.contains(&"orders"));
            let expected: Vec<_> = all
                .iter()
                .filter(|(stats, _)| ["nation", "orders"].contains(&stats.table))
                .collect();
            assert_eq!(stats.len(), expected.len());
            for (stats, (full_stats, bytes)) in stats.iter().zip(expected) {
                assert_eq!(stats.path.file_name(), full_stats.path.file_name());
                assert_eq!(&fs::read(&stats.path).unwrap(), bytes, "{}", stats.table);
                assert_eq!(stats.rows, full_stats.rows);
            }
            assert_eq!(fs::read_dir(part.path()).unwrap().count(), tables.len());
        }
    }

    #[test]
    fn an_invalid_table_selection_is_rejected_before_any_output() {
        let dir = tempfile::tempdir().unwrap();
        let request = request(dir.path(), Format::Tbl, 1, 1, 0.01);
        let cancel = AtomicBool::new(false);
        assert_eq!(
            write_tables_cancellable(&request, &[], &cancel).err(),
            Some(Error::EmptyTableSelection)
        );
        let names = ["orders".to_owned(), "nope".to_owned()];
        assert!(matches!(
            write_tables_cancellable(&request, &names, &cancel),
            Err(Error::UnknownTable { .. })
        ));
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn part_files_follow_the_table_format_part_naming() {
        let dir = tempfile::tempdir().unwrap();
        write_benchmark(&request(dir.path(), Format::Tbl, 2, 3, 0.01)).unwrap();
        for part in 1..=3 {
            assert!(dir.path().join(format!("lineitem.tbl.{part}")).exists());
        }
        assert!(dir.path().join("nation.tbl").exists());
    }

    #[test]
    fn sorted_parts_limit_the_batch_before_narrowing_the_row_count() {
        assert_eq!(rows_to_take(8192, 1u64 << 32), 8192);
        assert_eq!(rows_to_take(8192, 9), 9);
        assert_eq!(rows_to_take(8192, 0), 0);
    }

    #[test]
    fn multi_chunk_output_equals_single_chunk_output() {
        for format in [Format::Tbl, Format::Parquet] {
            for threads in [1, 4] {
                let (single, many) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
                let request = request(single.path(), format, threads, 1, 0.01);
                let whole = write_with(
                    &request,
                    None,
                    None,
                    &AtomicBool::new(false),
                    Some(u64::MAX / 2),
                )
                .unwrap();
                let mut chunked_request = request.clone();
                chunked_request.output_dir = many.path().to_path_buf();
                let chunked = write_with(
                    &chunked_request,
                    None,
                    None,
                    &AtomicBool::new(false),
                    Some(97),
                )
                .unwrap();
                for (a, b) in whole.iter().zip(&chunked) {
                    assert_eq!(a.table, b.table);
                    assert_eq!(
                        fs::read(&a.path).unwrap(),
                        fs::read(&b.path).unwrap(),
                        "{} {format:?} threads={threads}",
                        a.table
                    );
                }
            }
        }
    }

    #[test]
    fn chunk_compressed_output_depends_on_chunk_rows_but_not_threads() {
        let decoded = |codec: Compression, bytes: &[u8]| {
            let mut out = Vec::new();
            let read = if codec == Compression::Gzip {
                flate2::read::MultiGzDecoder::new(bytes).read_to_end(&mut out)
            } else {
                zstd::Decoder::new(bytes).unwrap().read_to_end(&mut out)
            };
            read.unwrap();
            out
        };
        let run = |codec: Option<Compression>, threads: usize, chunk_rows: u64| {
            let dir = tempfile::tempdir().unwrap();
            let mut request = request(dir.path(), Format::Tbl, threads, 1, 0.01);
            request.compression = codec;
            let stats = write_with(
                &request,
                None,
                None,
                &AtomicBool::new(false),
                Some(chunk_rows),
            )
            .unwrap();
            stats
                .into_iter()
                .map(|file| (file.table, file.rows, fs::read(&file.path).unwrap()))
                .collect::<Vec<_>>()
        };
        let plain = run(None, 4, 97);
        assert_eq!(plain, run(None, 1, u64::MAX / 2));
        for codec in [Compression::Gzip, Compression::Zstd] {
            let reference = run(Some(codec), 1, 97);
            for threads in [2, 4, 7] {
                assert_eq!(
                    reference,
                    run(Some(codec), threads, 97),
                    "{codec} {threads}"
                );
            }
            for ((table, rows, packed), (plain_table, plain_rows, text)) in
                reference.iter().zip(&plain)
            {
                assert_eq!((table, rows), (plain_table, plain_rows));
                assert_eq!(&decoded(codec, packed), text, "{codec} {table}");
            }
            let whole = run(Some(codec), 4, u64::MAX / 2);
            let find = |files: &[(&str, u64, Vec<u8>)]| {
                files
                    .iter()
                    .find(|file| file.0 == "lineitem")
                    .unwrap()
                    .2
                    .clone()
            };
            assert_ne!(find(&reference), find(&whole), "{codec} chunking applies");
            assert_eq!(
                decoded(codec, &find(&whole)),
                decoded(codec, &find(&reference))
            );
        }
    }

    #[test]
    fn a_table_with_no_rows_still_decodes_when_compressed() {
        let text = TextCompression::new(TextCodec::Gzip, None).unwrap();
        let empty = text.compress_member(&[]).unwrap();
        assert!(!empty.is_empty());
        let mut out = Vec::new();
        flate2::read::MultiGzDecoder::new(&empty[..])
            .read_to_end(&mut out)
            .unwrap();
        assert!(out.is_empty());
    }

    #[test]
    fn tpcds_multi_chunk_output_equals_single_chunk_output() {
        let tables = [
            "call_center",
            "item",
            "store",
            "web_page",
            "web_site",
            "web_sales",
            "web_returns",
        ];
        let write = |table: &'static str, format: Format, chunk_rows: u64| {
            let dir = tempfile::tempdir().unwrap();
            let cancel = AtomicBool::new(false);
            let empty_layouts = BTreeMap::new();
            let job = TableJob {
                benchmark: Benchmark::Tpcds,
                seed: 0,
                options: &GeneratorOptions::Default,
                scale_factor: 1.0,
                format,
                compression: Compression::None,
                text: None,
                layouts: &empty_layouts,
                workers: 4,
                buffered: 2,
                chunk_rows: Some(chunk_rows),
                cancel: &cancel,
                dir: dir.path(),
                digests: false,
                created: Mutex::new(Vec::new()),
            };
            let stats = job.write_single(table).unwrap();
            (stats.rows, fs::read(&stats.path).unwrap())
        };
        for format in [Format::Tbl, Format::Parquet] {
            for table in tables {
                let total = crate::tpcds::source_rows(table, 1.0);
                let mut step = total.div_ceil(11).max(5);
                while step.is_multiple_of(2) || step.is_multiple_of(3) {
                    step += 1;
                }
                assert!(
                    generate::plan(
                        Benchmark::Tpcds,
                        table,
                        1.0,
                        Some(step),
                        0,
                        &GeneratorOptions::Default
                    )
                    .count()
                        > 1
                );
                assert_eq!(
                    write(table, format, step),
                    write(table, format, u64::MAX / 2),
                    "{table} {format:?}"
                );
            }
        }
    }

    #[test]
    fn a_cancelled_write_stops_and_leaves_no_files() {
        for (format, parts) in [(Format::Tbl, 1), (Format::Parquet, 1), (Format::Tbl, 3)] {
            let dir = tempfile::tempdir().unwrap();
            let result = write_benchmark_cancellable(
                &request(dir.path(), format, 2, parts, 0.01),
                &AtomicBool::new(true),
            );
            assert_eq!(result, Err(Error::Cancelled));
            assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
        }
    }

    fn cancel_once_output_appears(
        request: OutputRequest,
        watched: PathBuf,
    ) -> Result<Vec<FileStats>, Error> {
        let cancel = std::sync::Arc::new(AtomicBool::new(false));
        let (sender, receiver) = std::sync::mpsc::channel();
        let runner = {
            let cancel = cancel.clone();
            thread::spawn(move || {
                sender
                    .send(write_benchmark_cancellable(&request, &cancel))
                    .unwrap();
            })
        };
        let mut early = None;
        while !watched.exists() {
            match receiver.try_recv() {
                Ok(result) => {
                    early = Some(result);
                    break;
                }
                Err(_) => thread::sleep(std::time::Duration::from_millis(1)),
            }
        }
        cancel.store(true, Ordering::Relaxed);
        let result = early.unwrap_or_else(|| {
            receiver
                .recv_timeout(std::time::Duration::from_secs(60))
                .expect("a cancelled write must return promptly")
        });
        runner.join().unwrap();
        result
    }

    #[test]
    fn cancelling_partway_through_a_split_tbl_write_returns_and_leaves_no_files() {
        let dir = tempfile::tempdir().unwrap();
        let watched = dir.path().join("lineitem.tbl.1");
        let result =
            cancel_once_output_appears(request(dir.path(), Format::Tbl, 3, 3, 0.1), watched);
        assert_eq!(result, Err(Error::Cancelled));
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn cancelling_partway_through_a_single_parquet_file_returns_and_leaves_no_files() {
        let dir = tempfile::tempdir().unwrap();
        let watched = dir.path().join("lineitem.parquet");
        let result =
            cancel_once_output_appears(request(dir.path(), Format::Parquet, 2, 1, 0.1), watched);
        assert_eq!(result, Err(Error::Cancelled));
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn a_cancelled_sink_fails_write_all_instead_of_retrying() {
        let cancel = AtomicBool::new(true);
        let mut sink = Cancellable {
            inner: Vec::new(),
            cancel: &cancel,
        };
        let error = sink.write_all(b"row").unwrap_err();
        assert_ne!(error.kind(), io::ErrorKind::Interrupted);
        assert!(sink.inner.is_empty());
    }

    #[test]
    fn parquet_errors_wrapping_io_errors_map_to_the_write_variant() {
        let path = Path::new("out.parquet");
        let io = io::Error::new(io::ErrorKind::StorageFull, "disk full");
        let wrapped = WriterError::Parquet(ParquetError::External(Box::new(io)));
        assert!(matches!(writer_error(path, wrapped), Error::Write(_)));
        let plain = WriterError::Io(io::Error::other("closed"));
        assert!(matches!(writer_error(path, plain), Error::Write(_)));
        let encode = WriterError::Parquet(ParquetError::General("bad page".into()));
        assert!(matches!(writer_error(path, encode), Error::Encode(_)));
        let external = ParquetError::External("not io".into());
        assert!(matches!(
            writer_error(path, WriterError::Parquet(external)),
            Error::Encode(_)
        ));
    }

    struct Capped {
        accepted: usize,
        capacity: usize,
    }

    impl Write for Capped {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let room = self.capacity - self.accepted;
            if room == 0 {
                return Err(io::Error::new(io::ErrorKind::StorageFull, "disk full"));
            }
            let take = buf.len().min(room);
            self.accepted += take;
            Ok(take)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn compressed_text_fits_a_disk_the_raw_corpus_would_overflow() {
        let dir = tempfile::tempdir().unwrap();
        let stats = write_benchmark(&request(dir.path(), Format::Tbl, 1, 1, 0.01)).unwrap();
        let raw = stats.iter().find(|s| s.table == "lineitem").unwrap().bytes as usize;
        let capacity = raw / 2;
        let slices = generate::plan(
            Benchmark::Tpch,
            "lineitem",
            0.01,
            None,
            0,
            &GeneratorOptions::Default,
        );
        let run = |text: Option<TextCompression>| {
            let mut encoder = TextEncoder::new(
                Capped {
                    accepted: 0,
                    capacity,
                },
                text,
            )?;
            for slice in slices.iter() {
                generate::write_delimited(Benchmark::Tpch, "lineitem", 0.01, &slice, &mut encoder)?;
            }
            encoder.finish().map(|disk| disk.accepted)
        };
        assert_eq!(
            run(None).unwrap_err().kind(),
            io::ErrorKind::StorageFull,
            "the raw lineitem file does not fit"
        );
        for codec in [TextCodec::Gzip, TextCodec::Zstd] {
            let stored = run(Some(TextCompression::new(codec, None).unwrap())).unwrap();
            assert!(stored > 0 && stored <= capacity, "{codec:?}");
        }
    }

    #[test]
    fn a_failed_run_keeps_files_it_did_not_create() {
        let dir = tempfile::tempdir().unwrap();
        let unreached = dir.path().join("lineitem.tbl");
        fs::write(&unreached, b"keep me").unwrap();
        fs::create_dir(dir.path().join("orders.tbl")).unwrap();
        let result = write_benchmark(&request(dir.path(), Format::Tbl, 2, 1, 0.01));
        assert!(matches!(result, Err(Error::Write(_))));
        assert_eq!(fs::read(&unreached).unwrap(), b"keep me");
        assert!(!dir.path().join("nation.tbl").exists());
        assert!(!dir.path().join("supplier.tbl").exists());
    }
}
