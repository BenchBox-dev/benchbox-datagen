//! Native generation of BenchBox's TPC-DS one-big-table (`tpcds_sales_returns_obt`).
//!
//! Each output row is computed from one sales line, the return of that line when there is one, and the
//! dimension rows their keys name. There is no join: the returns of a chunk of source rows are paired with its
//! sales by walking both generator streams in step, and the dimension tables are generated once in memory by
//! this library and indexed by dense surrogate key. No file is read back and no database is involved.
//! `docs/tpcds-obt-design.md` has the design; `spec.json` is the column-level specification.

mod dims;
mod job;
mod plan;
mod text;

use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::num::NonZeroUsize;
use std::path::Path;
use std::str::FromStr;
use std::sync::atomic::AtomicBool;

use benchbox_datagen_writers::{
    Compression, EncoderThreads, Error as WriterError, PartedParquetWriter,
};

use self::dims::Dimensions;
use self::job::{Chunk, Context, Data};
use self::plan::{CHANNELS, Plan};
use crate::{
    Benchmark, Error, GeneratorOptions, SourceFile, pipeline, tpcds, validate_scale_factor,
};

/// The name of the benchmark whose source files are the OBT.
pub const TPCDS_OBT: &str = "tpcds_obt";
/// The name of the OBT table and so the stem of its output files.
pub const OBT_TABLE_NAME: &str = "tpcds_sales_returns_obt";
const DEFAULT_MODE: &str = "full";
/// Source rows (tickets or orders) per job; independent of the thread count so output is too.
const CHUNK_SOURCE_ROWS: u64 = 250;
/// Row groups per Parquet part file. A file holds its per-row-group column metadata (about 1.1 MB for the 715
/// columns) until its footer is written, so capping the groups per file keeps that, and the peak memory, flat at every
/// scale factor. Parts break at this many whole row groups, never by thread count.
const PART_ROW_GROUPS: usize = 400;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum ObtFormat {
    #[default]
    Parquet,
    /// `|`-delimited text with no header, an empty field for NULL, as DuckDB's `COPY ... (DELIMITER '|', NULL '')`.
    Delimited,
}

impl ObtFormat {
    pub fn name(self) -> &'static str {
        match self {
            ObtFormat::Parquet => "parquet",
            ObtFormat::Delimited => "dat",
        }
    }
}

impl FromStr for ObtFormat {
    type Err = Error;

    fn from_str(name: &str) -> Result<Self, Error> {
        match name.to_ascii_lowercase().as_str() {
            "parquet" => Ok(ObtFormat::Parquet),
            "dat" | "tbl" => Ok(ObtFormat::Delimited),
            _ => Err(invalid_option(
                "format",
                format!("unknown format {name:?}; supported: parquet, dat"),
            )),
        }
    }
}

/// What to generate. The default is the full table (every dimension role) for all three channels as Parquet.
#[derive(Debug, Clone, PartialEq)]
pub struct TpcdsObtOptions {
    /// `full` (715 columns) or `minimal` (424).
    pub dimension_mode: String,
    /// A subset of `store`, `web` and `catalog`, in output order; empty means all three.
    pub channels: Vec<String>,
    pub format: ObtFormat,
    /// Parquet compression; ignored for delimited output.
    pub compression: Compression,
    /// Generate and encode everything but write no file and no manifest. A measurement diagnostic for scale
    /// factors whose output does not fit the disk; the returned file list still reports rows and bytes.
    pub discard_output: bool,
}

impl Default for TpcdsObtOptions {
    fn default() -> Self {
        Self {
            dimension_mode: DEFAULT_MODE.to_owned(),
            channels: Vec::new(),
            format: ObtFormat::default(),
            compression: Compression::default(),
            discard_output: false,
        }
    }
}

fn invalid_option(option: &str, message: String) -> Error {
    Error::InvalidOption {
        benchmark: TPCDS_OBT,
        option: option.to_owned(),
        message,
    }
}

fn writer_error(path: &Path, error: WriterError) -> Error {
    match error {
        WriterError::Io(error) => Error::Write(format!("{}: {error}", path.display())),
        other => Error::Encode(format!("{}: {other}", path.display())),
    }
}

fn io_error(path: &Path, error: io::Error) -> Error {
    Error::Write(format!("{}: {error}", path.display()))
}

/// Counts what passes through, and writes nowhere when discarding.
struct Sink<W: Write = File> {
    file: Option<BufWriter<W>>,
    bytes: u64,
}

impl Sink {
    fn create(path: &Path, discard: bool) -> io::Result<Self> {
        let file = if discard {
            None
        } else {
            Some(BufWriter::with_capacity(1 << 20, File::create(path)?))
        };
        Ok(Self { file, bytes: 0 })
    }
}

impl<W: Write> Write for Sink<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = match &mut self.file {
            Some(file) => file.write(buf)?,
            None => buf.len(),
        };
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut self.file {
            Some(file) => file.flush(),
            None => Ok(()),
        }
    }
}

/// What a finished data file holds.
struct Part {
    rows: u64,
    bytes: u64,
}

type OpenPart = Box<dyn FnMut(usize) -> Result<Sink, WriterError>>;
type ClosePart = Box<dyn FnMut(Sink, u64) -> Result<Part, WriterError>>;

enum Output {
    Parquet(Box<PartedParquetWriter<Sink, Part, OpenPart, ClosePart>>),
    Delimited {
        sink: Sink,
        /// Rows written to `sink`.
        rows: u64,
        closed: Vec<Part>,
    },
}

#[derive(Default, Clone, Copy)]
struct ChannelTotals {
    rows: u64,
    with_returns: u64,
}

/// Generates the OBT under `output_dir`: `tpcds_sales_returns_obt.dat`, or the Parquet file
/// `tpcds_sales_returns_obt.parquet` (written as `.parquet.1`, `.parquet.2`, ... of [`PART_ROW_GROUPS`] row groups
/// each when it needs more than one file), and `tpcds_sales_returns_obt_manifest.json`. The content and the part
/// boundaries do not depend on `threads`.
///
/// `parts` asks for that many files of consecutive source rows (tickets or orders) of near-equal count, at most one
/// per source row. Several files are named `tpcds_sales_returns_obt.1.<format>`, `.2.<format>`, ...; a Parquet part
/// that reaches [`PART_ROW_GROUPS`] row groups still rotates, so there can be more files than asked for.
pub(crate) fn write(
    scale_factor: f64,
    output_dir: &Path,
    options: &TpcdsObtOptions,
    parts: Option<NonZeroUsize>,
    threads: usize,
    cancel: &AtomicBool,
) -> Result<Vec<SourceFile>, Error> {
    validate_scale_factor(Benchmark::Tpcds, &GeneratorOptions::Default, scale_factor)?;
    let mode = options.dimension_mode.to_ascii_lowercase();
    if mode != "full" && mode != "minimal" {
        return Err(invalid_option(
            "dimension_mode",
            format!(
                "unknown mode {:?}; supported: full, minimal",
                options.dimension_mode
            ),
        ));
    }
    let mut requested: Vec<usize> = Vec::new();
    for name in &options.channels {
        let channel = CHANNELS
            .iter()
            .position(|channel| channel.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                invalid_option(
                    "channels",
                    format!(
                        "unknown channel {name:?}; supported: {}",
                        CHANNELS.join(", ")
                    ),
                )
            })?;
        if requested.contains(&channel) {
            return Err(invalid_option(
                "channels",
                format!("channel {name:?} is listed twice"),
            ));
        }
        requested.push(channel);
    }
    if requested.is_empty() {
        requested = (0..CHANNELS.len()).collect();
    }

    let threads = threads.max(1);
    let plan = Plan::new(&mode);
    let dims = Dimensions::build(&plan, scale_factor, threads, cancel)?;

    let source_rows = |channel: usize| {
        let sales = &plan.tables[plan.channels[channel].sales].name;
        tpcds::source_rows(sales, scale_factor)
    };
    let total_rows: u64 = requested.iter().map(|&channel| source_rows(channel)).sum();
    let requested_parts = parts.map_or(1, |parts| (parts.get() as u64).min(total_rows).max(1));
    // Source rows before the part that starts at the `n`-th cut, counted across the channels.
    let cut =
        |n: u64| (u128::from(total_rows) * u128::from(n) / u128::from(requested_parts)) as u64;
    let mut chunks = Vec::new();
    let (mut before, mut cuts) = (0, 1);
    for &channel in &requested {
        let total = source_rows(channel);
        let mut start = 1;
        while start <= total {
            let starts_part = before == cut(cuts) && before < total_rows;
            if starts_part {
                cuts += 1;
            }
            let end = (start + CHUNK_SOURCE_ROWS - 1)
                .min(total)
                .min(start + (cut(cuts) - before) - 1);
            chunks.push(Chunk {
                channel,
                range: start..=end,
                starts_part,
            });
            before += end - start + 1;
            start = end + 1;
        }
    }

    let naming = PartNaming {
        format: options.format,
        explicit: parts.is_some(),
    };
    let data_name = naming.plain();
    // Delimited output in one file is written to the plain name directly, which may be a named pipe.
    let numbered = options.format == ObtFormat::Parquet || requested_parts > 1;
    let manifest_path = output_dir.join(format!("{OBT_TABLE_NAME}_manifest.json"));
    if !options.discard_output {
        fs::create_dir_all(output_dir).map_err(|error| io_error(output_dir, error))?;
        // The numbered parts of an earlier, larger run must not survive beside this one. The plain file is left
        // alone: creating it truncates it, and it may be a named pipe a caller reads the delimited output from.
        remove_parts(output_dir, naming);
    }
    let result = generate(
        &plan,
        &dims,
        scale_factor,
        options,
        &requested,
        &chunks,
        output_dir,
        naming,
        numbered,
        threads,
        cancel,
    );
    let (parts, totals, coverage) = match result {
        Ok(done) => done,
        Err(error) => {
            if !options.discard_output {
                remove_outputs(output_dir, naming);
            }
            return Err(error);
        }
    };

    // One part keeps the plain name; several are numbered.
    let single = parts.len() == 1;
    if numbered && !options.discard_output {
        let plain = output_dir.join(&data_name);
        if single {
            if let Err(error) = fs::rename(output_dir.join(naming.part(1)), &plain) {
                remove_outputs(output_dir, naming);
                return Err(io_error(&plain, error));
            }
        } else if options.format == ObtFormat::Parquet || plain.is_file() {
            // The plain name of an earlier single-part run must not survive beside the parts.
            let _ = fs::remove_file(&plain);
        }
    }
    let mut files: Vec<SourceFile> = parts
        .iter()
        .enumerate()
        .map(|(index, part)| SourceFile {
            path: if single {
                data_name.clone()
            } else {
                naming.part(index + 1)
            }
            .into(),
            table: OBT_TABLE_NAME.to_owned(),
            rows: part.rows,
            bytes: part.bytes,
        })
        .collect();
    if !options.discard_output {
        let manifest = manifest(
            &plan,
            &mode,
            &requested,
            scale_factor,
            options,
            &data_name,
            &files,
            &totals,
            &coverage,
        );
        fs::write(&manifest_path, &manifest).map_err(|error| io_error(&manifest_path, error))?;
        files.push(SourceFile {
            path: format!("{OBT_TABLE_NAME}_manifest.json").into(),
            table: format!("{OBT_TABLE_NAME}_manifest"),
            rows: manifest.lines().count() as u64,
            bytes: manifest.len() as u64,
        });
    }
    Ok(files)
}

/// How the data files are named.
#[derive(Clone, Copy)]
struct PartNaming {
    format: ObtFormat,
    /// Parts were asked for, so the number goes before the extension.
    explicit: bool,
}

impl PartNaming {
    /// The name of the single file, `<table>.<format>`.
    fn plain(self) -> String {
        format!("{OBT_TABLE_NAME}.{}", self.format.name())
    }

    /// The name of part `index` (1-based) of several.
    fn part(self, index: usize) -> String {
        if self.explicit {
            self.numbered_stem(index)
        } else {
            self.suffixed(index)
        }
    }

    /// `<table>.<format>.<index>`, as the library names the parts of every other split table.
    fn suffixed(self, index: usize) -> String {
        format!("{}.{index}", self.plain())
    }

    /// `<table>.<index>.<format>`.
    fn numbered_stem(self, index: usize) -> String {
        format!("{OBT_TABLE_NAME}.{index}.{}", self.format.name())
    }
}

/// Removes every numbered part of the table, under either naming.
fn remove_parts(dir: &Path, naming: PartNaming) {
    for name in [PartNaming::suffixed, PartNaming::numbered_stem] {
        for index in 1.. {
            if fs::remove_file(dir.join(name(naming, index))).is_err() {
                break;
            }
        }
    }
}

/// Removes the data file of the table and every numbered part of it.
fn remove_outputs(dir: &Path, naming: PartNaming) {
    let _ = fs::remove_file(dir.join(naming.plain()));
    remove_parts(dir, naming);
}

struct CoverageReport {
    missing_dates: u64,
    missing_items: u64,
    enforced: bool,
}

#[allow(clippy::too_many_arguments)]
fn generate(
    plan: &Plan,
    dims: &Dimensions,
    scale_factor: f64,
    options: &TpcdsObtOptions,
    requested: &[usize],
    chunks: &[Chunk],
    output_dir: &Path,
    naming: PartNaming,
    numbered: bool,
    threads: usize,
    cancel: &AtomicBool,
) -> Result<(Vec<Part>, [ChannelTotals; 3], CoverageReport), Error> {
    let schema = plan.schema(dims);
    let context = Context {
        plan,
        dims,
        schema: schema.clone(),
        scale_factor,
        delimited: options.format == ObtFormat::Delimited,
    };
    let data_path = output_dir.join(naming.plain());
    let discard = options.discard_output;
    let text_path = |index: usize| {
        if numbered {
            output_dir.join(naming.part(index))
        } else {
            data_path.clone()
        }
    };
    let text_sink = |index: usize| {
        let path = text_path(index);
        Sink::create(&path, discard).map_err(|error| io_error(&path, error))
    };
    let mut output = match options.format {
        ObtFormat::Parquet => {
            let dir = output_dir.to_owned();
            let open: OpenPart = Box::new(move |index| {
                Sink::create(&dir.join(naming.part(index)), discard).map_err(WriterError::Io)
            });
            let close: ClosePart = Box::new(|mut sink, rows| {
                sink.flush()?;
                Ok(Part {
                    rows,
                    bytes: sink.bytes,
                })
            });
            let encoders =
                EncoderThreads::new(threads).map_err(|error| writer_error(&data_path, error))?;
            Output::Parquet(Box::new(PartedParquetWriter::new(
                schema,
                options.compression,
                encoders,
                PART_ROW_GROUPS,
                open,
                close,
            )))
        }
        ObtFormat::Delimited => Output::Delimited {
            sink: text_sink(1)?,
            rows: 0,
            closed: Vec::new(),
        },
    };
    let mut next_chunk = 0;
    let mut totals = [ChannelTotals::default(); 3];
    let dates = dims.table(plan.coverage.date_dim);
    let items = dims.table(plan.coverage.item);
    let mut sold_dates = vec![0u64; dates.rows.div_ceil(64)];
    let mut sold_items = vec![0u64; items.rows.div_ceil(64)];
    pipeline::ordered(
        chunks.len() as u64,
        threads,
        threads + 2,
        cancel,
        Error::worker_failure,
        |index| job::run(&context, &chunks[index as usize]),
        |done| {
            let channel = &mut totals[done.channel];
            channel.rows += done.rows;
            channel.with_returns += done.with_returns;
            for (all, part) in [
                (&mut sold_dates, &done.sold_dates),
                (&mut sold_items, &done.items),
            ] {
                for (all, part) in all.iter_mut().zip(part) {
                    *all |= part;
                }
            }
            // Results come in chunk order.
            let starts_part = chunks[next_chunk].starts_part;
            next_chunk += 1;
            match (&mut output, done.data) {
                (Output::Parquet(writer), Data::Batch(batch)) => {
                    if starts_part {
                        writer
                            .next_part()
                            .map_err(|error| writer_error(&data_path, error))?;
                    }
                    writer
                        .write(&batch)
                        .map_err(|error| writer_error(&data_path, error))
                }
                (Output::Delimited { sink, rows, closed }, Data::Text(bytes)) => {
                    if starts_part {
                        sink.flush()
                            .map_err(|error| io_error(&text_path(closed.len() + 1), error))?;
                        closed.push(Part {
                            rows: std::mem::take(rows),
                            bytes: sink.bytes,
                        });
                        *sink = text_sink(closed.len() + 1)?;
                    }
                    *rows += done.rows;
                    sink.write_all(&bytes)
                        .map_err(|error| io_error(&text_path(closed.len() + 1), error))
                }
                _ => unreachable!("jobs build the data of the output format"),
            }
        },
    )?;
    let parts = match output {
        Output::Parquet(writer) => writer
            .finish()
            .map_err(|error| writer_error(&data_path, error))?,
        Output::Delimited {
            mut sink,
            rows,
            mut closed,
        } => {
            sink.flush()
                .map_err(|error| io_error(&text_path(closed.len() + 1), error))?;
            closed.push(Part {
                rows,
                bytes: sink.bytes,
            });
            closed
        }
    };
    let coverage = check_coverage(
        plan,
        dims,
        &sold_dates,
        &sold_items,
        requested,
        &options.dimension_mode,
        scale_factor,
    )?;
    Ok((parts, totals, coverage))
}

/// Days of the sold-date window with no sale and items that never sell, which break the coverage the TPC-DS OBT
/// queries rely on; an error when all three channels, `full` mode and a scale factor of 1 or more are in play.
fn check_coverage(
    plan: &Plan,
    dims: &Dimensions,
    sold_dates: &[u64],
    sold_items: &[u64],
    requested: &[usize],
    mode: &str,
    scale_factor: f64,
) -> Result<CoverageReport, Error> {
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::Date32Type;

    let coverage = &plan.coverage;
    let (from, to) = (days_from_iso(&coverage.from), days_from_iso(&coverage.to));
    let dates = dims.table(coverage.date_dim);
    let calendar = dates.columns[coverage.date_column].as_primitive::<Date32Type>();
    let is_set = |bits: &[u64], row: usize| bits[row / 64] >> (row % 64) & 1 == 1;
    let missing_dates = (0..dates.rows)
        .filter(|&row| {
            calendar.is_valid(row)
                && (from..=to).contains(&calendar.value(row))
                && !is_set(sold_dates, row)
        })
        .count() as u64;
    let missing_items = (0..dims.table(coverage.item).rows)
        .filter(|&row| !is_set(sold_items, row))
        .count() as u64;
    let enforced = requested.len() == CHANNELS.len()
        && mode.eq_ignore_ascii_case("full")
        && scale_factor >= 1.0;
    if enforced && (missing_dates > 0 || missing_items > 0) {
        return Err(Error::Encode(format!(
            "{OBT_TABLE_NAME} breaks the coverage the TPC-DS OBT queries rely on: {missing_dates} calendar days between {} and {} have no sale and {missing_items} items never appear",
            coverage.from, coverage.to
        )));
    }
    Ok(CoverageReport {
        missing_dates,
        missing_items,
        enforced,
    })
}

/// Days since 1970-01-01 of an ISO date `YYYY-MM-DD`.
fn days_from_iso(date: &str) -> i32 {
    let mut parts = date
        .split('-')
        .map(|part| part.parse::<i64>().expect("spec.json date"));
    let (year, month, day) = (
        parts.next().expect("year"),
        parts.next().expect("month"),
        parts.next().expect("day"),
    );
    let year = year - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    (era * 146_097 + day_of_era - 719_468) as i32
}

/// The manifest as Python's `json.dumps(..., indent=2)` writes the reference build's.
#[allow(clippy::too_many_arguments)]
fn manifest(
    plan: &Plan,
    mode: &str,
    requested: &[usize],
    scale_factor: f64,
    options: &TpcdsObtOptions,
    data_name: &str,
    files: &[SourceFile],
    totals: &[ChannelTotals; 3],
    coverage: &CoverageReport,
) -> String {
    let list = |items: Vec<String>, indent: &str| -> String {
        let inner = items
            .iter()
            .map(|item| format!("{indent}  {item}"))
            .collect::<Vec<_>>()
            .join(",\n");
        format!("[\n{inner}\n{indent}]")
    };
    let channels = list(
        requested
            .iter()
            .map(|&c| format!("\"{}\"", CHANNELS[c]))
            .collect(),
        "  ",
    );
    let by_channel = requested
        .iter()
        .filter(|&&c| totals[c].rows > 0)
        .map(|&c| format!("    \"{}\": {}", CHANNELS[c], totals[c].rows))
        .collect::<Vec<_>>();
    let by_channel = if by_channel.is_empty() {
        "{}".to_owned()
    } else {
        format!("{{\n{}\n  }}", by_channel.join(",\n"))
    };
    let range = list(
        vec![
            format!("\"{}\"", plan.coverage.from),
            format!("\"{}\"", plan.coverage.to),
        ],
        "    ",
    );
    let rows_total: u64 = requested.iter().map(|&c| totals[c].rows).sum();
    let with_returns: u64 = requested.iter().map(|&c| totals[c].with_returns).sum();
    let bytes: u64 = files.iter().map(|file| file.bytes).sum();
    let output_files = list(
        files
            .iter()
            .map(|file| {
                format!(
                    "{{\n      \"file\": \"{}\",\n      \"rows\": {},\n      \"bytes\": {}\n    }}",
                    file.path.display(),
                    file.rows,
                    file.bytes
                )
            })
            .collect(),
        "  ",
    );
    format!(
        "{{\n  \"table\": \"{OBT_TABLE_NAME}\",\n  \"mode\": \"{mode}\",\n  \"channels\": {channels},\n  \"column_count\": {},\n  \"rows_total\": {rows_total},\n  \"rows_by_channel\": {by_channel},\n  \"rows_with_returns\": {with_returns},\n  \"output_file\": \"{data_name}\",\n  \"output_format\": \"{}\",\n  \"output_files\": {output_files},\n  \"file_size_bytes\": {bytes},\n  \"scale_factor\": {scale_factor:?},\n  \"coverage\": {{\n    \"sold_date_range\": {range},\n    \"missing_sold_dates\": {},\n    \"missing_items\": {},\n    \"enforced\": {}\n  }}\n}}",
        plan.columns.len(),
        options.format.name(),
        coverage.missing_dates,
        coverage.missing_items,
        coverage.enforced,
    )
}

/// The most workers the default uses. Each worker holds a job's rows in memory and the output is written in order
/// by one thread, so more workers raise peak memory by tens of MiB each without raising throughput. An explicit
/// `threads` is honoured as given.
pub(crate) const MAX_DEFAULT_THREADS: usize = 8;

/// The worker count: `threads` when given, else the available parallelism up to [`MAX_DEFAULT_THREADS`].
pub(crate) fn default_threads(threads: Option<NonZeroUsize>) -> usize {
    threads.map_or_else(
        || {
            std::thread::available_parallelism()
                .map_or(1, NonZeroUsize::get)
                .min(MAX_DEFAULT_THREADS)
        },
        NonZeroUsize::get,
    )
}

#[cfg(test)]
mod tests;
