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
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::AtomicBool;

use benchbox_datagen_writers::{BoundedParquetWriter, Compression, Error as WriterError};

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
struct Sink {
    file: Option<BufWriter<File>>,
    bytes: u64,
}

impl Write for Sink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.bytes += buf.len() as u64;
        match &mut self.file {
            Some(file) => file.write(buf),
            None => Ok(buf.len()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut self.file {
            Some(file) => file.flush(),
            None => Ok(()),
        }
    }
}

enum Output {
    Parquet(Box<BoundedParquetWriter<Sink>>),
    Delimited(Sink),
}

#[derive(Default, Clone, Copy)]
struct ChannelTotals {
    rows: u64,
    with_returns: u64,
}

/// Generates the OBT under `output_dir`: the data file `tpcds_sales_returns_obt.parquet` (or `.dat`) and
/// `tpcds_sales_returns_obt_manifest.json`. The content does not depend on `threads`.
pub(crate) fn write(
    scale_factor: f64,
    output_dir: &Path,
    options: &TpcdsObtOptions,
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

    let mut chunks = Vec::new();
    for &channel in &requested {
        let sales = &plan.tables[plan.channels[channel].sales].name;
        let total = tpcds::source_rows(sales, scale_factor);
        let mut start = 1;
        while start <= total {
            let end = (start + CHUNK_SOURCE_ROWS - 1).min(total);
            chunks.push(Chunk {
                channel,
                range: start..=end,
            });
            start = end + 1;
        }
    }

    let data_name = format!("{OBT_TABLE_NAME}.{}", options.format.name());
    let data_path: PathBuf = output_dir.join(&data_name);
    let manifest_path = output_dir.join(format!("{OBT_TABLE_NAME}_manifest.json"));
    let sink = if options.discard_output {
        Sink {
            file: None,
            bytes: 0,
        }
    } else {
        fs::create_dir_all(output_dir).map_err(|error| io_error(output_dir, error))?;
        let file = File::create(&data_path).map_err(|error| io_error(&data_path, error))?;
        Sink {
            file: Some(BufWriter::with_capacity(1 << 20, file)),
            bytes: 0,
        }
    };
    let result = generate(
        &plan,
        &dims,
        scale_factor,
        options,
        &requested,
        &chunks,
        sink,
        threads,
        cancel,
        &data_path,
    );
    let (rows, totals, bytes, coverage) = match result {
        Ok(done) => done,
        Err(error) => {
            if !options.discard_output {
                let _ = fs::remove_file(&data_path);
            }
            return Err(error);
        }
    };

    let mut files = vec![SourceFile {
        path: data_name.clone().into(),
        rows,
        bytes,
    }];
    if !options.discard_output {
        let manifest = manifest(
            &plan,
            &mode,
            &requested,
            scale_factor,
            options,
            &data_name,
            bytes,
            &totals,
            &coverage,
        );
        fs::write(&manifest_path, &manifest).map_err(|error| io_error(&manifest_path, error))?;
        files.push(SourceFile {
            path: format!("{OBT_TABLE_NAME}_manifest.json").into(),
            rows: manifest.lines().count() as u64,
            bytes: manifest.len() as u64,
        });
    }
    Ok(files)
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
    sink: Sink,
    threads: usize,
    cancel: &AtomicBool,
    data_path: &Path,
) -> Result<(u64, [ChannelTotals; 3], u64, CoverageReport), Error> {
    let schema = plan.schema(dims);
    let context = Context {
        plan,
        dims,
        schema: schema.clone(),
        scale_factor,
        delimited: options.format == ObtFormat::Delimited,
    };
    let mut output = match options.format {
        ObtFormat::Parquet => Output::Parquet(Box::new(
            BoundedParquetWriter::new(sink, schema, options.compression, threads)
                .map_err(|error| writer_error(data_path, error))?,
        )),
        ObtFormat::Delimited => Output::Delimited(sink),
    };
    let mut totals = [ChannelTotals::default(); 3];
    let dates = dims.table(plan.coverage.date_dim);
    let items = dims.table(plan.coverage.item);
    let mut sold_dates = vec![0u64; dates.rows.div_ceil(64)];
    let mut sold_items = vec![0u64; items.rows.div_ceil(64)];
    pipeline::ordered(
        chunks.len(),
        threads,
        threads + 2,
        cancel,
        || Error::Cancelled,
        |index| job::run(&context, &chunks[index]),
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
            match (&mut output, done.data) {
                (Output::Parquet(writer), Data::Batch(batch)) => writer
                    .write(&batch)
                    .map_err(|error| writer_error(data_path, error)),
                (Output::Delimited(sink), Data::Text(bytes)) => sink
                    .write_all(&bytes)
                    .map_err(|error| io_error(data_path, error)),
                _ => unreachable!("jobs build the data of the output format"),
            }
        },
    )?;
    let (mut sink, rows) = match output {
        Output::Parquet(writer) => writer
            .finish()
            .map_err(|error| writer_error(data_path, error))?,
        Output::Delimited(sink) => (sink, totals.iter().map(|channel| channel.rows).sum()),
    };
    sink.flush().map_err(|error| io_error(data_path, error))?;
    let coverage = check_coverage(
        plan,
        dims,
        &sold_dates,
        &sold_items,
        requested,
        &options.dimension_mode,
        scale_factor,
    )?;
    Ok((rows, totals, sink.bytes, coverage))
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
    bytes: u64,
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
    format!(
        "{{\n  \"table\": \"{OBT_TABLE_NAME}\",\n  \"mode\": \"{mode}\",\n  \"channels\": {channels},\n  \"column_count\": {},\n  \"rows_total\": {rows_total},\n  \"rows_by_channel\": {by_channel},\n  \"rows_with_returns\": {with_returns},\n  \"output_file\": \"{data_name}\",\n  \"output_format\": \"{}\",\n  \"file_size_bytes\": {bytes},\n  \"scale_factor\": {scale_factor:?},\n  \"coverage\": {{\n    \"sold_date_range\": {range},\n    \"missing_sold_dates\": {},\n    \"missing_items\": {},\n    \"enforced\": {}\n  }}\n}}",
        plan.columns.len(),
        options.format.name(),
        coverage.missing_dates,
        coverage.missing_items,
        coverage.enforced,
    )
}

/// The default worker count: the available parallelism.
pub(crate) fn default_threads(threads: Option<NonZeroUsize>) -> usize {
    threads
        .or_else(|| std::thread::available_parallelism().ok())
        .map_or(1, NonZeroUsize::get)
}

#[cfg(test)]
mod tests;
