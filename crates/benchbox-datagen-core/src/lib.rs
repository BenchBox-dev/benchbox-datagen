//! Deterministic benchmark data generators for BenchBox: TPC-H, TPC-DS, TPC-DI, SSB and the
//! synthetic benchmarks, with their query generators, refresh sets and TPC-DI source files.

mod cluster;
mod dsqgen;
mod generate;
mod hive;
mod layout;
mod options;
mod output;
mod output_contract;
mod partition;
mod physical;
pub use benchbox_datagen_writers::parquet_writer_identity;
mod pipeline;
mod publication;
mod qgen;
mod query_draws;
mod query_order;
mod refresh;
mod schema;
mod sort;
mod spill;
mod stage;
mod stream;
mod synthetic;
mod tpcdi;
mod tpcds;
mod tpcds_obt;
mod tpcds_update;
mod tpch;

use std::fmt;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::AtomicBool;
use std::thread;

use arrow::compute::cast;
use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use arrow::record_batch::{RecordBatch, RecordBatchReader};

pub use benchbox_datagen_writers::{Compression, LAYOUT_HASH_KEY, LAYOUT_SPEC_KEY};
pub use dsqgen::{
    DsqgenError, DsqgenQuery, DsqgenQueryRequest, GeneratedStatement, StreamOutput, StreamsOutput,
    StreamsRequest, TemplateSource, generate_query as generate_tpcds_query, generate_streams,
    split_statements, substitute_parameters,
};
pub use generate::{KeyRange, TableScale};
pub use layout::{
    ClusteringMethod, ClusteringSpec, ColumnEncoding, LayoutSpec, NormalizedTableLayout, NullOrder,
    ParquetLayoutOptions, PartitionKey, PartitionTransform, SortDirection, SortKey,
    StatisticsLevel, TableLayoutSpec, validate_layout,
};
pub use options::{GeneratorOptions, OrderTimeUnit};
pub use output::{
    FileStats, Format, OutputRequest, write_benchmark, write_benchmark_cancellable,
    write_parts_cancellable, write_tables_cancellable,
};
pub use output_contract::{
    ReleasedContracts, output_contract, output_contract_manifest, output_contracts,
    released_output_contracts,
};
pub use publication::commit_table;
pub use qgen::{GeneratedQuery, QgenError, QueryRequest, generate_query};
pub use query_draws::{nyctaxi_query_draw, tsbs_query_draw};
pub use query_order::tpcds_query_order;
pub use stage::{TableFormat, stage_table};
pub use stream::{OrderedReader, ordered_record_batches};
pub use synthetic::{
    SkewDistribution, SkewPreset, SyntheticId, TpchSkewOptions, TsbsDevopsOptions,
    VectorSearchOptions, vector_search_vectors,
};
pub use tpcds::ActiveLocations;
pub use tpcds_obt::{OBT_TABLE_NAME, ObtFormat, TPCDS_OBT, TpcdsObtOptions};

/// The smallest scale factor DIGen, and so TPC-DI generation, accepts.
pub const TPCDI_MIN_SCALE_FACTOR: u32 = tpcdi::MIN_SCALE_FACTOR;
pub const TPCDS_MIN_SCALE_FACTOR: f64 = 0.009;

/// The name of the TPC-DI benchmark, which is generated as DIGen's source files.
pub const TPCDI: &str = "tpcdi";

/// The source-files benchmark `name` names, if it is one.
pub fn source_files_benchmark(name: &str) -> Option<&'static str> {
    [TPCDI, TPCDS_OBT]
        .into_iter()
        .find(|benchmark| name.eq_ignore_ascii_case(benchmark))
}

pub fn is_source_files_benchmark(name: &str) -> bool {
    source_files_benchmark(name).is_some()
}

pub type BatchReader = Box<dyn RecordBatchReader + Send>;

#[derive(Debug, thiserror::Error, PartialEq)]
#[non_exhaustive]
pub enum Error {
    #[error("unknown benchmark {0:?}; supported: {supported}; source files only: {TPCDI}, {TPCDS_OBT}", supported = Benchmark::all().map(|b| b.name()).collect::<Vec<_>>().join(", "))]
    UnknownBenchmark(String),
    #[error("{0} is generated as source files, not tables; use write_source_files and row_counts")]
    SourceFilesOnly(&'static str),
    #[error("unknown {benchmark} table {table:?}; tables: {tables}", tables = benchmark.tables().join(", "))]
    UnknownTable { benchmark: Benchmark, table: String },
    #[error("a table selection must name at least one table")]
    EmptyTableSelection,
    #[error("scale factor must be a positive finite number, got {0}")]
    InvalidScaleFactor(f64),
    #[error("tpcds scale factors of 1 or more must be whole numbers, got {0}")]
    NonIntegerScaleFactor(f64),
    #[error(
        "tpcds cannot generate scale factors below {TPCDS_MIN_SCALE_FACTOR}; the smallest supported scale factor is {TPCDS_MIN_SCALE_FACTOR}, got {0}"
    )]
    TpcdsScaleFactorTooSmall(f64),
    #[error(
        "tpcdi scale factors must be whole numbers of at least {TPCDI_MIN_SCALE_FACTOR}, got {0}"
    )]
    InvalidTpcdiScaleFactor(f64),
    #[error(
        "tpch partsupp and lineitem link each part to four suppliers, which needs at least four suppliers (10000 x scale factor); scale factor {scale_factor} gives {suppliers}"
    )]
    TooFewSuppliers { scale_factor: f64, suppliers: u64 },
    #[error("part must be between 1 and parts ({parts}), got {part}")]
    InvalidPart { part: i32, parts: i32 },
    #[error("parts must be at least 1, got {0}")]
    InvalidParts(i32),
    #[error("a part selection must name at least one part")]
    EmptyPartSelection,
    #[error("part {0} is selected more than once")]
    DuplicatePart(i32),
    #[error("selecting parts needs parts greater than 1, got {0}")]
    PartSelectionNeedsParts(i32),
    #[error("unknown output format {0:?}; supported: tbl, parquet")]
    UnknownFormat(String),
    #[error("{format:?} output does not support {compression} compression", format = format.name())]
    UnsupportedCompression {
        format: Format,
        compression: &'static str,
    },
    #[error("{format:?} output takes a compression level only with gzip or zstd text compression", format = format.name())]
    UnsupportedCompressionLevel { format: Format },
    #[error("{codec} compression level {level} is outside {min}..={max}")]
    InvalidCompressionLevel {
        codec: &'static str,
        level: i32,
        min: i32,
        max: i32,
    },
    #[error("{0}")]
    Write(String),
    #[error("{0}")]
    Encode(String),
    #[error("{0} output is not seeded; omit the seed argument")]
    SeedNotSupported(Benchmark),
    #[error("{0}")]
    RefreshUnsupported(String),
    #[error("{0} has no active location counts")]
    NoActiveLocations(Benchmark),
    #[error("invalid {benchmark} option {option}: {message}")]
    InvalidOption {
        benchmark: &'static str,
        option: String,
        message: String,
    },
    #[error("{options} options do not apply to {benchmark}")]
    OptionsMismatch {
        benchmark: Benchmark,
        options: &'static str,
    },
    #[error("invalid layout: {0}")]
    InvalidLayout(String),
    #[error("generation was cancelled")]
    Cancelled,
}

impl Error {
    fn worker_failure(cause: Option<std::io::Error>) -> Self {
        match cause {
            Some(err) => Self::Write(format!("could not start generation worker: {err}")),
            None => Self::Cancelled,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Benchmark {
    Tpch,
    Tpcds,
    Synthetic(SyntheticId),
}

impl Benchmark {
    pub fn all() -> impl Iterator<Item = Benchmark> {
        [Benchmark::Tpch, Benchmark::Tpcds]
            .into_iter()
            .chain(SyntheticId::all().map(Benchmark::Synthetic))
    }

    pub fn name(self) -> &'static str {
        match self {
            Benchmark::Tpch => "tpch",
            Benchmark::Tpcds => "tpcds",
            Benchmark::Synthetic(id) => id.generator().name(),
        }
    }

    pub fn is_seeded(self) -> bool {
        matches!(self, Benchmark::Synthetic(_))
    }

    pub(crate) fn resolve_seed(self, seed: Option<u64>) -> Result<u64, Error> {
        match (self.is_seeded(), seed) {
            (true, seed) => Ok(seed.unwrap_or(synthetic::DEFAULT_SEED)),
            (false, None) => Ok(0),
            (false, Some(_)) => Err(Error::SeedNotSupported(self)),
        }
    }

    pub fn table(self, name: &str) -> Result<&'static str, Error> {
        self.tables()
            .iter()
            .copied()
            .find(|table| table.eq_ignore_ascii_case(name))
            .ok_or_else(|| Error::UnknownTable {
                benchmark: self,
                table: name.to_owned(),
            })
    }

    pub fn tables(self) -> &'static [&'static str] {
        match self {
            Benchmark::Tpch => &[
                "nation", "region", "part", "supplier", "partsupp", "customer", "orders",
                "lineitem",
            ],
            Benchmark::Tpcds => &tpcds::TABLES,
            Benchmark::Synthetic(id) => id.generator().tables(),
        }
    }
}

impl fmt::Display for Benchmark {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for Benchmark {
    type Err = Error;

    fn from_str(name: &str) -> Result<Self, Error> {
        if let Some(source_files) = source_files_benchmark(name) {
            return Err(Error::SourceFilesOnly(source_files));
        }
        Benchmark::all()
            .find(|benchmark| benchmark.name().eq_ignore_ascii_case(name))
            .ok_or_else(|| Error::UnknownBenchmark(name.to_owned()))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableRequest {
    pub benchmark: Benchmark,
    pub table: String,
    pub scale_factor: f64,
    pub part: i32,
    pub parts: i32,
    pub seed: Option<u64>,
    pub options: GeneratorOptions,
}

pub fn table_schema(
    benchmark: Benchmark,
    table: &str,
    options: &GeneratorOptions,
) -> Result<SchemaRef, Error> {
    validate_options(benchmark, options)?;
    Ok(generate::schema(
        benchmark,
        benchmark.table(table)?,
        options,
    ))
}

pub fn row_counts(
    benchmark: Benchmark,
    scale_factor: f64,
    options: &GeneratorOptions,
) -> Result<Vec<(&'static str, u64)>, Error> {
    row_counts_cancellable(
        benchmark,
        scale_factor,
        options,
        None,
        &AtomicBool::new(false),
    )
}

pub fn row_counts_cancellable(
    benchmark: Benchmark,
    scale_factor: f64,
    options: &GeneratorOptions,
    threads: Option<NonZeroUsize>,
    cancel: &AtomicBool,
) -> Result<Vec<(&'static str, u64)>, Error> {
    validate_scale_factor(benchmark, options, scale_factor)?;
    let workers = threads
        .or_else(|| thread::available_parallelism().ok())
        .map_or(1, NonZeroUsize::get);
    generate::row_counts(benchmark, scale_factor, options, workers, cancel)
}

/// A TPC-DI source file the generator wrote or would write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceFile {
    /// Path relative to the output directory, for example `Batch1/Trade.txt`.
    pub path: PathBuf,
    /// The table the file belongs to; several part files of one table share it.
    pub table: String,
    /// Newline-terminated lines; a last line without a line end counts as one.
    pub rows: u64,
    pub bytes: u64,
}

impl From<tpcdi::WrittenFile> for SourceFile {
    fn from(file: tpcdi::WrittenFile) -> Self {
        let path = PathBuf::from(file.path);
        let table = file.part_of.map_or_else(
            || {
                path.file_stem()
                    .map_or_else(String::new, |stem| stem.to_string_lossy().into_owned())
            },
            str::to_owned,
        );
        Self {
            table,
            path,
            rows: file.rows,
            bytes: file.bytes,
        }
    }
}

/// Refuses a directory holding anything, so that a split run cannot overwrite a file or leave one
/// to be read beside its parts.
fn require_empty_dir(dir: &Path) -> Result<(), Error> {
    let message = match std::fs::read_dir(dir) {
        Ok(mut entries) => match entries.next() {
            None => return Ok(()),
            Some(_) => "parts above 1 need an absent or empty output directory".to_owned(),
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => error.to_string(),
    };
    Err(Error::Write(format!("{}: {message}", dir.display())))
}

fn tpcdi_scale(scale_factor: f64) -> Result<u32, Error> {
    if !scale_factor.is_finite() || scale_factor <= 0.0 {
        return Err(Error::InvalidScaleFactor(scale_factor));
    }
    if scale_factor.fract() != 0.0
        || scale_factor < f64::from(TPCDI_MIN_SCALE_FACTOR)
        || scale_factor > f64::from(u32::MAX)
    {
        return Err(Error::InvalidTpcdiScaleFactor(scale_factor));
    }
    Ok(scale_factor as u32)
}

fn tpcdi_error(error: tpcdi::TpcdiError) -> Error {
    match error {
        tpcdi::TpcdiError::Cancelled => Error::Cancelled,
        tpcdi::TpcdiError::Io(error) => Error::Write(error.to_string()),
        other => Error::Encode(other.to_string()),
    }
}

fn tpcdi_workers(threads: Option<NonZeroUsize>, cancel: &AtomicBool) -> tpcdi::Workers<'_> {
    tpcdi::Workers {
        threads: threads
            .or_else(|| thread::available_parallelism().ok())
            .map_or(1, NonZeroUsize::get),
        cancel,
    }
}

/// Writes the complete TPC-DI source tree under `output_dir`, byte-identical to the DIGen 1.1.0
/// files at the same scale factor (`Batch1`, `Batch2` and `Batch3` with their audit files, the
/// batch and generator audits and `digen_report.txt`). The scale factor is DIGen's `-sf`: a whole
/// number of at least [`TPCDI_MIN_SCALE_FACTOR`]. The output does not depend on `threads`.
pub fn write_tpcdi_source_files(
    scale_factor: f64,
    output_dir: &Path,
    threads: Option<NonZeroUsize>,
    cancel: &AtomicBool,
) -> Result<Vec<SourceFile>, Error> {
    write_tpcdi_source_files_in_parts(scale_factor, output_dir, None, threads, cancel)
}

/// [`write_tpcdi_source_files`], with `parts` above 1 writing each large Batch 1 table (`Trade`,
/// `TradeHistory`, `CashTransaction`, `HoldingHistory`, `WatchHistory`, `DailyMarket`) as that
/// many `<table>_00.txt`, `_01`, ... files of consecutive whole records instead of
/// `<table>.txt`; everything else is unchanged. Such a run writes only into an absent or empty
/// `output_dir`.
pub fn write_tpcdi_source_files_in_parts(
    scale_factor: f64,
    output_dir: &Path,
    parts: Option<NonZeroUsize>,
    threads: Option<NonZeroUsize>,
    cancel: &AtomicBool,
) -> Result<Vec<SourceFile>, Error> {
    let scale = tpcdi_scale(scale_factor)?;
    if parts.is_some_and(|parts| parts.get() > 1) {
        require_empty_dir(output_dir)?;
    }
    tpcdi::write_tpcdi(output_dir, scale, parts, tpcdi_workers(threads, cancel))
        .map(|files| files.into_iter().map(SourceFile::from).collect())
        .map_err(tpcdi_error)
}

/// Writes the TPC-DS one-big-table (`tpcds_sales_returns_obt`) and its manifest under `output_dir`, generated
/// directly from the TPC-DS generators with the dimension tables held in memory; see [`TpcdsObtOptions`].
/// The scale factor is a TPC-DS scale factor: a positive number, a whole number from 1 up. The content does not
/// depend on `threads`.
pub fn write_tpcds_obt_source_files(
    scale_factor: f64,
    output_dir: &Path,
    options: &TpcdsObtOptions,
    threads: Option<NonZeroUsize>,
    cancel: &AtomicBool,
) -> Result<Vec<SourceFile>, Error> {
    write_tpcds_obt_source_files_in_parts(scale_factor, output_dir, options, None, threads, cancel)
}

/// [`write_tpcds_obt_source_files`], with `parts` above 1 splitting the table into that many files
/// of consecutive source rows, `<table>.1.<format>`, `.2`, ..., at most one per source row;
/// Parquet parts still rotate at the row-group cap, so there can be more. The returned list holds
/// the data files in order, then the manifest. Such a run writes only into an absent or empty
/// `output_dir`.
pub fn write_tpcds_obt_source_files_in_parts(
    scale_factor: f64,
    output_dir: &Path,
    options: &TpcdsObtOptions,
    parts: Option<NonZeroUsize>,
    threads: Option<NonZeroUsize>,
    cancel: &AtomicBool,
) -> Result<Vec<SourceFile>, Error> {
    tpcds_obt::write(
        scale_factor,
        output_dir,
        options,
        parts,
        tpcds_obt::default_threads(threads),
        cancel,
    )
}

/// The line counts of the files [`write_tpcdi_source_files`] writes, keyed by relative path,
/// without writing them.
pub fn tpcdi_row_counts(
    scale_factor: f64,
    threads: Option<NonZeroUsize>,
    cancel: &AtomicBool,
) -> Result<Vec<(String, u64)>, Error> {
    let scale = tpcdi_scale(scale_factor)?;
    tpcdi::count_tpcdi(scale, tpcdi_workers(threads, cancel))
        .map(|files| {
            files
                .into_iter()
                .map(|file| (file.path, file.rows))
                .collect()
        })
        .map_err(tpcdi_error)
}

pub fn write_refresh_sets(
    benchmark: Benchmark,
    scale_factor: f64,
    sets: i32,
    rng_seed: Option<i32>,
    output_dir: &std::path::Path,
    cancel: &AtomicBool,
) -> Result<Vec<FileStats>, Error> {
    validate_scale_range(benchmark, &GeneratorOptions::Default, scale_factor)?;
    validate_supplier_links(benchmark, None, scale_factor)?;
    if sets < 1 {
        return Err(Error::RefreshUnsupported(format!(
            "sets must be at least 1, got {sets}"
        )));
    }
    match benchmark {
        Benchmark::Tpch => {
            if rng_seed.is_some() {
                return Err(Error::RefreshUnsupported(
                    "tpch refresh sets do not take an rng seed".into(),
                ));
            }
            refresh::write_tpch_refresh(scale_factor, sets, output_dir, cancel)
        }
        Benchmark::Tpcds => {
            tpcds_update::validate_refresh_scale(scale_factor)?;
            tpcds_update::write_tpcds_refresh(
                scale_factor,
                sets,
                rng_seed.unwrap_or(tpcds_update::DEFAULT_SEED),
                output_dir,
                cancel,
            )
        }
        Benchmark::Synthetic(id) => Err(Error::RefreshUnsupported(format!(
            "{} has no refresh sets",
            id.generator().name()
        ))),
    }
}

pub fn table_scales(
    benchmark: Benchmark,
    scale_factor: f64,
    options: &GeneratorOptions,
) -> Result<Vec<TableScale>, Error> {
    validate_scale_factor(benchmark, options, scale_factor)?;
    Ok(generate::table_scales(benchmark, scale_factor, options))
}

pub fn active_locations(benchmark: Benchmark, scale_factor: f64) -> Result<ActiveLocations, Error> {
    validate_scale_factor(benchmark, &GeneratorOptions::Default, scale_factor)?;
    match benchmark {
        Benchmark::Tpcds => Ok(tpcds::active_locations(scale_factor)),
        Benchmark::Tpch | Benchmark::Synthetic(_) => Err(Error::NoActiveLocations(benchmark)),
    }
}

pub fn key_ranges(
    benchmark: Benchmark,
    scale_factor: f64,
    options: &GeneratorOptions,
) -> Result<Vec<KeyRange>, Error> {
    validate_scale_factor(benchmark, options, scale_factor)?;
    Ok(generate::key_ranges(benchmark, scale_factor, options))
}

pub type TablePartRanges = Vec<(&'static str, Vec<std::ops::Range<u64>>)>;

/// The half-open source-row range each part of every table generates, in table order;
/// a table that does not split has its whole range in part 1 and empty ranges after.
pub fn part_ranges(
    benchmark: Benchmark,
    scale_factor: f64,
    parts: i32,
    options: &GeneratorOptions,
) -> Result<TablePartRanges, Error> {
    validate_scale_factor(benchmark, options, scale_factor)?;
    if parts < 1 {
        return Err(Error::InvalidParts(parts));
    }
    let seed = benchmark.resolve_seed(None)?;
    Ok(benchmark
        .tables()
        .iter()
        .map(|&table| {
            let ranges = if generate::splittable(benchmark, table, scale_factor) {
                generate::part_ranges(benchmark, table, scale_factor, parts, seed, options)
            } else {
                let mut whole =
                    generate::part_ranges(benchmark, table, scale_factor, 1, seed, options);
                whole.resize(parts as usize, 0..0);
                whole
            };
            (table, ranges)
        })
        .collect())
}

pub(crate) fn validate_options(
    benchmark: Benchmark,
    options: &GeneratorOptions,
) -> Result<(), Error> {
    match benchmark {
        Benchmark::Synthetic(id) => id.generator().check_options(options),
        Benchmark::Tpch | Benchmark::Tpcds => match options {
            GeneratorOptions::Default => Ok(()),
            other => Err(Error::OptionsMismatch {
                benchmark,
                options: other.kind(),
            }),
        },
    }
}

pub(crate) fn validate_scale_factor(
    benchmark: Benchmark,
    options: &GeneratorOptions,
    scale_factor: f64,
) -> Result<(), Error> {
    validate_scale_range(benchmark, options, scale_factor)?;
    validate_generation_floor(benchmark, scale_factor)?;
    validate_supplier_links(benchmark, None, scale_factor)
}

fn validate_generation_floor(benchmark: Benchmark, scale_factor: f64) -> Result<(), Error> {
    if benchmark == Benchmark::Tpcds && scale_factor < TPCDS_MIN_SCALE_FACTOR {
        return Err(Error::TpcdsScaleFactorTooSmall(scale_factor));
    }
    Ok(())
}

fn validate_scale_range(
    benchmark: Benchmark,
    options: &GeneratorOptions,
    scale_factor: f64,
) -> Result<(), Error> {
    validate_options(benchmark, options)?;
    if !scale_factor.is_finite() || scale_factor <= 0.0 {
        return Err(Error::InvalidScaleFactor(scale_factor));
    }
    if let Benchmark::Synthetic(id) = benchmark
        && !id.generator().valid_scale(scale_factor, options)
    {
        return Err(Error::InvalidScaleFactor(scale_factor));
    }
    if benchmark == Benchmark::Tpcds && scale_factor >= 1.0 && scale_factor.fract() != 0.0 {
        return Err(Error::NonIntegerScaleFactor(scale_factor));
    }
    Ok(())
}

pub(crate) fn validate_supplier_links(
    benchmark: Benchmark,
    table: Option<&str>,
    scale_factor: f64,
) -> Result<(), Error> {
    let linked = benchmark == Benchmark::Tpch || benchmark.name() == "tpch_skew";
    if !linked || table.is_some_and(|table| !matches!(table, "partsupp" | "lineitem")) {
        return Ok(());
    }
    let suppliers = tpch::supplier_count(scale_factor);
    if suppliers < 4 {
        return Err(Error::TooFewSuppliers {
            scale_factor,
            suppliers,
        });
    }
    Ok(())
}

pub(crate) struct Conformed {
    inner: BatchReader,
    schema: SchemaRef,
}

impl Conformed {
    pub(crate) fn schema_ref(&self) -> SchemaRef {
        self.schema.clone()
    }
}

impl Iterator for Conformed {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = match self.inner.next()? {
            Ok(batch) => batch,
            Err(error) => return Some(Err(error)),
        };
        let columns = batch
            .columns()
            .iter()
            .zip(self.schema.fields())
            .map(|(column, field)| {
                if column.data_type() == field.data_type() {
                    Ok(column.clone())
                } else {
                    cast(column, field.data_type())
                }
            })
            .collect::<Result<Vec<_>, _>>();
        Some(columns.and_then(|columns| RecordBatch::try_new(self.schema.clone(), columns)))
    }
}

impl RecordBatchReader for Conformed {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

pub(crate) fn conformed(
    benchmark: Benchmark,
    table: &str,
    scale_factor: f64,
    options: &GeneratorOptions,
    slice: &generate::Slice,
) -> Conformed {
    Conformed {
        inner: generate::batches(benchmark, table, scale_factor, slice),
        schema: generate::schema(benchmark, table, options),
    }
}

fn validated_table(request: &TableRequest) -> Result<(&'static str, u64), Error> {
    let TableRequest {
        benchmark,
        table,
        scale_factor,
        part,
        parts,
        seed,
        options,
    } = request;
    validate_scale_range(*benchmark, options, *scale_factor)?;
    validate_generation_floor(*benchmark, *scale_factor)?;
    if *parts < 1 || *part < 1 || part > parts {
        return Err(Error::InvalidPart {
            part: *part,
            parts: *parts,
        });
    }
    let table = benchmark.table(table)?;
    validate_supplier_links(*benchmark, Some(table), *scale_factor)?;
    Ok((table, benchmark.resolve_seed(*seed)?))
}

pub fn record_batches(request: &TableRequest) -> Result<BatchReader, Error> {
    let (table, seed) = validated_table(request)?;
    let slice = generate::part_slice(
        request.benchmark,
        table,
        request.scale_factor,
        request.part,
        request.parts,
        seed,
        &request.options,
    );
    Ok(Box::new(conformed(
        request.benchmark,
        table,
        request.scale_factor,
        &request.options,
        &slice,
    )))
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::DataType;

    use super::*;

    fn request(table: &str, scale_factor: f64, part: i32, parts: i32) -> TableRequest {
        TableRequest {
            benchmark: Benchmark::Tpch,
            table: table.to_owned(),
            scale_factor,
            part,
            parts,
            seed: None,
            options: GeneratorOptions::default(),
        }
    }

    fn row_count(request: &TableRequest) -> usize {
        record_batches(request)
            .unwrap()
            .map(|batch| batch.unwrap().num_rows())
            .sum()
    }

    #[test]
    fn tpch_row_counts_match_the_specification_at_scale_factor_one_hundredth() {
        let expected = [
            ("nation", 25),
            ("region", 5),
            ("part", 2_000),
            ("supplier", 100),
            ("partsupp", 8_000),
            ("customer", 1_500),
            ("orders", 15_000),
        ];
        for (table, rows) in expected {
            assert_eq!(row_count(&request(table, 0.01, 1, 1)), rows, "{table}");
        }
    }

    #[test]
    fn parts_partition_rows_without_overlap_or_loss() {
        for table in Benchmark::Tpch.tables() {
            let whole = row_count(&request(table, 0.01, 1, 1));
            let split: usize = (1..=4)
                .map(|part| row_count(&request(table, 0.01, part, 4)))
                .sum();
            assert_eq!(split, whole, "{table}");
        }
    }

    #[test]
    fn benchmark_and_table_names_are_case_insensitive() {
        assert_eq!("TPCH".parse::<Benchmark>(), Ok(Benchmark::Tpch));
        assert_eq!(row_count(&request("NATION", 1.0, 1, 1)), 25);
    }

    #[test]
    fn invalid_requests_are_rejected() {
        assert_eq!(
            "tpcx".parse::<Benchmark>(),
            Err(Error::UnknownBenchmark("tpcx".into()))
        );
        assert!(matches!(
            record_batches(&request("nope", 1.0, 1, 1)),
            Err(Error::UnknownTable { .. })
        ));
        for scale_factor in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            assert!(matches!(
                record_batches(&request("nation", scale_factor, 1, 1)),
                Err(Error::InvalidScaleFactor(_))
            ));
        }
        for (part, parts) in [(0, 1), (2, 1), (1, 0)] {
            assert_eq!(
                record_batches(&request("nation", 1.0, part, parts)).err(),
                Some(Error::InvalidPart { part, parts })
            );
        }
    }

    #[test]
    fn schemas_use_benchbox_types_and_match_the_streams() {
        for table in Benchmark::Tpch.tables() {
            let schema = table_schema(Benchmark::Tpch, table, &GeneratorOptions::Default).unwrap();
            let batches = record_batches(&request(table, 0.01, 1, 1)).unwrap();
            assert_eq!(batches.schema(), schema, "{table}");
            for batch in batches {
                assert_eq!(batch.unwrap().schema(), schema, "{table}");
            }
            for field in schema.fields() {
                assert!(
                    !matches!(
                        field.data_type(),
                        DataType::Int32 | DataType::Utf8View | DataType::LargeUtf8
                    ),
                    "{table}.{}",
                    field.name()
                );
                let nullable = matches!(field.name().as_str(), "n_comment" | "r_comment");
                assert_eq!(field.is_nullable(), nullable, "{}", field.name());
            }
        }
        let lineitem =
            table_schema(Benchmark::Tpch, "LINEITEM", &GeneratorOptions::Default).unwrap();
        assert_eq!(
            lineitem.field_with_name("l_quantity").unwrap().data_type(),
            &DataType::Decimal128(15, 2)
        );
        assert_eq!(
            lineitem.field_with_name("l_shipdate").unwrap().data_type(),
            &DataType::Date32
        );
        assert_eq!(
            lineitem.field_with_name("l_orderkey").unwrap().data_type(),
            &DataType::Int64
        );
    }

    #[test]
    fn row_counts_equal_the_generated_rows() {
        let counts = row_counts(Benchmark::Tpch, 0.01, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            counts.iter().map(|(table, _)| *table).collect::<Vec<_>>(),
            Benchmark::Tpch.tables()
        );
        for (table, rows) in counts {
            assert_eq!(
                rows as usize,
                row_count(&request(table, 0.01, 1, 1)),
                "{table}"
            );
        }
    }

    #[test]
    fn row_counts_match_the_published_scale_factor_one_cardinalities() {
        let counts = row_counts(Benchmark::Tpch, 1.0, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            counts,
            [
                ("nation", 25),
                ("region", 5),
                ("part", 200_000),
                ("supplier", 10_000),
                ("partsupp", 800_000),
                ("customer", 150_000),
                ("orders", 1_500_000),
                ("lineitem", 6_001_215),
            ]
        );
        assert_eq!(
            row_counts(Benchmark::Tpch, -1.0, &GeneratorOptions::Default),
            Err(Error::InvalidScaleFactor(-1.0))
        );
    }

    #[test]
    fn tpcds_schemas_use_benchbox_types_and_cover_every_stream() {
        assert_eq!(Benchmark::Tpcds.tables().len(), 24);
        for table in Benchmark::Tpcds.tables() {
            let schema = table_schema(Benchmark::Tpcds, table, &GeneratorOptions::Default).unwrap();
            let mut batches = record_batches(&TableRequest {
                benchmark: Benchmark::Tpcds,
                table: (*table).to_owned(),
                scale_factor: 1.0,
                part: 1,
                parts: 1,
                seed: None,
                options: GeneratorOptions::default(),
            })
            .unwrap();
            assert_eq!(batches.schema(), schema, "{table}");
            let batch = batches.next().unwrap().unwrap();
            assert_eq!(batch.schema(), schema, "{table}");
            for field in schema.fields() {
                assert!(
                    !matches!(
                        field.data_type(),
                        DataType::Int32 | DataType::Utf8View | DataType::LargeUtf8
                    ),
                    "{table}.{}",
                    field.name()
                );
            }
        }
        assert!(matches!(
            table_schema(
                Benchmark::Tpcds,
                "dbgen_version",
                &GeneratorOptions::Default
            ),
            Err(Error::UnknownTable { .. })
        ));
    }

    #[test]
    fn tpcds_upstream_field_names_equal_the_target_names() {
        for table in Benchmark::Tpcds.tables() {
            let upstream =
                generate::batches(Benchmark::Tpcds, table, 1.0, &generate::Slice::Tpcds(1..=1))
                    .schema();
            let names: Vec<_> = upstream
                .fields()
                .iter()
                .map(|field| field.name().replace("s_tax_precentage", "s_tax_percentage"))
                .collect();
            let target: Vec<_> =
                generate::schema(Benchmark::Tpcds, table, &GeneratorOptions::Default)
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect();
            assert_eq!(names, target, "{table}");
        }
    }

    #[test]
    fn tpcds_row_counts_stop_when_cancelled() {
        let cancelled = AtomicBool::new(true);
        assert_eq!(
            row_counts_cancellable(
                Benchmark::Tpcds,
                1.0,
                &GeneratorOptions::Default,
                NonZeroUsize::new(2),
                &cancelled
            ),
            Err(Error::Cancelled)
        );
        assert_eq!(
            row_counts_cancellable(
                Benchmark::Tpcds,
                0.01,
                &GeneratorOptions::Default,
                NonZeroUsize::new(2),
                &cancelled
            ),
            Err(Error::Cancelled)
        );
    }

    #[test]
    fn tpcds_scale_factors_of_one_or_more_must_be_whole_numbers() {
        for scale_factor in [1.5, 2.5, 10.000001] {
            assert_eq!(
                row_counts(Benchmark::Tpcds, scale_factor, &GeneratorOptions::Default),
                Err(Error::NonIntegerScaleFactor(scale_factor))
            );
            assert_eq!(
                table_scales(Benchmark::Tpcds, scale_factor, &GeneratorOptions::Default),
                Err(Error::NonIntegerScaleFactor(scale_factor))
            );
            assert!(matches!(
                key_ranges(Benchmark::Tpcds, scale_factor, &GeneratorOptions::Default),
                Err(Error::NonIntegerScaleFactor(_))
            ));
            assert!(matches!(
                record_batches(&TableRequest {
                    benchmark: Benchmark::Tpcds,
                    table: "item".into(),
                    scale_factor,
                    part: 1,
                    parts: 1,
                    seed: None,
                    options: GeneratorOptions::default(),
                }),
                Err(Error::NonIntegerScaleFactor(_))
            ));
        }
        for scale_factor in [0.29, 2.0] {
            assert!(row_counts(Benchmark::Tpcds, scale_factor, &GeneratorOptions::Default).is_ok());
        }
        assert!(row_counts(Benchmark::Tpch, 1.5, &GeneratorOptions::Default).is_ok());
    }

    #[test]
    fn tpcds_scale_factors_below_the_floor_are_refused_everywhere() {
        for scale_factor in [
            1e-9, 0.001, 0.002, 0.003, 0.004, 0.005, 0.006, 0.007, 0.008, 0.0089,
        ] {
            assert_eq!(
                row_counts(Benchmark::Tpcds, scale_factor, &GeneratorOptions::Default),
                Err(Error::TpcdsScaleFactorTooSmall(scale_factor))
            );
            assert_eq!(
                table_scales(Benchmark::Tpcds, scale_factor, &GeneratorOptions::Default),
                Err(Error::TpcdsScaleFactorTooSmall(scale_factor))
            );
            assert!(matches!(
                record_batches(&TableRequest {
                    benchmark: Benchmark::Tpcds,
                    table: "date_dim".into(),
                    scale_factor,
                    part: 1,
                    parts: 1,
                    seed: None,
                    options: GeneratorOptions::default(),
                }),
                Err(Error::TpcdsScaleFactorTooSmall(_))
            ));
        }
        assert!(
            row_counts(
                Benchmark::Tpcds,
                TPCDS_MIN_SCALE_FACTOR,
                &GeneratorOptions::Default
            )
            .is_ok()
        );
        assert!(row_counts(Benchmark::Tpch, 0.001, &GeneratorOptions::Default).is_ok());
    }

    #[test]
    fn tpcds_generation_accepts_fractional_scale_factors() {
        for scale_factor in [0.5, 0.01, 0.999] {
            for table in ["item", "customer", "store_returns"] {
                let mut reader = record_batches(&TableRequest {
                    benchmark: Benchmark::Tpcds,
                    table: table.into(),
                    scale_factor,
                    part: 1,
                    parts: 1,
                    seed: None,
                    options: GeneratorOptions::default(),
                })
                .unwrap();
                assert!(reader.next().unwrap().unwrap().num_rows() > 0);
            }
            assert!(row_counts(Benchmark::Tpcds, scale_factor, &GeneratorOptions::Default).is_ok());
            assert!(key_ranges(Benchmark::Tpcds, scale_factor, &GeneratorOptions::Default).is_ok());
        }
    }

    #[test]
    fn tpcds_active_locations_follow_the_dsqgen_values() {
        let found: Vec<(u64, u64, u64)> = [0.01, 0.5, 1.0, 10.0, 100.0, 1000.0, 3000.0]
            .into_iter()
            .map(|scale_factor| {
                let active = active_locations(Benchmark::Tpcds, scale_factor).unwrap();
                (active.cities, active.counties, active.states)
            })
            .collect();
        assert_eq!(
            found,
            [
                (1, 1, 1),
                (1, 1, 1),
                (2, 1, 1),
                (6, 3, 3),
                (18, 9, 9),
                (54, 27, 21),
                (90, 45, 29)
            ]
        );
        assert_eq!(
            active_locations(Benchmark::Tpch, 1.0),
            Err(Error::NoActiveLocations(Benchmark::Tpch))
        );
        assert!(active_locations(Benchmark::Tpcds, 1.5).is_err());
    }

    #[test]
    fn tpcds_subscale_model_matches_the_patched_dsdgen_row_counts() {
        let scales = table_scales(Benchmark::Tpcds, 0.01, &GeneratorOptions::Default).unwrap();
        let find = |table: &str| *scales.iter().find(|scale| scale.table == table).unwrap();
        assert_eq!(find("store").source_rows, 1);
        assert_eq!(find("customer").source_rows, 1_000);
        assert_eq!(find("customer_demographics").source_rows, 19_208);
        assert_eq!(find("date_dim").source_rows, 73_049);
        assert_eq!(find("store_sales").source_rows, 2_400);
        assert_eq!(find("inventory").source_rows, 23_490);
        let counts: std::collections::HashMap<_, _> =
            row_counts(Benchmark::Tpcds, 0.01, &GeneratorOptions::Default)
                .unwrap()
                .into_iter()
                .collect();
        assert_eq!(counts["store_sales"], 28_810);
        assert_eq!(counts["store_returns"], 2_829);
        let reasons: Vec<u64> = [0.01, 0.1, 0.5, 1.0]
            .into_iter()
            .map(|scale_factor| {
                table_scales(Benchmark::Tpcds, scale_factor, &GeneratorOptions::Default)
                    .unwrap()
                    .iter()
                    .find(|scale| scale.table == "reason")
                    .unwrap()
                    .source_rows
            })
            .collect();
        assert_eq!(reasons, [1, 7, 37, 75]);
    }

    #[test]
    fn tpcds_row_counts_match_the_published_scale_factor_one_cardinalities() {
        let counts: std::collections::HashMap<_, _> =
            row_counts(Benchmark::Tpcds, 1.0, &GeneratorOptions::Default)
                .unwrap()
                .into_iter()
                .collect();
        for (table, rows) in [
            ("call_center", 6),
            ("catalog_page", 11_718),
            ("catalog_returns", 144_067),
            ("catalog_sales", 1_441_548),
            ("customer", 100_000),
            ("customer_address", 50_000),
            ("customer_demographics", 1_920_800),
            ("date_dim", 73_049),
            ("household_demographics", 7_200),
            ("income_band", 20),
            ("inventory", 11_745_000),
            ("item", 18_000),
            ("promotion", 300),
            ("reason", 75),
            ("ship_mode", 20),
            ("store", 12),
            ("store_returns", 287_514),
            ("store_sales", 2_880_404),
            ("time_dim", 86_400),
            ("warehouse", 5),
            ("web_page", 60),
            ("web_returns", 71_763),
            ("web_sales", 719_384),
            ("web_site", 30),
        ] {
            assert_eq!(counts[table], rows, "{table}");
        }
    }

    #[test]
    fn key_ranges_cover_dimension_keys_and_order_numbers() {
        let ranges = key_ranges(Benchmark::Tpcds, 1.0, &GeneratorOptions::Default).unwrap();
        let find = |table: &str, column: &str| {
            *ranges
                .iter()
                .find(|range| range.table == table && range.column == column)
                .unwrap()
        };
        assert_eq!(find("item", "i_item_sk").max, 18_000);
        assert_eq!(find("time_dim", "t_time_sk").min, 0);
        assert_eq!(find("date_dim", "d_date_sk").min, 2_415_022);
        let tpch = key_ranges(Benchmark::Tpch, 1.0, &GeneratorOptions::Default).unwrap();
        let orders = tpch
            .iter()
            .find(|range| range.column == "o_orderkey")
            .unwrap();
        assert_eq!((orders.min, orders.max), (1, 6_000_000));
    }
}
