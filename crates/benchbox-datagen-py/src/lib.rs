//! Python bindings for benchbox-datagen, exposed as the `benchbox_datagen._native` module.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use benchbox_datagen_core::{
    Benchmark, Compression, DsqgenQueryRequest, Error, FileStats, GeneratorOptions, ObtFormat,
    OutputRequest, QueryRequest, ReleasedContracts, SkewDistribution, SkewPreset, SourceFile,
    StreamsRequest, TPCDS_OBT, TableRequest, TemplateSource, TpcdsObtOptions, TpchSkewOptions,
    TsbsDevopsOptions, VectorSearchOptions, active_locations,
    generate_query as core_generate_query, generate_streams, generate_tpcds_query, key_ranges,
    output_contract as core_output_contract, output_contract_manifest as core_manifest,
    output_contracts, part_ranges, record_batches, released_output_contracts as core_released,
    row_counts_cancellable, source_files_benchmark, table_scales, tpcdi_row_counts,
    write_benchmark_cancellable, write_parts_cancellable, write_refresh_sets,
    write_tables_cancellable, write_tpcdi_source_files, write_tpcds_obt_source_files,
};
use pyo3::exceptions::{PyOSError, PyOverflowError, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict};
use pyo3_arrow::PyRecordBatchReader;

const SIGNAL_POLL: Duration = Duration::from_millis(20);

fn value_error(error: Error) -> PyErr {
    PyValueError::new_err(error.to_string())
}

fn seed_value(seed: Option<&Bound<'_, PyAny>>) -> PyResult<Option<u64>> {
    seed.map(|seed| {
        seed.extract::<u64>().map_err(|error| {
            if error.is_instance_of::<PyOverflowError>(seed.py()) {
                PyValueError::new_err("seed must be between 0 and 2**64 - 1")
            } else {
                error
            }
        })
    })
    .transpose()
}

fn compression_spec(
    spec: Option<&Bound<'_, PyAny>>,
) -> PyResult<(Option<Compression>, Option<i32>)> {
    let parse = |name: &str| {
        name.parse::<Compression>()
            .map_err(|error| PyValueError::new_err(error.to_string()))
    };
    let Some(spec) = spec else {
        return Ok((None, None));
    };
    if let Ok(name) = spec.extract::<String>() {
        return Ok((Some(parse(&name)?), None));
    }
    let Ok(dict) = spec.cast::<PyDict>() else {
        return Err(PyValueError::new_err(
            "compression must be a codec name or a {'codec': ..., 'level': ...} dict",
        ));
    };
    let mut codec = None;
    let mut level = None;
    for (key, value) in dict.iter() {
        match key.extract::<String>()?.as_str() {
            "codec" => codec = Some(parse(&value.extract::<String>()?)?),
            "level" if !value.is_instance_of::<PyBool>() => level = Some(value.extract::<i32>()?),
            "level" => {
                return Err(PyValueError::new_err(
                    "compression level must be an integer",
                ));
            }
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown compression key {other:?}; supported: codec, level"
                )));
            }
        }
    }
    let codec = codec.ok_or_else(|| PyValueError::new_err("compression dict needs a 'codec'"))?;
    Ok((Some(codec), level))
}

fn invalid_option(benchmark: Benchmark, option: &str, message: impl Into<String>) -> PyErr {
    value_error(Error::InvalidOption {
        benchmark: benchmark.name(),
        option: option.to_owned(),
        message: message.into(),
    })
}

fn option_float(benchmark: Benchmark, name: &str, value: &Bound<'_, PyAny>) -> PyResult<f64> {
    if value.is_instance_of::<PyBool>() {
        return Err(invalid_option(
            benchmark,
            name,
            "must be a number, got a bool",
        ));
    }
    value
        .extract::<f64>()
        .map_err(|_| invalid_option(benchmark, name, "must be a number"))
}

fn option_flag(benchmark: Benchmark, name: &str, value: &Bound<'_, PyAny>) -> PyResult<bool> {
    value
        .extract::<bool>()
        .map_err(|_| invalid_option(benchmark, name, "must be a bool"))
}

fn option_count(benchmark: Benchmark, name: &str, value: &Bound<'_, PyAny>) -> PyResult<u64> {
    if value.is_instance_of::<PyBool>() {
        return Err(invalid_option(
            benchmark,
            name,
            "must be an integer, got a bool",
        ));
    }
    value
        .extract::<u64>()
        .map_err(|_| invalid_option(benchmark, name, "must be a non-negative integer"))
}

fn option_text(benchmark: Benchmark, name: &str, value: &Bound<'_, PyAny>) -> PyResult<String> {
    value
        .extract::<String>()
        .map_err(|_| invalid_option(benchmark, name, "must be a string"))
}

fn option_start_micros(
    benchmark: Benchmark,
    name: &str,
    value: &Bound<'_, PyAny>,
) -> PyResult<i64> {
    let py = value.py();
    let datetime_type = py.import("datetime")?.getattr("datetime")?;
    let datetime = if let Ok(text) = value.extract::<String>() {
        datetime_type
            .call_method1("fromisoformat", (text.trim(),))
            .map_err(|_| {
                invalid_option(
                    benchmark,
                    name,
                    format!("{text:?} is not an ISO 8601 date or datetime"),
                )
            })?
    } else if value.is_instance(&datetime_type)? {
        value.clone()
    } else {
        return Err(invalid_option(
            benchmark,
            name,
            "must be an ISO 8601 string or a datetime",
        ));
    };
    let field = |attribute: &str| datetime.getattr(attribute)?.extract::<i64>();
    Ok(TsbsDevopsOptions::civil_micros(
        field("year")?,
        field("month")?,
        field("day")?,
        field("hour")?,
        field("minute")?,
        field("second")?,
        field("microsecond")?,
    ))
}

fn tpch_skew_options(
    benchmark: Benchmark,
    items: &[(String, Bound<'_, PyAny>)],
) -> PyResult<TpchSkewOptions> {
    let mut options = TpchSkewOptions::custom();
    if let Some((_, value)) = items.iter().find(|(name, _)| name == "preset") {
        let name = option_text(benchmark, "preset", value)?;
        let preset = SkewPreset::from_name(&name).ok_or_else(|| {
            invalid_option(
                benchmark,
                "preset",
                format!(
                    "unknown preset {name:?}; supported: none, light, moderate, heavy, extreme, realistic"
                ),
            )
        })?;
        options = TpchSkewOptions::preset(preset);
    }
    for (name, value) in items {
        if name == "preset" {
            continue;
        }
        if name == "distribution_type" {
            let text = option_text(benchmark, name, value)?;
            options.distribution = SkewDistribution::from_name(&text).ok_or_else(|| {
                invalid_option(
                    benchmark,
                    name,
                    format!(
                        "unknown distribution {text:?}; supported: zipfian, normal, exponential, uniform"
                    ),
                )
            })?;
        } else if let Some(field) = options.float_option_mut(name) {
            *field = option_float(benchmark, name, value)?;
        } else if let Some(field) = options.flag_option_mut(name) {
            *field = option_flag(benchmark, name, value)?;
        } else {
            return Err(invalid_option(benchmark, name, "unknown option"));
        }
    }
    Ok(options)
}

fn generator_options(
    benchmark: Benchmark,
    options: Option<&Bound<'_, PyDict>>,
) -> PyResult<GeneratorOptions> {
    let Some(options) = options else {
        return Ok(GeneratorOptions::Default);
    };
    let mut items = Vec::with_capacity(options.len());
    for (key, value) in options.iter() {
        let name = key
            .extract::<String>()
            .map_err(|_| PyValueError::new_err("option names must be strings"))?;
        items.push((name, value));
    }
    if items.is_empty() {
        return Ok(GeneratorOptions::Default);
    }
    match benchmark.name() {
        "tpch_skew" => tpch_skew_options(benchmark, &items).map(GeneratorOptions::TpchSkew),
        "vector_search" => {
            let mut parsed = VectorSearchOptions::default();
            for (name, value) in &items {
                match name.as_str() {
                    "dimensions" => {
                        parsed.dimensions = option_count(benchmark, name, value)?
                            .try_into()
                            .map_err(|_| invalid_option(benchmark, name, "is too large"))?;
                    }
                    _ => return Err(invalid_option(benchmark, name, "unknown option")),
                }
            }
            Ok(GeneratorOptions::VectorSearch(parsed))
        }
        "tsbs_devops" => {
            let mut parsed = TsbsDevopsOptions::default();
            for (name, value) in &items {
                match name.as_str() {
                    "num_hosts" => parsed.num_hosts = Some(option_count(benchmark, name, value)?),
                    "duration_days" => parsed.duration_days = option_count(benchmark, name, value)?,
                    "interval_seconds" => {
                        parsed.interval_seconds = option_count(benchmark, name, value)?;
                    }
                    "start_time" => {
                        parsed.start_micros = option_start_micros(benchmark, name, value)?
                    }
                    _ => return Err(invalid_option(benchmark, name, "unknown option")),
                }
            }
            Ok(GeneratorOptions::TsbsDevops(parsed))
        }
        _ => Err(invalid_option(
            benchmark,
            &items[0].0,
            "this benchmark takes no options",
        )),
    }
}

#[pyclass(frozen, module = "benchbox_datagen._native")]
struct TableStream {
    reader: Py<PyRecordBatchReader>,
}

#[pymethods]
impl TableStream {
    #[pyo3(signature = (requested_schema = None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.reader
            .bind(py)
            .call_method1("__arrow_c_stream__", (requested_schema,))
    }
}

#[pyfunction]
#[pyo3(signature = (benchmark, table, scale_factor, part = 1, parts = 1, seed = None, options = None))]
#[allow(clippy::too_many_arguments)]
fn generate_table(
    py: Python<'_>,
    benchmark: &str,
    table: &str,
    scale_factor: f64,
    part: i32,
    parts: i32,
    seed: Option<&Bound<'_, PyAny>>,
    options: Option<&Bound<'_, PyDict>>,
) -> PyResult<TableStream> {
    let seed = seed_value(seed)?;
    let benchmark = benchmark.parse::<Benchmark>().map_err(value_error)?;
    let request = TableRequest {
        benchmark,
        table: table.to_owned(),
        scale_factor,
        part,
        parts,
        seed,
        options: generator_options(benchmark, options)?,
    };
    let reader = PyRecordBatchReader::new(record_batches(&request).map_err(value_error)?);
    Ok(TableStream {
        reader: Py::new(py, reader)?,
    })
}

#[pyfunction]
fn table_names(benchmark: &str) -> PyResult<Vec<&'static str>> {
    Ok(benchmark
        .parse::<Benchmark>()
        .map_err(value_error)?
        .tables()
        .to_vec())
}

#[pyclass(frozen, module = "benchbox_datagen._native", get_all)]
struct FileStat {
    table: String,
    path: String,
    rows: u64,
    bytes: u64,
}

#[pymethods]
impl FileStat {
    fn __repr__(&self) -> String {
        format!(
            "FileStat(table={:?}, path={:?}, rows={}, bytes={})",
            self.table, self.path, self.rows, self.bytes
        )
    }
}

impl From<FileStats> for FileStat {
    fn from(stats: FileStats) -> Self {
        Self {
            table: stats.table.to_owned(),
            path: stats.path.to_string_lossy().into_owned(),
            rows: stats.rows,
            bytes: stats.bytes,
        }
    }
}

#[pyfunction]
#[pyo3(signature = (benchmark, scale_factor, output_dir, format = "parquet", compression = None, threads = None, parts = 1, seed = None, options = None, tables = None, part = None))]
#[allow(clippy::too_many_arguments)]
fn write_tables(
    py: Python<'_>,
    benchmark: &str,
    scale_factor: f64,
    output_dir: PathBuf,
    format: &str,
    compression: Option<&Bound<'_, PyAny>>,
    threads: Option<usize>,
    parts: i32,
    seed: Option<&Bound<'_, PyAny>>,
    options: Option<&Bound<'_, PyDict>>,
    tables: Option<Vec<String>>,
    part: Option<&Bound<'_, PyAny>>,
) -> PyResult<Vec<FileStat>> {
    let selection = part_selection(part)?;
    let seed = seed_value(seed)?;
    let threads = non_zero_threads(threads)?;
    let (codec, level) = compression_spec(compression)?;
    let benchmark = benchmark.parse::<Benchmark>().map_err(value_error)?;
    let request = OutputRequest {
        benchmark,
        scale_factor,
        format: format.parse().map_err(value_error)?,
        compression: codec,
        compression_level: level,
        threads,
        parts,
        seed,
        options: generator_options(benchmark, options)?,
        output_dir,
    };
    let cancel = Arc::new(AtomicBool::new(false));
    let worker = {
        let cancel = Arc::clone(&cancel);
        thread::spawn(move || match (selection, tables) {
            (Some(selection), tables) => {
                write_parts_cancellable(&request, tables.as_deref(), &selection, &cancel)
            }
            (None, Some(tables)) => write_tables_cancellable(&request, &tables, &cancel),
            (None, None) => write_benchmark_cancellable(&request, &cancel),
        })
    };
    while !worker.is_finished() {
        py.detach(|| thread::sleep(SIGNAL_POLL));
        if let Err(signal) = py.check_signals() {
            cancel.store(true, Ordering::Relaxed);
            let _ = py.detach(|| worker.join());
            return Err(signal);
        }
    }
    let outcome = worker
        .join()
        .map_err(|_| PyRuntimeError::new_err("the writer thread panicked"))?;
    let stats = outcome.map_err(|error| match error {
        Error::Write(message) => PyOSError::new_err(message),
        Error::Encode(message) => PyRuntimeError::new_err(message),
        Error::Cancelled => PyRuntimeError::new_err(error.to_string()),
        other => value_error(other),
    })?;
    Ok(stats.into_iter().map(FileStat::from).collect())
}

fn part_selection(part: Option<&Bound<'_, PyAny>>) -> PyResult<Option<Vec<i32>>> {
    let Some(part) = part.filter(|part| !part.is_none()) else {
        return Ok(None);
    };
    if let Ok(single) = part.extract::<i32>() {
        return Ok(Some(vec![single]));
    }
    part.extract::<Vec<i32>>()
        .map(Some)
        .map_err(|_| PyTypeError::new_err("part must be an int or a sequence of ints"))
}

fn non_zero_threads(threads: Option<usize>) -> PyResult<Option<NonZeroUsize>> {
    threads
        .map(|count| {
            NonZeroUsize::new(count)
                .ok_or_else(|| PyValueError::new_err("threads must be at least 1"))
        })
        .transpose()
}

#[pyfunction(name = "row_counts")]
#[pyo3(signature = (benchmark, scale_factor, threads = None, options = None))]
fn row_counts_py<'py>(
    py: Python<'py>,
    benchmark: &str,
    scale_factor: f64,
    threads: Option<usize>,
    options: Option<&Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyDict>> {
    let source_files = source_files_benchmark(benchmark);
    if source_files == Some(TPCDS_OBT) {
        return Err(PyValueError::new_err(format!(
            "{TPCDS_OBT} has no row counts; use write_source_files"
        )));
    }
    let benchmark = if source_files.is_some() {
        None
    } else {
        Some(benchmark.parse::<Benchmark>().map_err(value_error)?)
    };
    let threads = non_zero_threads(threads)?;
    let options = match benchmark {
        Some(benchmark) => generator_options(benchmark, options)?,
        None if options.is_none_or(|options| options.is_empty()) => GeneratorOptions::Default,
        None => return Err(PyValueError::new_err("tpcdi takes no options")),
    };
    let cancel = Arc::new(AtomicBool::new(false));
    let worker = {
        let cancel = Arc::clone(&cancel);
        thread::spawn(move || match benchmark {
            Some(benchmark) => {
                row_counts_cancellable(benchmark, scale_factor, &options, threads, &cancel).map(
                    |counts| {
                        counts
                            .into_iter()
                            .map(|(table, rows)| (table.to_owned(), rows))
                            .collect::<Vec<_>>()
                    },
                )
            }
            None => tpcdi_row_counts(scale_factor, threads, &cancel),
        })
    };
    while !worker.is_finished() {
        py.detach(|| thread::sleep(SIGNAL_POLL));
        if let Err(signal) = py.check_signals() {
            cancel.store(true, Ordering::Relaxed);
            let _ = py.detach(|| worker.join());
            return Err(signal);
        }
    }
    let counts = worker
        .join()
        .map_err(|_| PyRuntimeError::new_err("the row counting thread panicked"))?
        .map_err(|error| match error {
            Error::Cancelled => PyRuntimeError::new_err(error.to_string()),
            other => value_error(other),
        })?;
    let result = PyDict::new(py);
    for (table, rows) in counts {
        result.set_item(table, rows)?;
    }
    Ok(result)
}

fn obt_option_error(option: &str, message: &str) -> PyErr {
    value_error(Error::InvalidOption {
        benchmark: TPCDS_OBT,
        option: option.to_owned(),
        message: message.to_owned(),
    })
}

fn tpcds_obt_options(options: Option<&Bound<'_, PyDict>>) -> PyResult<TpcdsObtOptions> {
    let mut parsed = TpcdsObtOptions::default();
    let Some(options) = options else {
        return Ok(parsed);
    };
    for (key, value) in options.iter() {
        let name = key
            .extract::<String>()
            .map_err(|_| PyValueError::new_err("option names must be strings"))?;
        let text = |option: &str| {
            value
                .extract::<String>()
                .map_err(|_| obt_option_error(option, "must be a string"))
        };
        match name.as_str() {
            "dimension_mode" => parsed.dimension_mode = text(&name)?,
            "channels" => {
                parsed.channels = value
                    .extract::<Vec<String>>()
                    .map_err(|_| obt_option_error(&name, "must be a list of channel names"))?;
            }
            "format" => parsed.format = text(&name)?.parse::<ObtFormat>().map_err(value_error)?,
            "compression" => {
                parsed.compression = text(&name)?
                    .parse::<Compression>()
                    .map_err(|error| obt_option_error(&name, &error.to_string()))?;
            }
            "discard_output" => {
                if value.is_instance_of::<PyBool>() {
                    parsed.discard_output = value.extract::<bool>()?;
                } else {
                    return Err(obt_option_error(&name, "must be a bool"));
                }
            }
            _ => return Err(obt_option_error(&name, "unknown option")),
        }
    }
    Ok(parsed)
}

enum SourceFilesJob {
    Tpcdi,
    TpcdsObt(TpcdsObtOptions),
}

#[pyfunction]
#[pyo3(signature = (benchmark, scale_factor, output_dir, threads = None, options = None))]
fn write_source_files(
    py: Python<'_>,
    benchmark: &str,
    scale_factor: f64,
    output_dir: PathBuf,
    threads: Option<usize>,
    options: Option<&Bound<'_, PyDict>>,
) -> PyResult<Vec<FileStat>> {
    let Some(name) = source_files_benchmark(benchmark) else {
        return Err(PyValueError::new_err(format!(
            "{benchmark} has no source files; supported: {}, {TPCDS_OBT}; use write_tables for tables",
            benchbox_datagen_core::TPCDI
        )));
    };
    let job = if name == TPCDS_OBT {
        SourceFilesJob::TpcdsObt(tpcds_obt_options(options)?)
    } else if options.is_none_or(|options| options.is_empty()) {
        SourceFilesJob::Tpcdi
    } else {
        return Err(PyValueError::new_err("tpcdi takes no options"));
    };
    let threads = non_zero_threads(threads)?;
    let cancel = Arc::new(AtomicBool::new(false));
    let worker = {
        let cancel = Arc::clone(&cancel);
        let output_dir = output_dir.clone();
        thread::spawn(move || match job {
            SourceFilesJob::Tpcdi => {
                write_tpcdi_source_files(scale_factor, &output_dir, threads, &cancel)
            }
            SourceFilesJob::TpcdsObt(options) => {
                write_tpcds_obt_source_files(scale_factor, &output_dir, &options, threads, &cancel)
            }
        })
    };
    while !worker.is_finished() {
        py.detach(|| thread::sleep(SIGNAL_POLL));
        if let Err(signal) = py.check_signals() {
            cancel.store(true, Ordering::Relaxed);
            let _ = py.detach(|| worker.join());
            return Err(signal);
        }
    }
    let files = worker
        .join()
        .map_err(|_| PyRuntimeError::new_err("the source file writer thread panicked"))?
        .map_err(|error| match error {
            Error::Write(message) => PyOSError::new_err(message),
            Error::Encode(message) => PyRuntimeError::new_err(message),
            Error::Cancelled => PyRuntimeError::new_err(error.to_string()),
            other => value_error(other),
        })?;
    Ok(files
        .into_iter()
        .map(|file| source_file_stat(&output_dir, file))
        .collect())
}

fn source_file_stat(output_dir: &std::path::Path, file: SourceFile) -> FileStat {
    FileStat {
        table: file.table,
        path: output_dir.join(&file.path).to_string_lossy().into_owned(),
        rows: file.rows,
        bytes: file.bytes,
    }
}

#[pyfunction]
#[pyo3(signature = (benchmark, scale_factor, output_dir, sets = 1, rng_seed = None))]
fn write_refresh(
    py: Python<'_>,
    benchmark: &str,
    scale_factor: f64,
    output_dir: PathBuf,
    sets: i32,
    rng_seed: Option<i32>,
) -> PyResult<Vec<FileStat>> {
    let benchmark = benchmark.parse::<Benchmark>().map_err(value_error)?;
    let cancel = Arc::new(AtomicBool::new(false));
    let worker = {
        let cancel = Arc::clone(&cancel);
        thread::spawn(move || {
            write_refresh_sets(
                benchmark,
                scale_factor,
                sets,
                rng_seed,
                &output_dir,
                &cancel,
            )
        })
    };
    while !worker.is_finished() {
        py.detach(|| thread::sleep(SIGNAL_POLL));
        if let Err(signal) = py.check_signals() {
            cancel.store(true, Ordering::Relaxed);
            let _ = py.detach(|| worker.join());
            return Err(signal);
        }
    }
    let stats = worker
        .join()
        .map_err(|_| PyRuntimeError::new_err("the refresh writer thread panicked"))?
        .map_err(|error| match error {
            Error::Write(message) => PyOSError::new_err(message),
            Error::Cancelled => PyRuntimeError::new_err(error.to_string()),
            other => value_error(other),
        })?;
    Ok(stats.into_iter().map(FileStat::from).collect())
}

#[pyfunction(name = "table_scales")]
#[pyo3(signature = (benchmark, scale_factor, options = None))]
fn table_scales_py<'py>(
    py: Python<'py>,
    benchmark: &str,
    scale_factor: f64,
    options: Option<&Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyDict>> {
    let benchmark = benchmark.parse::<Benchmark>().map_err(value_error)?;
    let options = generator_options(benchmark, options)?;
    let scales = py
        .detach(|| table_scales(benchmark, scale_factor, &options))
        .map_err(value_error)?;
    let result = PyDict::new(py);
    for scale in scales {
        let entry = PyDict::new(py);
        entry.set_item("id_count", scale.id_count)?;
        entry.set_item("source_rows", scale.source_rows)?;
        result.set_item(scale.table, entry)?;
    }
    Ok(result)
}

#[pyfunction(name = "active_locations")]
fn active_locations_py<'py>(
    py: Python<'py>,
    benchmark: &str,
    scale_factor: f64,
) -> PyResult<Bound<'py, PyDict>> {
    let benchmark = benchmark.parse::<Benchmark>().map_err(value_error)?;
    let active = py
        .detach(|| active_locations(benchmark, scale_factor))
        .map_err(value_error)?;
    let result = PyDict::new(py);
    result.set_item("active_cities", active.cities)?;
    result.set_item("active_counties", active.counties)?;
    result.set_item("active_states", active.states)?;
    Ok(result)
}

#[pyfunction(name = "key_ranges")]
#[pyo3(signature = (benchmark, scale_factor, options = None))]
fn key_ranges_py<'py>(
    py: Python<'py>,
    benchmark: &str,
    scale_factor: f64,
    options: Option<&Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyDict>> {
    let benchmark = benchmark.parse::<Benchmark>().map_err(value_error)?;
    let options = generator_options(benchmark, options)?;
    let ranges = py
        .detach(|| key_ranges(benchmark, scale_factor, &options))
        .map_err(value_error)?;
    let result = PyDict::new(py);
    for range in ranges {
        let table = match result.get_item(range.table)? {
            Some(table) => table.cast_into::<PyDict>()?,
            None => {
                let table = PyDict::new(py);
                result.set_item(range.table, &table)?;
                table
            }
        };
        table.set_item(range.column, (range.min, range.max))?;
    }
    Ok(result)
}

#[pyfunction(name = "part_ranges")]
#[pyo3(signature = (benchmark, scale_factor, parts, options = None))]
fn part_ranges_py<'py>(
    py: Python<'py>,
    benchmark: &str,
    scale_factor: f64,
    parts: i32,
    options: Option<&Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyDict>> {
    let benchmark = benchmark.parse::<Benchmark>().map_err(value_error)?;
    let options = generator_options(benchmark, options)?;
    let tables = py
        .detach(|| part_ranges(benchmark, scale_factor, parts, &options))
        .map_err(value_error)?;
    let result = PyDict::new(py);
    for (table, ranges) in tables {
        let ranges: Vec<(u64, u64)> = ranges.into_iter().map(|r| (r.start, r.end)).collect();
        result.set_item(table, ranges)?;
    }
    Ok(result)
}

fn distribution_bytes(source: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(bytes) = source.extract::<Vec<u8>>() {
        return Ok(bytes);
    }
    Ok(source.extract::<String>()?.into_bytes())
}

#[pyfunction]
#[pyo3(signature = (benchmark, query, template_text, distributions_text, scale_factor, seed = None, stream = None, default_params = false, dialect_text = None, parameters = None, permutation = None))]
#[allow(clippy::too_many_arguments)]
fn generate_query<'py>(
    py: Python<'py>,
    benchmark: &str,
    query: &str,
    template_text: &str,
    distributions_text: &Bound<'py, PyAny>,
    scale_factor: f64,
    seed: Option<i64>,
    stream: Option<u32>,
    default_params: bool,
    dialect_text: Option<&str>,
    parameters: Option<Vec<(String, String)>>,
    permutation: Option<u32>,
) -> PyResult<Bound<'py, PyAny>> {
    match benchmark {
        "tpch" => {
            if permutation.is_some() {
                return Err(PyValueError::new_err(
                    "qgen -p stream permutation is not supported; BenchBox computes TPC-H stream order in Python",
                ));
            }
            let distributions = distributions_text.extract::<String>()?;
            let generated = core_generate_query(&QueryRequest {
                query,
                template: template_text,
                distributions: &distributions,
                scale_factor,
                seed,
                stream,
                default_params,
            })
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
            Ok((generated.text, generated.params)
                .into_pyobject(py)?
                .into_any())
        }
        "tpcds" => {
            if permutation.is_some() {
                return Err(PyValueError::new_err(
                    "permutation is not supported for tpcds query generation",
                ));
            }
            if default_params {
                return Err(PyValueError::new_err(
                    "default_params is not supported for tpcds query generation",
                ));
            }
            let dialect = dialect_text.ok_or_else(|| {
                PyValueError::new_err("dialect_text is required for tpcds query generation")
            })?;
            let distributions = distribution_bytes(distributions_text)?;
            let generated = generate_tpcds_query(&DsqgenQueryRequest {
                query,
                template: template_text,
                template_name: None,
                dialect,
                distributions: &distributions,
                scale_factor,
                seed,
                stream,
                parameters: parameters.as_deref(),
            })
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
            let params = PyDict::new(py);
            for (name, value) in generated.parameters {
                params.set_item(name, value)?;
            }
            Ok((generated.text, params, generated.wrapped)
                .into_pyobject(py)?
                .into_any())
        }
        other => Err(PyValueError::new_err(format!(
            "query generation is not available for benchmark {other:?}"
        ))),
    }
}

type StreamQuery = (String, String, Vec<(String, String)>, bool);
type StreamsResult = (String, Vec<(u32, Vec<StreamQuery>)>);

#[pyfunction]
#[pyo3(signature = (templates, dialect_text, distributions, scale_factor, seed = None, streams = 1, qualify = false))]
#[allow(clippy::too_many_arguments)]
fn generate_tpcds_streams(
    templates: Vec<(String, String)>,
    dialect_text: &str,
    distributions: &Bound<'_, PyAny>,
    scale_factor: f64,
    seed: Option<i64>,
    streams: u32,
    qualify: bool,
) -> PyResult<StreamsResult> {
    let distributions = distribution_bytes(distributions)?;
    let sources: Vec<TemplateSource<'_>> = templates
        .iter()
        .map(|(name, text)| TemplateSource { name, text })
        .collect();
    let output = generate_streams(&StreamsRequest {
        templates: &sources,
        dialect: dialect_text,
        distributions: &distributions,
        scale_factor,
        seed,
        streams,
        qualify,
    })
    .map_err(|error| PyValueError::new_err(error.to_string()))?;
    let streams = output
        .streams
        .into_iter()
        .map(|stream| {
            let queries = stream
                .queries
                .into_iter()
                .map(|query| (query.template, query.text, query.parameters, query.wrapped))
                .collect();
            (stream.stream, queries)
        })
        .collect();
    Ok((output.log, streams))
}

#[pyfunction]
fn tsbs_query_draw(
    seed: u64,
    query_id: &str,
    dataset_hours: u64,
    duration_hours: u64,
    hosts: u64,
    regions: u64,
) -> PyResult<(u64, u64, u64)> {
    benchbox_datagen_core::tsbs_query_draw(
        seed,
        query_id,
        dataset_hours,
        duration_hours,
        hosts,
        regions,
    )
    .map_err(PyValueError::new_err)
}

#[pyfunction]
fn vector_search_vectors(scale_factor: f64, dimensions: usize) -> PyResult<u64> {
    benchbox_datagen_core::vector_search_vectors(scale_factor, dimensions).map_err(value_error)
}

#[pyfunction]
fn nyctaxi_query_draw(
    seed: u64,
    query_id: &str,
    dataset_days: u64,
    duration_days: u64,
    zones: u64,
) -> PyResult<(u64, u64)> {
    benchbox_datagen_core::nyctaxi_query_draw(seed, query_id, dataset_days, duration_days, zones)
        .map_err(PyValueError::new_err)
}

#[pyfunction]
#[pyo3(signature = (items, *, standard, seed, random_seed))]
fn tpcds_query_order(
    items: Vec<i64>,
    standard: bool,
    seed: Option<i64>,
    random_seed: i64,
) -> Vec<i64> {
    benchbox_datagen_core::tpcds_query_order(items, standard, seed, random_seed)
}

#[pyfunction]
fn output_contract(benchmark: &str) -> PyResult<&'static str> {
    core_output_contract(benchmark).map_err(value_error)
}

#[pyfunction]
fn output_contract_manifest(benchmark: &str) -> PyResult<BTreeMap<&'static str, &'static str>> {
    Ok(core_manifest(benchmark).map_err(value_error)?.collect())
}

#[pyfunction(name = "output_contracts")]
fn output_contracts_py() -> BTreeMap<&'static str, &'static str> {
    output_contracts().collect()
}

#[pyfunction]
fn released_output_contracts() -> ReleasedContracts {
    core_released()
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    module.add_class::<TableStream>()?;
    module.add_function(wrap_pyfunction!(generate_table, module)?)?;
    module.add_class::<FileStat>()?;
    module.add_function(wrap_pyfunction!(table_names, module)?)?;
    module.add_function(wrap_pyfunction!(write_tables, module)?)?;
    module.add_function(wrap_pyfunction!(row_counts_py, module)?)?;
    module.add_function(wrap_pyfunction!(key_ranges_py, module)?)?;
    module.add_function(wrap_pyfunction!(part_ranges_py, module)?)?;
    module.add_function(wrap_pyfunction!(active_locations_py, module)?)?;
    module.add_function(wrap_pyfunction!(table_scales_py, module)?)?;
    module.add_function(wrap_pyfunction!(write_refresh, module)?)?;
    module.add_function(wrap_pyfunction!(write_source_files, module)?)?;
    module.add_function(wrap_pyfunction!(generate_query, module)?)?;
    module.add_function(wrap_pyfunction!(generate_tpcds_streams, module)?)?;
    module.add_function(wrap_pyfunction!(tsbs_query_draw, module)?)?;
    module.add_function(wrap_pyfunction!(nyctaxi_query_draw, module)?)?;
    module.add_function(wrap_pyfunction!(vector_search_vectors, module)?)?;
    module.add_function(wrap_pyfunction!(tpcds_query_order, module)?)?;
    module.add_function(wrap_pyfunction!(output_contract, module)?)?;
    module.add_function(wrap_pyfunction!(output_contract_manifest, module)?)?;
    module.add_function(wrap_pyfunction!(output_contracts_py, module)?)?;
    module.add_function(wrap_pyfunction!(released_output_contracts, module)?)?;
    Ok(())
}
