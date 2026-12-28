//! Python bindings for benchbox-datagen, exposed as the `benchbox_datagen._native` module.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use benchbox_datagen_core::{
    Benchmark, ClusteringMethod, ClusteringSpec, ColumnEncoding, Compression, DsqgenQueryRequest,
    Error, FileStats, GeneratorOptions, LayoutSpec, NullOrder, ObtFormat, OrderTimeUnit,
    OutputRequest, ParquetLayoutOptions, PartitionKey, PartitionTransform, QueryRequest,
    ReleasedContracts, SkewDistribution, SkewPreset, SortDirection, SortKey, SourceFile,
    StatisticsLevel, StreamsRequest, TPCDS_OBT, TableLayoutSpec, TableRequest, TemplateSource,
    TpcdsObtOptions, TpchSkewOptions, TsbsDevopsOptions, VectorSearchOptions, active_locations,
    generate_query as core_generate_query, generate_streams, generate_tpcds_query, key_ranges,
    ordered_record_batches, output_contract as core_output_contract,
    output_contract_manifest as core_manifest, output_contracts, part_ranges, record_batches,
    released_output_contracts as core_released, row_counts_cancellable, source_files_benchmark,
    table_scales, tpcdi_row_counts, write_benchmark_cancellable, write_parts_cancellable,
    write_refresh_sets, write_tables_cancellable, write_tpcdi_source_files_in_parts,
    write_tpcds_obt_source_files_in_parts,
};
use pyo3::exceptions::{PyOSError, PyOverflowError, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PySequence};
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
        "coffeeshop" => {
            for (name, _) in &items {
                if name != "order_time_unit" {
                    return Err(invalid_option(benchmark, name, "unknown option"));
                }
            }
            let (name, value) = &items[0];
            let unit = match option_text(benchmark, name, value)?.as_str() {
                "ms" => OrderTimeUnit::Millisecond,
                "us" => OrderTimeUnit::Microsecond,
                _ => return Err(invalid_option(benchmark, name, "expected 'ms' or 'us'")),
            };
            Ok(GeneratorOptions::CoffeeshopTime(unit))
        }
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
    reader: Mutex<Option<PendingReader>>,
    cancel: Option<Arc<AtomicBool>>,
    #[pyo3(get)]
    layout_hash: Option<String>,
}

enum PendingReader {
    Plain(benchbox_datagen_core::BatchReader),
    Ordered(Box<benchbox_datagen_core::OrderedReader>),
}

#[pymethods]
impl TableStream {
    fn cancel(&self) {
        if let Some(cancel) = &self.cancel {
            cancel.store(true, Ordering::Relaxed);
        }
    }

    #[pyo3(signature = (requested_schema = None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pending = self
            .reader
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("stream has already been exported"))?;
        let reader: benchbox_datagen_core::BatchReader = match pending {
            PendingReader::Plain(reader) => reader,
            PendingReader::Ordered(mut reader) => {
                let mut signal = None;
                reader.prepare(|wait| {
                    py.detach(wait);
                    signal = py.check_signals().err();
                    signal.is_some()
                });
                if let Some(error) = signal {
                    return Err(error);
                }
                reader
            }
        };
        Py::new(py, PyRecordBatchReader::new(reader))?
            .bind(py)
            .call_method1("__arrow_c_stream__", (requested_schema,))
    }
}

#[pyfunction]
#[pyo3(signature = (benchmark, table, scale_factor, part = 1, parts = 1, seed = None, options = None, *, layout = None))]
#[allow(clippy::too_many_arguments)]
fn generate_table(
    benchmark: &str,
    table: &str,
    scale_factor: f64,
    part: i32,
    parts: i32,
    seed: Option<&Bound<'_, PyAny>>,
    options: Option<&Bound<'_, PyDict>>,
    layout: Option<&Bound<'_, PyDict>>,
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
    let layout = parse_layout(layout)?;
    let (reader, layout_hash, cancel) = if layout.tables.is_empty() {
        (
            PendingReader::Plain(record_batches(&request).map_err(value_error)?),
            None,
            None,
        )
    } else {
        let cancel = Arc::new(AtomicBool::new(false));
        let (reader, hash) =
            ordered_record_batches(request, &layout, cancel.clone()).map_err(value_error)?;
        (
            PendingReader::Ordered(Box::new(reader)),
            Some(hash),
            Some(cancel),
        )
    };
    Ok(TableStream {
        reader: Mutex::new(Some(reader)),
        layout_hash,
        cancel,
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
    layout_hash: Option<String>,
    row_groups: Option<u64>,
    parquet_writer: Option<String>,
    sha256: Option<String>,
}

#[pymethods]
impl FileStat {
    fn __repr__(&self) -> String {
        match &self.layout_hash {
            Some(hash) => format!(
                "FileStat(table={:?}, path={:?}, rows={}, bytes={}, layout_hash={:?})",
                self.table, self.path, self.rows, self.bytes, hash
            ),
            None => format!(
                "FileStat(table={:?}, path={:?}, rows={}, bytes={})",
                self.table, self.path, self.rows, self.bytes
            ),
        }
    }
}

impl From<FileStats> for FileStat {
    fn from(stats: FileStats) -> Self {
        Self {
            table: stats.table.to_owned(),
            path: stats.path.to_string_lossy().into_owned(),
            rows: stats.rows,
            bytes: stats.bytes,
            layout_hash: stats.layout_hash,
            row_groups: stats.row_groups,
            parquet_writer: stats
                .row_groups
                .map(|_| benchbox_datagen_core::parquet_writer_identity()),
            sha256: stats.sha256,
        }
    }
}

fn layout_usize(name: &str, value: &Bound<'_, PyAny>) -> PyResult<usize> {
    if value.is_instance_of::<PyBool>() {
        return Err(PyValueError::new_err(format!(
            "layout option {name} must be an integer, got a bool"
        )));
    }
    value.extract::<usize>().map_err(|_| {
        PyValueError::new_err(format!(
            "layout option {name} must be a non-negative integer"
        ))
    })
}

fn layout_bool(name: &str, value: &Bound<'_, PyAny>) -> PyResult<bool> {
    if !value.is_instance_of::<PyBool>() {
        return Err(PyValueError::new_err(format!(
            "layout option {name} must be a bool"
        )));
    }
    value.extract::<bool>()
}

fn layout_string(name: &str, value: &Bound<'_, PyAny>) -> PyResult<String> {
    value
        .extract::<String>()
        .map_err(|_| PyValueError::new_err(format!("layout option {name} must be a string")))
}

fn layout_string_list(name: &str, value: &Bound<'_, PyAny>) -> PyResult<Vec<String>> {
    if value.extract::<String>().is_ok() {
        return Err(PyValueError::new_err(format!(
            "layout option {name} must be a sequence of strings, not a string"
        )));
    }
    let seq = value.cast::<PySequence>().map_err(|_| {
        PyValueError::new_err(format!(
            "layout option {name} must be a sequence of strings"
        ))
    })?;
    let mut out = Vec::with_capacity(seq.len()?);
    for item in seq.try_iter()? {
        let item = item?;
        out.push(layout_string(name, &item)?);
    }
    Ok(out)
}

fn parse_sort_keys(value: &Bound<'_, PyAny>) -> PyResult<Vec<SortKey>> {
    if value.extract::<String>().is_ok() {
        return Err(PyValueError::new_err(
            "layout sort must be a sequence of column names or sort key dicts",
        ));
    }
    let seq = value
        .cast::<PySequence>()
        .map_err(|_| PyValueError::new_err("layout sort must be a sequence"))?;
    let mut keys = Vec::with_capacity(seq.len()?);
    for item in seq.try_iter()? {
        let item = item?;
        if let Ok(column) = item.extract::<String>() {
            keys.push(SortKey::new(column));
            continue;
        }
        let dict = item.cast::<PyDict>().map_err(|_| {
            PyValueError::new_err("each sort entry must be a column name or a dict")
        })?;
        let mut column = None;
        let mut direction = SortDirection::default();
        let mut nulls = NullOrder::default();
        for (k, v) in dict.iter() {
            match layout_string("sort key", &k)?.as_str() {
                "column" => column = Some(layout_string("sort.column", &v)?),
                "direction" => {
                    let text = layout_string("sort.direction", &v)?;
                    direction = SortDirection::parse(&text).ok_or_else(|| {
                        PyValueError::new_err(format!(
                            "invalid sort direction {text:?}; supported: asc, desc"
                        ))
                    })?;
                }
                "nulls" => {
                    let text = layout_string("sort.nulls", &v)?;
                    nulls = NullOrder::parse(&text).ok_or_else(|| {
                        PyValueError::new_err(format!(
                            "invalid sort nulls order {text:?}; supported: first, last"
                        ))
                    })?;
                }
                other => {
                    return Err(PyValueError::new_err(format!(
                        "unknown sort key {other:?}; supported: column, direction, nulls"
                    )));
                }
            }
        }
        let column = column.ok_or_else(|| PyValueError::new_err("sort entry requires 'column'"))?;
        keys.push(SortKey {
            column,
            direction,
            nulls,
        });
    }
    Ok(keys)
}

fn parse_clustering(value: &Bound<'_, PyAny>) -> PyResult<ClusteringSpec> {
    let dict = value
        .cast::<PyDict>()
        .map_err(|_| PyValueError::new_err("layout clustering must be a dict"))?;
    let mut method = None;
    let mut columns = None;
    for (k, v) in dict.iter() {
        match layout_string("clustering key", &k)?.as_str() {
            "method" => {
                let text = layout_string("clustering.method", &v)?;
                method = Some(ClusteringMethod::parse(&text).ok_or_else(|| {
                    PyValueError::new_err(format!(
                        "invalid clustering method {text:?}; supported: zorder, hilbert"
                    ))
                })?);
            }
            "columns" => columns = Some(layout_string_list("clustering.columns", &v)?),
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown clustering key {other:?}; supported: method, columns"
                )));
            }
        }
    }
    let method =
        method.ok_or_else(|| PyValueError::new_err("clustering spec requires 'method'"))?;
    let columns =
        columns.ok_or_else(|| PyValueError::new_err("clustering spec requires 'columns'"))?;
    Ok(ClusteringSpec { method, columns })
}

fn parse_partition_by(value: &Bound<'_, PyAny>) -> PyResult<Vec<PartitionKey>> {
    if value.extract::<String>().is_ok() {
        return Err(PyValueError::new_err(
            "layout partition_by must be a sequence of column names or partition key dicts",
        ));
    }
    let seq = value
        .cast::<PySequence>()
        .map_err(|_| PyValueError::new_err("layout partition_by must be a sequence"))?;
    let mut keys = Vec::with_capacity(seq.len()?);
    for item in seq.try_iter()? {
        let item = item?;
        if let Ok(column) = item.extract::<String>() {
            keys.push(PartitionKey::identity(column));
            continue;
        }
        let dict = item.cast::<PyDict>().map_err(|_| {
            PyValueError::new_err("each partition_by entry must be a column name or a dict")
        })?;
        let mut column = None;
        let mut transform = PartitionTransform::default();
        for (k, v) in dict.iter() {
            match layout_string("partition_by key", &k)?.as_str() {
                "column" => column = Some(layout_string("partition_by.column", &v)?),
                "transform" => {
                    let text = layout_string("partition_by.transform", &v)?;
                    transform = PartitionTransform::parse(&text).ok_or_else(|| {
                        PyValueError::new_err(format!(
                            "invalid partition transform {text:?}; supported: identity, year, month, day, hour, bucket(N), truncate(W)"
                        ))
                    })?;
                }
                other => {
                    return Err(PyValueError::new_err(format!(
                        "unknown partition_by key {other:?}; supported: column, transform"
                    )));
                }
            }
        }
        let column =
            column.ok_or_else(|| PyValueError::new_err("partition_by entry requires 'column'"))?;
        keys.push(PartitionKey { column, transform });
    }
    Ok(keys)
}

fn parse_parquet_layout(value: &Bound<'_, PyAny>) -> PyResult<ParquetLayoutOptions> {
    let dict = value
        .cast::<PyDict>()
        .map_err(|_| PyValueError::new_err("layout parquet options must be a dict"))?;
    let mut options = ParquetLayoutOptions::default();
    for (k, v) in dict.iter() {
        match layout_string("parquet key", &k)?.as_str() {
            "row_group_rows" => {
                options.row_group_rows = Some(layout_usize("parquet.row_group_rows", &v)?);
            }
            "data_page_size_bytes" => {
                options.data_page_size_bytes =
                    Some(layout_usize("parquet.data_page_size_bytes", &v)?);
            }
            "statistics" => {
                let text = layout_string("parquet.statistics", &v)?;
                options.statistics = Some(StatisticsLevel::parse(&text).ok_or_else(|| {
                    PyValueError::new_err(format!(
                        "invalid parquet statistics level {text:?}; supported: none, chunk, page"
                    ))
                })?);
            }
            "page_index" => options.page_index = Some(layout_bool("parquet.page_index", &v)?),
            "bloom_filters" => {
                options.bloom_filters = layout_string_list("parquet.bloom_filters", &v)?;
            }
            "column_encodings" => {
                let enc_dict = v.cast::<PyDict>().map_err(|_| {
                    PyValueError::new_err("parquet.column_encodings must be a dict")
                })?;
                let mut map = BTreeMap::new();
                for (col, enc) in enc_dict.iter() {
                    let col_name = layout_string("parquet.column_encodings key", &col)?;
                    let enc_name = layout_string("parquet.column_encodings value", &enc)?;
                    let parsed = ColumnEncoding::parse(&enc_name).ok_or_else(|| {
                        PyValueError::new_err(format!(
                            "invalid parquet column encoding {enc_name:?}"
                        ))
                    })?;
                    map.insert(col_name, parsed);
                }
                options.column_encodings = map;
            }
            "dictionary_columns" => {
                let dict_cols = v.cast::<PyDict>().map_err(|_| {
                    PyValueError::new_err("parquet.dictionary_columns must be a dict")
                })?;
                let mut map = BTreeMap::new();
                for (col, enabled) in dict_cols.iter() {
                    let col_name = layout_string("parquet.dictionary_columns key", &col)?;
                    let flag = layout_bool("parquet.dictionary_columns value", &enabled)?;
                    map.insert(col_name, flag);
                }
                options.dictionary_columns = map;
            }
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown parquet layout key {other:?}; supported: row_group_rows, data_page_size_bytes, statistics, page_index, bloom_filters, column_encodings, dictionary_columns"
                )));
            }
        }
    }
    Ok(options)
}

fn parse_layout(layout: Option<&Bound<'_, PyDict>>) -> PyResult<LayoutSpec> {
    let Some(layout) = layout else {
        return Ok(LayoutSpec::default());
    };
    let mut tables = BTreeMap::new();
    for (table_key, table_val) in layout.iter() {
        let table_name = layout_string("table name", &table_key)?;
        let table_dict = table_val.cast::<PyDict>().map_err(|_| {
            PyValueError::new_err(format!("layout for table {table_name:?} must be a dict"))
        })?;
        let mut spec = TableLayoutSpec::default();
        for (k, v) in table_dict.iter() {
            match layout_string("table layout key", &k)?.as_str() {
                "sort"
                | "clustering"
                | "partition_by"
                | "hive_partitioning"
                | "drop_partition_columns"
                | "max_open_files"
                | "max_partitions"
                | "parquet"
                    if v.is_none() =>
                {
                    continue;
                }
                "sort" => spec.sort = parse_sort_keys(&v)?,
                "clustering" => spec.clustering = Some(parse_clustering(&v)?),
                "partition_by" => spec.partition_by = parse_partition_by(&v)?,
                "hive_partitioning" => {
                    spec.hive_partitioning = layout_bool("hive_partitioning", &v)?;
                }
                "drop_partition_columns" => {
                    spec.drop_partition_columns = Some(layout_bool("drop_partition_columns", &v)?);
                }
                "max_open_files" => {
                    spec.max_open_files = Some(layout_usize("max_open_files", &v)?);
                }
                "max_partitions" => {
                    spec.max_partitions = Some(layout_usize("max_partitions", &v)?);
                }
                "parquet" => spec.parquet = parse_parquet_layout(&v)?,
                other => {
                    return Err(PyValueError::new_err(format!(
                        "unknown layout key {other:?} for table {table_name:?}; supported: sort, clustering, partition_by, hive_partitioning, drop_partition_columns, max_open_files, max_partitions, parquet"
                    )));
                }
            }
        }
        tables.insert(table_name, spec);
    }
    Ok(LayoutSpec { tables })
}

#[pyfunction]
#[pyo3(signature = (benchmark, scale_factor, output_dir, format = "parquet", compression = None, threads = None, parts = 1, seed = None, options = None, tables = None, part = None, layout = None, *, digests = false))]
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
    layout: Option<&Bound<'_, PyDict>>,
    digests: bool,
) -> PyResult<Vec<FileStat>> {
    let selection = part_selection(part)?;
    let seed = seed_value(seed)?;
    let threads = non_zero_threads(threads)?;
    let (codec, level) = compression_spec(compression)?;
    let benchmark = benchmark.parse::<Benchmark>().map_err(value_error)?;
    let layout = parse_layout(layout)?;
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
        layout,
        digests,
    };
    let stats = run_writer(py, move |cancel| match (selection, tables) {
        (Some(selection), tables) => {
            write_parts_cancellable(&request, tables.as_deref(), &selection, cancel)
        }
        (None, Some(tables)) => write_tables_cancellable(&request, &tables, cancel),
        (None, None) => write_benchmark_cancellable(&request, cancel),
    })?;
    Ok(stats.into_iter().map(FileStat::from).collect())
}

#[pyfunction]
#[pyo3(signature = (benchmark, table, scale_factor, output_dir, *, format, compression = None, threads = None, parts = 1, part = None, seed = None, options = None, layout = None))]
#[allow(clippy::too_many_arguments)]
fn stage_table(
    py: Python<'_>,
    benchmark: &str,
    table: String,
    scale_factor: f64,
    output_dir: PathBuf,
    format: &str,
    compression: Option<&Bound<'_, PyAny>>,
    threads: Option<usize>,
    parts: i32,
    part: Option<&Bound<'_, PyAny>>,
    seed: Option<&Bound<'_, PyAny>>,
    options: Option<&Bound<'_, PyDict>>,
    layout: Option<&Bound<'_, PyDict>>,
) -> PyResult<String> {
    let benchmark = benchmark.parse::<Benchmark>().map_err(value_error)?;
    let format = format.parse().map_err(value_error)?;
    let part = part
        .map(|n| {
            if n.is_instance_of::<PyBool>() {
                return Err(PyTypeError::new_err("part must be an integer"));
            }
            n.extract::<i32>()
        })
        .transpose()?;
    let (compression, compression_level) = compression_spec(compression)?;
    let request = OutputRequest {
        benchmark,
        scale_factor,
        output_dir,
        parts,
        compression,
        compression_level,
        format: benchbox_datagen_core::Format::Parquet,
        seed: seed_value(seed)?,
        threads: non_zero_threads(threads)?,
        options: generator_options(benchmark, options)?,
        layout: parse_layout(layout)?,
        digests: false,
    };
    run_writer(py, move |cancel| {
        benchbox_datagen_core::stage_table(&request, &table, format, part, cancel)
    })
}

#[pyfunction]
#[pyo3(signature = (output_dir, receipts, *, expected_version, replace = None))]
fn commit_table(
    py: Python<'_>,
    output_dir: PathBuf,
    receipts: Vec<String>,
    expected_version: &Bound<'_, PyAny>,
    replace: Option<Vec<Bound<'_, PyAny>>>,
) -> PyResult<String> {
    let integer = |n: &Bound<'_, PyAny>| {
        if n.is_instance_of::<PyBool>() {
            return Err(PyTypeError::new_err("expected an integer, not bool"));
        }
        n.extract::<i64>()
    };
    let version = integer(expected_version)?;
    let ordinals = replace
        .map(|values| values.iter().map(integer).collect::<PyResult<Vec<_>>>())
        .transpose()?;
    run_writer(py, move |cancel| {
        benchbox_datagen_core::commit_table(
            &output_dir,
            &receipts,
            version,
            ordinals.as_deref(),
            cancel,
        )
    })
}

fn run_writer<T: Send + 'static>(
    py: Python<'_>,
    write: impl FnOnce(&AtomicBool) -> Result<T, Error> + Send + 'static,
) -> PyResult<T> {
    let cancel = Arc::new(AtomicBool::new(false));
    let signal = cancel.clone();
    let worker = thread::Builder::new().spawn(move || write(&signal))?;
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
    outcome.map_err(|error| match error {
        Error::Write(message) => PyOSError::new_err(message),
        Error::Encode(message) => PyRuntimeError::new_err(message),
        Error::Cancelled => PyRuntimeError::new_err(error.to_string()),
        other => value_error(other),
    })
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

fn non_zero_parts(parts: Option<usize>) -> PyResult<Option<NonZeroUsize>> {
    parts
        .map(|count| {
            NonZeroUsize::new(count)
                .ok_or_else(|| PyValueError::new_err("parts must be at least 1"))
        })
        .transpose()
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
#[pyo3(signature = (benchmark, scale_factor, output_dir, threads = None, options = None, *, parts = None))]
fn write_source_files(
    py: Python<'_>,
    benchmark: &str,
    scale_factor: f64,
    output_dir: PathBuf,
    threads: Option<usize>,
    options: Option<&Bound<'_, PyDict>>,
    parts: Option<usize>,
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
    let parts = non_zero_parts(parts)?;
    let threads = non_zero_threads(threads)?;
    let cancel = Arc::new(AtomicBool::new(false));
    let worker = {
        let cancel = Arc::clone(&cancel);
        let output_dir = output_dir.clone();
        thread::spawn(move || match job {
            SourceFilesJob::Tpcdi => write_tpcdi_source_files_in_parts(
                scale_factor,
                &output_dir,
                parts,
                threads,
                &cancel,
            ),
            SourceFilesJob::TpcdsObt(options) => write_tpcds_obt_source_files_in_parts(
                scale_factor,
                &output_dir,
                &options,
                parts,
                threads,
                &cancel,
            ),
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
        layout_hash: None,
        row_groups: None,
        parquet_writer: None,
        sha256: None,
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
    module.add_function(wrap_pyfunction!(stage_table, module)?)?;
    module.add_function(wrap_pyfunction!(commit_table, module)?)?;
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
