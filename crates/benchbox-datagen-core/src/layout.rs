use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use arrow::datatypes::SchemaRef;
use benchbox_datagen_writers::SortingColumn;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

pub(crate) fn digest(bytes: &[u8]) -> String {
    hex(Sha256::digest(bytes))
}

pub(crate) fn hex(bytes: impl AsRef<[u8]>) -> String {
    let mut hash = String::with_capacity(64);
    for byte in bytes.as_ref() {
        write!(hash, "{byte:02x}").expect("writing to a string cannot fail");
    }
    hash
}

use crate::{Benchmark, Error, Format, GeneratorOptions, generate};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SortDirection {
    #[default]
    Asc,
    Desc,
}

impl SortDirection {
    pub fn as_str(self) -> &'static str {
        match self {
            SortDirection::Asc => "asc",
            SortDirection::Desc => "desc",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "asc" | "ascending" => Some(SortDirection::Asc),
            "desc" | "descending" => Some(SortDirection::Desc),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NullOrder {
    First,
    #[default]
    Last,
}

impl NullOrder {
    pub fn as_str(self) -> &'static str {
        match self {
            NullOrder::First => "first",
            NullOrder::Last => "last",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "first" | "nulls_first" => Some(NullOrder::First),
            "last" | "nulls_last" => Some(NullOrder::Last),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortKey {
    pub column: String,
    pub direction: SortDirection,
    pub nulls: NullOrder,
}

impl SortKey {
    pub fn new(column: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            direction: SortDirection::Asc,
            nulls: NullOrder::Last,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusteringMethod {
    ZOrder,
    Hilbert,
}

impl ClusteringMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            ClusteringMethod::ZOrder => "zorder",
            ClusteringMethod::Hilbert => "hilbert",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "zorder" | "z_order" | "z-order" => Some(ClusteringMethod::ZOrder),
            "hilbert" => Some(ClusteringMethod::Hilbert),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusteringSpec {
    pub method: ClusteringMethod,
    pub columns: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PartitionTransform {
    #[default]
    Identity,
    Year,
    Month,
    Day,
    Hour,
    Bucket(u32),
    Truncate(u32),
}

impl PartitionTransform {
    pub fn parse(value: &str) -> Option<Self> {
        let lower = value.to_ascii_lowercase();
        match lower.as_str() {
            "identity" => Some(PartitionTransform::Identity),
            "year" => Some(PartitionTransform::Year),
            "month" => Some(PartitionTransform::Month),
            "day" => Some(PartitionTransform::Day),
            "hour" => Some(PartitionTransform::Hour),
            _ => {
                if let Some(rest) = lower
                    .strip_prefix("bucket(")
                    .and_then(|s| s.strip_suffix(')'))
                {
                    return rest
                        .trim()
                        .parse::<u32>()
                        .ok()
                        .map(PartitionTransform::Bucket);
                }
                if let Some(rest) = lower
                    .strip_prefix("truncate(")
                    .and_then(|s| s.strip_suffix(')'))
                {
                    return rest
                        .trim()
                        .parse::<u32>()
                        .ok()
                        .map(PartitionTransform::Truncate);
                }
                None
            }
        }
    }

    fn to_json(self) -> Value {
        match self {
            PartitionTransform::Identity => Value::String("identity".to_owned()),
            PartitionTransform::Year => Value::String("year".to_owned()),
            PartitionTransform::Month => Value::String("month".to_owned()),
            PartitionTransform::Day => Value::String("day".to_owned()),
            PartitionTransform::Hour => Value::String("hour".to_owned()),
            PartitionTransform::Bucket(count) => Value::String(format!("bucket({count})")),
            PartitionTransform::Truncate(width) => Value::String(format!("truncate({width})")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionKey {
    pub column: String,
    pub transform: PartitionTransform,
}

impl PartitionKey {
    pub fn identity(column: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            transform: PartitionTransform::Identity,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatisticsLevel {
    None,
    Chunk,
    Page,
}

impl StatisticsLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            StatisticsLevel::None => "none",
            StatisticsLevel::Chunk => "chunk",
            StatisticsLevel::Page => "page",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "none" => Some(StatisticsLevel::None),
            "chunk" => Some(StatisticsLevel::Chunk),
            "page" => Some(StatisticsLevel::Page),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnEncoding {
    Plain,
    Dictionary,
    DeltaBinaryPacked,
    DeltaLengthByteArray,
    DeltaByteArray,
    RleDictionary,
    ByteStreamSplit,
}

impl ColumnEncoding {
    pub fn as_str(self) -> &'static str {
        match self {
            ColumnEncoding::Plain => "plain",
            ColumnEncoding::Dictionary => "dictionary",
            ColumnEncoding::DeltaBinaryPacked => "delta_binary_packed",
            ColumnEncoding::DeltaLengthByteArray => "delta_length_byte_array",
            ColumnEncoding::DeltaByteArray => "delta_byte_array",
            ColumnEncoding::RleDictionary => "rle_dictionary",
            ColumnEncoding::ByteStreamSplit => "byte_stream_split",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "plain" => Some(ColumnEncoding::Plain),
            "dictionary" => Some(ColumnEncoding::Dictionary),
            "delta_binary_packed" => Some(ColumnEncoding::DeltaBinaryPacked),
            "delta_length_byte_array" => Some(ColumnEncoding::DeltaLengthByteArray),
            "delta_byte_array" => Some(ColumnEncoding::DeltaByteArray),
            "rle_dictionary" => Some(ColumnEncoding::RleDictionary),
            "byte_stream_split" => Some(ColumnEncoding::ByteStreamSplit),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ParquetLayoutOptions {
    pub row_group_rows: Option<usize>,
    pub data_page_size_bytes: Option<usize>,
    pub statistics: Option<StatisticsLevel>,
    pub page_index: Option<bool>,
    pub bloom_filters: Vec<String>,
    pub column_encodings: BTreeMap<String, ColumnEncoding>,
    pub dictionary_columns: BTreeMap<String, bool>,
}

impl ParquetLayoutOptions {
    pub(crate) fn has_unimplemented_options(&self) -> bool {
        self.data_page_size_bytes.is_some()
            || self.statistics.is_some()
            || self.page_index.is_some()
            || !self.bloom_filters.is_empty()
            || !self.column_encodings.is_empty()
            || !self.dictionary_columns.is_empty()
    }

    pub fn is_empty(&self) -> bool {
        self.row_group_rows.is_none() && !self.has_unimplemented_options()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TableLayoutSpec {
    pub sort: Vec<SortKey>,
    pub clustering: Option<ClusteringSpec>,
    pub partition_by: Vec<PartitionKey>,
    pub hive_partitioning: bool,
    pub drop_partition_columns: Option<bool>,
    pub max_open_files: Option<usize>,
    pub max_partitions: Option<usize>,
    pub parquet: ParquetLayoutOptions,
}

impl TableLayoutSpec {
    pub fn is_empty(&self) -> bool {
        self.sort.is_empty()
            && self.clustering.is_none()
            && self.partition_by.is_empty()
            && !self.hive_partitioning
            && self.drop_partition_columns.is_none()
            && self.max_open_files.is_none()
            && self.max_partitions.is_none()
            && self.parquet.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LayoutSpec {
    pub tables: BTreeMap<String, TableLayoutSpec>,
}

impl LayoutSpec {
    pub fn is_empty(&self) -> bool {
        self.tables.values().all(TableLayoutSpec::is_empty)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedTableLayout {
    pub table: &'static str,
    pub sort: Vec<SortKey>,
    pub clustering: Option<ClusteringSpec>,
    pub partition_by: Vec<PartitionKey>,
    pub hive_partitioning: bool,
    pub drop_partition_columns: bool,
    pub max_open_files: Option<usize>,
    pub max_partitions: Option<usize>,
    pub row_group_rows: Option<usize>,
    pub spec_json: String,
    pub hash: String,
}

impl NormalizedTableLayout {
    pub(crate) fn check_partitions(&self, count: usize) -> Result<(), Error> {
        match self.max_partitions {
            Some(limit) if count > limit => Err(Error::InvalidLayout(format!(
                "partition_by for table {:?} produces more than max_partitions={limit} partitions; choose keys with fewer distinct values or raise the limit",
                self.table
            ))),
            _ => Ok(()),
        }
    }

    pub fn effective_sort(&self) -> Vec<SortKey> {
        let mut keys = Vec::with_capacity(self.partition_by.len() + self.sort.len());
        let mut seen = BTreeSet::new();
        for part in &self.partition_by {
            if part.transform == PartitionTransform::Identity && seen.insert(part.column.as_str()) {
                keys.push(SortKey {
                    column: part.column.clone(),
                    direction: SortDirection::Asc,
                    nulls: NullOrder::Last,
                });
            }
        }
        for key in &self.sort {
            if seen.insert(key.column.as_str()) {
                keys.push(key.clone());
            }
        }
        keys
    }
}

pub(crate) fn is_generation_order(benchmark: Benchmark, table: &str, sort: &[SortKey]) -> bool {
    if sort.is_empty() {
        return false;
    }
    let natural: &[&str] = match (benchmark, table) {
        (Benchmark::Tpch, "nation") => &["n_nationkey"],
        (Benchmark::Tpch, "region") => &["r_regionkey"],
        (Benchmark::Tpch, "part") => &["p_partkey"],
        (Benchmark::Tpch, "supplier") => &["s_suppkey"],
        (Benchmark::Tpch, "partsupp") => &["ps_partkey"],
        (Benchmark::Tpch, "customer") => &["c_custkey"],
        (Benchmark::Tpch, "orders") => &["o_orderkey"],
        (Benchmark::Tpch, "lineitem") => &["l_orderkey", "l_linenumber"],
        _ => return false,
    };
    if sort.len() > natural.len() {
        return false;
    }
    sort.iter()
        .zip(natural.iter())
        .all(|(key, &col)| key.column == col && key.direction == SortDirection::Asc)
}

pub(crate) fn parquet_sorting_columns(
    schema: &SchemaRef,
    sort: &[SortKey],
) -> Option<Vec<SortingColumn>> {
    if sort.is_empty() {
        return None;
    }
    let cols = sort
        .iter()
        .filter_map(|key| {
            schema.index_of(&key.column).ok().map(|idx| SortingColumn {
                column_idx: idx as i32,
                descending: key.direction == SortDirection::Desc,
                nulls_first: key.nulls == NullOrder::First,
            })
        })
        .collect::<Vec<_>>();
    (!cols.is_empty()).then_some(cols)
}

fn invalid_layout(message: impl Into<String>) -> Error {
    Error::InvalidLayout(message.into())
}

fn resolve_column<'a>(table: &str, schema: &'a SchemaRef, column: &str) -> Result<&'a str, Error> {
    schema
        .fields()
        .iter()
        .find(|field| field.name().eq_ignore_ascii_case(column))
        .map(|field| field.name().as_str())
        .ok_or_else(|| {
            let columns = schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>()
                .join(", ");
            invalid_layout(format!(
                "unknown column {column:?} for table {table:?}; columns: {columns}"
            ))
        })
}

fn normalize_table_layout(
    table: &'static str,
    schema: &SchemaRef,
    spec: &TableLayoutSpec,
) -> Result<NormalizedTableLayout, Error> {
    if !spec.sort.is_empty() && spec.clustering.is_some() {
        return Err(invalid_layout(format!(
            "table {table:?} cannot specify both sort and clustering"
        )));
    }

    let mut root = Map::new();
    root.insert("version".to_owned(), Value::from(1));
    let mut normalized_sort = Vec::with_capacity(spec.sort.len());
    let mut normalized_clustering: Option<ClusteringSpec> = None;
    let mut normalized_partition = Vec::with_capacity(spec.partition_by.len());

    if !spec.sort.is_empty() {
        let mut seen = BTreeSet::new();
        let mut keys = Vec::with_capacity(spec.sort.len());
        for key in &spec.sort {
            let canonical = resolve_column(table, schema, &key.column)?;
            if schema
                .field_with_name(canonical)
                .map_err(|e| invalid_layout(e.to_string()))?
                .data_type()
                .is_nested()
            {
                return Err(invalid_layout(format!(
                    "sort key {table}.{canonical} must be a scalar column"
                )));
            }
            if !seen.insert(canonical) {
                return Err(invalid_layout(format!(
                    "duplicate sort column {canonical:?} for table {table:?}"
                )));
            }
            normalized_sort.push(SortKey {
                column: canonical.to_owned(),
                direction: key.direction,
                nulls: key.nulls,
            });
            let mut entry = Map::new();
            entry.insert("column".to_owned(), Value::String(canonical.to_owned()));
            entry.insert(
                "direction".to_owned(),
                Value::String(key.direction.as_str().to_owned()),
            );
            entry.insert(
                "nulls".to_owned(),
                Value::String(key.nulls.as_str().to_owned()),
            );
            keys.push(Value::Object(entry));
        }
        root.insert("sort".to_owned(), Value::Array(keys));
    }

    if let Some(clustering) = &spec.clustering {
        if clustering.columns.is_empty() {
            return Err(invalid_layout(format!(
                "clustering for table {table:?} must specify at least one column"
            )));
        }
        let mut seen = BTreeSet::new();
        let mut columns = Vec::with_capacity(clustering.columns.len());
        let mut canonical_cols = Vec::with_capacity(clustering.columns.len());
        for column in &clustering.columns {
            let canonical = resolve_column(table, schema, column)?;
            if !seen.insert(canonical) {
                return Err(invalid_layout(format!(
                    "duplicate clustering column {canonical:?} for table {table:?}"
                )));
            }
            canonical_cols.push(canonical.to_owned());
            columns.push(Value::String(canonical.to_owned()));
        }
        let canonical_spec = ClusteringSpec {
            method: clustering.method,
            columns: canonical_cols,
        };
        crate::cluster::validate_clustering_spec(table, schema, &canonical_spec)?;
        let bits = crate::cluster::bits_per_dimension(canonical_spec.columns.len());
        let mut entry = Map::new();
        entry.insert("bits_per_column".to_owned(), Value::from(bits));
        entry.insert("columns".to_owned(), Value::Array(columns));
        entry.insert(
            "method".to_owned(),
            Value::String(clustering.method.as_str().to_owned()),
        );
        root.insert("clustering".to_owned(), Value::Object(entry));
        normalized_clustering = Some(canonical_spec);
    }

    if !spec.partition_by.is_empty() {
        let mut seen = BTreeSet::new();
        let mut keys = Vec::with_capacity(spec.partition_by.len());
        for key in &spec.partition_by {
            let canonical = resolve_column(table, schema, &key.column)?;
            if schema
                .field_with_name(canonical)
                .map_err(|e| invalid_layout(e.to_string()))?
                .data_type()
                .is_nested()
            {
                return Err(invalid_layout(format!(
                    "partition key {table}.{canonical} must be a scalar column"
                )));
            }
            match key.transform {
                PartitionTransform::Bucket(0) => {
                    return Err(invalid_layout(format!(
                        "bucket count for partition column {canonical:?} on table {table:?} must be positive"
                    )));
                }
                PartitionTransform::Truncate(0) => {
                    return Err(invalid_layout(format!(
                        "truncate width for partition column {canonical:?} on table {table:?} must be positive"
                    )));
                }
                _ => {}
            }
            if !seen.insert(canonical) {
                return Err(invalid_layout(format!(
                    "duplicate partition column {canonical:?} for table {table:?}"
                )));
            }
            if key.transform == PartitionTransform::Identity
                && let Some(sort_key) = normalized_sort.iter().find(|s| s.column == canonical)
                && (sort_key.direction != SortDirection::Asc || sort_key.nulls != NullOrder::Last)
            {
                return Err(invalid_layout(format!(
                    "sort key {table}.{canonical} conflicts with identity partition_by column (must be ascending nulls last)"
                )));
            }
            normalized_partition.push(PartitionKey {
                column: canonical.to_owned(),
                transform: key.transform,
            });
            let mut entry = Map::new();
            entry.insert("column".to_owned(), Value::String(canonical.to_owned()));
            entry.insert("transform".to_owned(), key.transform.to_json());
            keys.push(Value::Object(entry));
        }
        root.insert("partition_by".to_owned(), Value::Array(keys));
    }

    if spec.max_open_files == Some(0) {
        return Err(invalid_layout(format!(
            "max_open_files for table {table:?} must be positive"
        )));
    }
    if spec
        .max_partitions
        .is_some_and(|limit| limit == 0 || spec.partition_by.is_empty())
    {
        return Err(invalid_layout(format!(
            "max_partitions for table {table:?} must be positive and requires partition_by"
        )));
    }
    if spec.max_open_files.is_some() && !spec.hive_partitioning {
        return Err(invalid_layout(format!(
            "max_open_files for table {table:?} requires hive_partitioning=true"
        )));
    }
    if spec.drop_partition_columns.is_some() && !spec.hive_partitioning {
        return Err(invalid_layout(format!(
            "drop_partition_columns for table {table:?} requires hive_partitioning=true"
        )));
    }
    let drop_partition_columns = if spec.hive_partitioning {
        let drop_cols = spec.drop_partition_columns.unwrap_or(true);
        crate::hive::validate_partition_keys(
            table,
            schema,
            &normalized_partition,
            Some(drop_cols),
        )?;
        root.insert("hive_partitioning".to_owned(), Value::Bool(true));
        root.insert("drop_partition_columns".to_owned(), Value::Bool(drop_cols));
        if let Some(limit) = spec.max_open_files {
            root.insert("max_open_files".to_owned(), Value::from(limit as u64));
        }
        drop_cols
    } else {
        false
    };

    if !spec.parquet.is_empty() {
        let mut pq = Map::new();
        if let Some(rows) = spec.parquet.row_group_rows {
            if rows == 0 {
                return Err(invalid_layout(format!(
                    "parquet.row_group_rows for table {table:?} must be positive"
                )));
            }
            pq.insert("row_group_rows".to_owned(), Value::from(rows as u64));
        }
        if let Some(bytes) = spec.parquet.data_page_size_bytes {
            if bytes == 0 {
                return Err(invalid_layout(format!(
                    "parquet.data_page_size_bytes for table {table:?} must be positive"
                )));
            }
            pq.insert("data_page_size_bytes".to_owned(), Value::from(bytes as u64));
        }
        if let Some(statistics) = spec.parquet.statistics {
            pq.insert(
                "statistics".to_owned(),
                Value::String(statistics.as_str().to_owned()),
            );
        }
        if let Some(page_index) = spec.parquet.page_index {
            pq.insert("page_index".to_owned(), Value::Bool(page_index));
        }
        if !spec.parquet.bloom_filters.is_empty() {
            let mut bloom = BTreeSet::new();
            for column in &spec.parquet.bloom_filters {
                let canonical = resolve_column(table, schema, column)?;
                if !bloom.insert(canonical.to_owned()) {
                    return Err(invalid_layout(format!(
                        "duplicate bloom_filters column {canonical:?} for table {table:?}"
                    )));
                }
            }
            pq.insert(
                "bloom_filters".to_owned(),
                Value::Array(bloom.into_iter().map(Value::String).collect()),
            );
        }
        if !spec.parquet.column_encodings.is_empty() {
            let mut encodings = Map::new();
            for (column, encoding) in &spec.parquet.column_encodings {
                let canonical = resolve_column(table, schema, column)?;
                if encodings
                    .insert(
                        canonical.to_owned(),
                        Value::String(encoding.as_str().to_owned()),
                    )
                    .is_some()
                {
                    return Err(invalid_layout(format!(
                        "duplicate column_encodings entry {canonical:?} for table {table:?}"
                    )));
                }
            }
            pq.insert("column_encodings".to_owned(), Value::Object(encodings));
        }
        if !spec.parquet.dictionary_columns.is_empty() {
            let mut dictionary = Map::new();
            for (column, enabled) in &spec.parquet.dictionary_columns {
                let canonical = resolve_column(table, schema, column)?;
                if dictionary
                    .insert(canonical.to_owned(), Value::Bool(*enabled))
                    .is_some()
                {
                    return Err(invalid_layout(format!(
                        "duplicate dictionary_columns entry {canonical:?} for table {table:?}"
                    )));
                }
            }
            pq.insert("dictionary_columns".to_owned(), Value::Object(dictionary));
        }
        root.insert("parquet".to_owned(), Value::Object(pq));
    }

    let spec_json = serde_json::to_string(&Value::Object(root))
        .expect("serializing canonical JSON map cannot fail");
    let hash = digest(spec_json.as_bytes());

    Ok(NormalizedTableLayout {
        table,
        sort: normalized_sort,
        clustering: normalized_clustering,
        partition_by: normalized_partition,
        hive_partitioning: spec.hive_partitioning,
        drop_partition_columns,
        max_open_files: spec.max_open_files,
        max_partitions: spec.max_partitions,
        row_group_rows: spec.parquet.row_group_rows,
        spec_json,
        hash,
    })
}

pub fn validate_layout(
    benchmark: Benchmark,
    format: Format,
    options: &GeneratorOptions,
    layout: &LayoutSpec,
) -> Result<BTreeMap<&'static str, NormalizedTableLayout>, Error> {
    let mut normalized = BTreeMap::new();
    let mut seen_tables = BTreeSet::new();
    for (table_name, table_spec) in &layout.tables {
        let canonical = benchmark.table(table_name)?;
        if !seen_tables.insert(canonical) {
            return Err(invalid_layout(format!(
                "duplicate layout entry for table {canonical:?}"
            )));
        }
        if table_spec.is_empty() {
            continue;
        }
        if format != Format::Parquet && !table_spec.parquet.is_empty() {
            return Err(invalid_layout(format!(
                "parquet layout options for table {canonical:?} require format=\"parquet\", got {}",
                format.name()
            )));
        }
        let schema = generate::schema(benchmark, canonical, options);
        let entry = normalize_table_layout(canonical, &schema, table_spec)?;
        normalized.insert(canonical, entry);
    }
    Ok(normalized)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tpch_orders_sort(column: &str, direction: SortDirection, nulls: NullOrder) -> LayoutSpec {
        LayoutSpec {
            tables: BTreeMap::from([(
                "orders".to_owned(),
                TableLayoutSpec {
                    sort: vec![SortKey {
                        column: column.to_owned(),
                        direction,
                        nulls,
                    }],
                    ..Default::default()
                },
            )]),
        }
    }

    #[test]
    fn equivalent_specs_produce_identical_hashes() {
        let a = LayoutSpec {
            tables: BTreeMap::from([(
                "ORDERS".to_owned(),
                TableLayoutSpec {
                    sort: vec![SortKey::new("O_ORDERDATE")],
                    parquet: ParquetLayoutOptions {
                        bloom_filters: vec!["O_CUSTKEY".to_owned(), "o_orderkey".to_owned()],
                        page_index: Some(true),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )]),
        };
        let b = LayoutSpec {
            tables: BTreeMap::from([(
                "orders".to_owned(),
                TableLayoutSpec {
                    sort: vec![SortKey {
                        column: "o_orderdate".to_owned(),
                        direction: SortDirection::Asc,
                        nulls: NullOrder::Last,
                    }],
                    parquet: ParquetLayoutOptions {
                        bloom_filters: vec!["o_orderkey".to_owned(), "o_custkey".to_owned()],
                        page_index: Some(true),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )]),
        };
        let norm_a = validate_layout(
            Benchmark::Tpch,
            Format::Parquet,
            &GeneratorOptions::Default,
            &a,
        )
        .unwrap();
        let norm_b = validate_layout(
            Benchmark::Tpch,
            Format::Parquet,
            &GeneratorOptions::Default,
            &b,
        )
        .unwrap();
        assert_eq!(norm_a["orders"].spec_json, norm_b["orders"].spec_json);
        assert_eq!(norm_a["orders"].hash, norm_b["orders"].hash);
    }

    #[test]
    fn semantic_changes_produce_different_hashes() {
        let asc = tpch_orders_sort("o_orderdate", SortDirection::Asc, NullOrder::Last);
        let desc = tpch_orders_sort("o_orderdate", SortDirection::Desc, NullOrder::Last);
        let nulls_first = tpch_orders_sort("o_orderdate", SortDirection::Asc, NullOrder::First);

        let h_asc = validate_layout(
            Benchmark::Tpch,
            Format::Parquet,
            &GeneratorOptions::Default,
            &asc,
        )
        .unwrap()["orders"]
            .hash
            .clone();
        let h_desc = validate_layout(
            Benchmark::Tpch,
            Format::Parquet,
            &GeneratorOptions::Default,
            &desc,
        )
        .unwrap()["orders"]
            .hash
            .clone();
        let h_nulls = validate_layout(
            Benchmark::Tpch,
            Format::Parquet,
            &GeneratorOptions::Default,
            &nulls_first,
        )
        .unwrap()["orders"]
            .hash
            .clone();

        assert_ne!(h_asc, h_desc);
        assert_ne!(h_asc, h_nulls);
        assert_ne!(h_desc, h_nulls);
    }

    #[test]
    fn rejects_invalid_table_column_and_combinations() {
        let unknown_table = LayoutSpec {
            tables: BTreeMap::from([("not_a_table".to_owned(), TableLayoutSpec::default())]),
        };
        assert!(matches!(
            validate_layout(
                Benchmark::Tpch,
                Format::Parquet,
                &GeneratorOptions::Default,
                &unknown_table
            ),
            Err(Error::UnknownTable { .. })
        ));

        let unknown_col = tpch_orders_sort("no_such_col", SortDirection::Asc, NullOrder::Last);
        assert!(matches!(
            validate_layout(
                Benchmark::Tpch,
                Format::Parquet,
                &GeneratorOptions::Default,
                &unknown_col
            ),
            Err(Error::InvalidLayout(_))
        ));

        let sort_and_cluster = LayoutSpec {
            tables: BTreeMap::from([(
                "orders".to_owned(),
                TableLayoutSpec {
                    sort: vec![SortKey::new("o_orderdate")],
                    clustering: Some(ClusteringSpec {
                        method: ClusteringMethod::ZOrder,
                        columns: vec!["o_custkey".to_owned()],
                    }),
                    ..Default::default()
                },
            )]),
        };
        assert!(matches!(
            validate_layout(
                Benchmark::Tpch,
                Format::Parquet,
                &GeneratorOptions::Default,
                &sort_and_cluster
            ),
            Err(Error::InvalidLayout(_))
        ));

        let missing_partition_col = LayoutSpec {
            tables: BTreeMap::from([(
                "orders".to_owned(),
                TableLayoutSpec {
                    partition_by: vec![PartitionKey::identity("missing_col")],
                    ..Default::default()
                },
            )]),
        };
        assert!(matches!(
            validate_layout(
                Benchmark::Tpch,
                Format::Parquet,
                &GeneratorOptions::Default,
                &missing_partition_col
            ),
            Err(Error::InvalidLayout(_))
        ));

        let nested_partition_col = LayoutSpec {
            tables: BTreeMap::from([(
                "vectors".to_owned(),
                TableLayoutSpec {
                    partition_by: vec![PartitionKey::identity("embedding")],
                    ..Default::default()
                },
            )]),
        };
        assert!(matches!(
            validate_layout(
                "vector_search".parse().unwrap(),
                Format::Parquet,
                &GeneratorOptions::Default,
                &nested_partition_col
            ),
            Err(Error::InvalidLayout(_))
        ));

        let conflicting_partition_sort = LayoutSpec {
            tables: BTreeMap::from([(
                "orders".to_owned(),
                TableLayoutSpec {
                    partition_by: vec![PartitionKey::identity("o_orderstatus")],
                    sort: vec![SortKey {
                        column: "o_orderstatus".to_owned(),
                        direction: SortDirection::Desc,
                        nulls: NullOrder::Last,
                    }],
                    ..Default::default()
                },
            )]),
        };
        assert!(matches!(
            validate_layout(
                Benchmark::Tpch,
                Format::Parquet,
                &GeneratorOptions::Default,
                &conflicting_partition_sort
            ),
            Err(Error::InvalidLayout(_))
        ));
    }
}
