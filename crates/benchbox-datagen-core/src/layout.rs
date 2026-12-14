use std::collections::{BTreeMap, BTreeSet};

use arrow::datatypes::SchemaRef;
use serde_json::{Map, Value};

use crate::{Benchmark, Error, Format, GeneratorOptions, generate};

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

fn sha256_hex(input: &[u8]) -> String {
    let mut state: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (input.len() as u64) * 8;
    let mut padded = Vec::with_capacity((input.len() + 9).div_ceil(64) * 64);
    padded.extend_from_slice(input);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[4 * i],
                chunk[4 * i + 1],
                chunk[4 * i + 2],
                chunk[4 * i + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = state;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (slot, delta) in state.iter_mut().zip([a, b, c, d, e, f, g, h]) {
            *slot = slot.wrapping_add(delta);
        }
    }

    state
        .iter()
        .map(|word| format!("{word:08x}"))
        .collect::<String>()
}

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
    pub fn is_empty(&self) -> bool {
        self.row_group_rows.is_none()
            && self.data_page_size_bytes.is_none()
            && self.statistics.is_none()
            && self.page_index.is_none()
            && self.bloom_filters.is_empty()
            && self.column_encodings.is_empty()
            && self.dictionary_columns.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TableLayoutSpec {
    pub sort: Vec<SortKey>,
    pub clustering: Option<ClusteringSpec>,
    pub partition_by: Vec<PartitionKey>,
    pub parquet: ParquetLayoutOptions,
}

impl TableLayoutSpec {
    pub fn is_empty(&self) -> bool {
        self.sort.is_empty()
            && self.clustering.is_none()
            && self.partition_by.is_empty()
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
    pub spec_json: String,
    pub hash: String,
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

    if !spec.sort.is_empty() {
        let mut seen = BTreeSet::new();
        let mut keys = Vec::with_capacity(spec.sort.len());
        for key in &spec.sort {
            let canonical = resolve_column(table, schema, &key.column)?;
            if !seen.insert(canonical) {
                return Err(invalid_layout(format!(
                    "duplicate sort column {canonical:?} for table {table:?}"
                )));
            }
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
        for column in &clustering.columns {
            let canonical = resolve_column(table, schema, column)?;
            if !seen.insert(canonical) {
                return Err(invalid_layout(format!(
                    "duplicate clustering column {canonical:?} for table {table:?}"
                )));
            }
            columns.push(Value::String(canonical.to_owned()));
        }
        let mut entry = Map::new();
        entry.insert("columns".to_owned(), Value::Array(columns));
        entry.insert(
            "method".to_owned(),
            Value::String(clustering.method.as_str().to_owned()),
        );
        root.insert("clustering".to_owned(), Value::Object(entry));
    }

    if !spec.partition_by.is_empty() {
        let mut seen = BTreeSet::new();
        let mut keys = Vec::with_capacity(spec.partition_by.len());
        for key in &spec.partition_by {
            let canonical = resolve_column(table, schema, &key.column)?;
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
            let mut entry = Map::new();
            entry.insert("column".to_owned(), Value::String(canonical.to_owned()));
            entry.insert("transform".to_owned(), key.transform.to_json());
            keys.push(Value::Object(entry));
        }
        root.insert("partition_by".to_owned(), Value::Array(keys));
    }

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
    let hash = sha256_hex(spec_json.as_bytes());

    Ok(NormalizedTableLayout {
        table,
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
    if layout.is_empty() {
        for table_name in layout.tables.keys() {
            benchmark.table(table_name)?;
        }
        return Ok(BTreeMap::new());
    }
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
    use sha2::{Digest, Sha256};

    use super::*;

    #[test]
    fn sha256_hex_matches_reference_crate() {
        for sample in [
            &b""[..],
            &b"abc"[..],
            &[b'a'; 55],
            &[b'a'; 56],
            &[b'a'; 64],
            &[b'x'; 200],
        ] {
            let expected: String = Sha256::digest(sample)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            assert_eq!(sha256_hex(sample), expected);
        }
    }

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
    }
}
