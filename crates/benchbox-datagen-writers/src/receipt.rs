use std::cmp::Ordering;
use std::io::{self, Write};

use arrow::datatypes::{DataType, Schema, i256};
use parquet::basic::{ConvertedType, LogicalType, Type as PhysicalType};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::statistics::Statistics;
use serde_json::{Map, Number, Value, json};
use sha2::{Digest, Sha256};

use crate::Error;

const FIELD_ID_KEY: &str = "PARQUET:field_id";

pub struct DigestWriter<W> {
    inner: W,
    bytes: u64,
    hasher: Sha256,
}

impl<W> DigestWriter<W> {
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            bytes: 0,
            hasher: Sha256::new(),
        }
    }

    pub fn into_parts(self) -> (W, u64, String) {
        let digest = self.hasher.finalize();
        (self.inner, self.bytes, hex(&digest))
    }
}

impl<W: Write> Write for DigestWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.hasher.update(&buf[..written]);
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[usize::from(byte >> 4)] as char);
        out.push(DIGITS[usize::from(byte & 0x0f)] as char);
    }
    out
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Class {
    Bool,
    Int,
    Uint,
    Float,
    Decimal,
    Utf8,
    Hex,
    Unbounded,
}

impl Class {
    fn name(self) -> &'static str {
        match self {
            Self::Bool => "bool",
            Self::Int => "int",
            Self::Uint => "uint",
            Self::Float => "float",
            Self::Decimal => "decimal",
            Self::Utf8 => "utf8",
            Self::Hex => "hex",
            Self::Unbounded => "none",
        }
    }

    fn of(column: &ColumnChunkMetaData) -> Self {
        let descr = column.column_descr();
        let logical = descr.logical_type_ref();
        let converted = descr.converted_type();
        let decimal =
            matches!(logical, Some(LogicalType::Decimal(_))) || converted == ConvertedType::DECIMAL;
        let unsigned = matches!(logical, Some(LogicalType::Integer(int)) if !int.is_signed)
            || matches!(
                converted,
                ConvertedType::UINT_8
                    | ConvertedType::UINT_16
                    | ConvertedType::UINT_32
                    | ConvertedType::UINT_64
            );
        let text = matches!(
            logical,
            Some(LogicalType::String | LogicalType::Enum | LogicalType::Json)
        ) || matches!(
            converted,
            ConvertedType::UTF8 | ConvertedType::ENUM | ConvertedType::JSON
        );
        let unordered =
            matches!(logical, Some(LogicalType::Float16)) || converted == ConvertedType::INTERVAL;
        match descr.physical_type() {
            PhysicalType::BOOLEAN => Self::Bool,
            PhysicalType::INT32 | PhysicalType::INT64 if decimal => Self::Decimal,
            PhysicalType::INT32 | PhysicalType::INT64 if unsigned => Self::Uint,
            PhysicalType::INT32 | PhysicalType::INT64 => Self::Int,
            PhysicalType::FLOAT | PhysicalType::DOUBLE => Self::Float,
            PhysicalType::INT96 => Self::Unbounded,
            PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                if decimal {
                    Self::Decimal
                } else if unordered {
                    Self::Unbounded
                } else if text {
                    Self::Utf8
                } else {
                    Self::Hex
                }
            }
        }
    }
}

#[derive(Clone)]
enum Val {
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    Decimal(i256),
    Bytes(Vec<u8>),
}

impl Val {
    fn order(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Uint(a), Self::Uint(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => a.total_cmp(b),
            (Self::Decimal(a), Self::Decimal(b)) => a.cmp(b),
            (Self::Bytes(a), Self::Bytes(b)) => a.cmp(b),
            _ => Ordering::Equal,
        }
    }

    fn json(&self, class: Class) -> Option<Value> {
        match self {
            Self::Bool(value) => Some(Value::Bool(*value)),
            Self::Int(value) => Some(json!(value)),
            Self::Uint(value) => Some(json!(value)),
            Self::Float(value) => Number::from_f64(*value).map(Value::Number),
            Self::Decimal(value) => Some(Value::String(value.to_string())),
            Self::Bytes(bytes) if class == Class::Utf8 => std::str::from_utf8(bytes)
                .ok()
                .map(|s| Value::String(s.to_owned())),
            Self::Bytes(bytes) => Some(Value::String(hex(bytes))),
        }
    }
}

fn decimal_from_be(bytes: &[u8]) -> Option<i256> {
    if bytes.is_empty() || bytes.len() > 32 {
        return None;
    }
    let fill = if bytes[0] & 0x80 == 0 { 0x00 } else { 0xff };
    let mut padded = [fill; 32];
    padded[32 - bytes.len()..].copy_from_slice(bytes);
    Some(i256::from_be_bytes(padded))
}

fn float(value: f64, lower: bool) -> Option<Val> {
    if value.is_nan() {
        None
    } else if value == 0.0 {
        Some(Val::Float(if lower { -0.0 } else { 0.0 }))
    } else {
        Some(Val::Float(value))
    }
}

fn bound(stats: &Statistics, class: Class, lower: bool) -> Option<Val> {
    let exact = if lower {
        stats.min_is_exact()
    } else {
        stats.max_is_exact()
    };
    if !exact {
        return None;
    }
    let bytes = if lower {
        stats.min_bytes_opt()
    } else {
        stats.max_bytes_opt()
    }?;
    match (stats, class) {
        (Statistics::Boolean(s), Class::Bool) => {
            Some(Val::Bool(*if lower { s.min_opt() } else { s.max_opt() }?))
        }
        (Statistics::Int32(s), class) => {
            let value = *if lower { s.min_opt() } else { s.max_opt() }?;
            match class {
                Class::Int => Some(Val::Int(i64::from(value))),
                Class::Uint => Some(Val::Uint(u64::from(value as u32))),
                Class::Decimal => Some(Val::Decimal(i256::from_i128(i128::from(value)))),
                _ => None,
            }
        }
        (Statistics::Int64(s), class) => {
            let value = *if lower { s.min_opt() } else { s.max_opt() }?;
            match class {
                Class::Int => Some(Val::Int(value)),
                Class::Uint => Some(Val::Uint(value as u64)),
                Class::Decimal => Some(Val::Decimal(i256::from_i128(i128::from(value)))),
                _ => None,
            }
        }
        (Statistics::Float(s), Class::Float) => float(
            f64::from(*if lower { s.min_opt() } else { s.max_opt() }?),
            lower,
        ),
        (Statistics::Double(s), Class::Float) => {
            float(*if lower { s.min_opt() } else { s.max_opt() }?, lower)
        }
        (Statistics::ByteArray(_) | Statistics::FixedLenByteArray(_), Class::Decimal) => {
            decimal_from_be(bytes).map(Val::Decimal)
        }
        (Statistics::ByteArray(_) | Statistics::FixedLenByteArray(_), Class::Utf8 | Class::Hex) => {
            Some(Val::Bytes(bytes.to_vec()))
        }
        _ => None,
    }
}

fn aggregate(
    chunks: &[&ColumnChunkMetaData],
    class: Class,
    lower: bool,
) -> Result<Option<Val>, Error> {
    let mut best: Option<Val> = None;
    for chunk in chunks {
        let stats = chunk.statistics();
        let empty = chunk.num_values() == 0
            || stats.is_some_and(|s| s.null_count_opt() == Some(chunk.num_values() as u64));
        if empty {
            continue;
        }
        let Some(value) = stats.and_then(|s| bound(s, class, lower)) else {
            return Ok(None);
        };
        best = Some(match best {
            Some(current) => {
                let keep = match current.order(&value) {
                    Ordering::Greater => !lower,
                    Ordering::Less => lower,
                    Ordering::Equal => true,
                };
                if keep { current } else { value }
            }
            None => value,
        });
    }
    Ok(best)
}

fn counted(
    chunks: &[&ColumnChunkMetaData],
    count: impl Fn(&Statistics) -> Option<u64>,
) -> Option<u64> {
    chunks.iter().try_fold(0u64, |total, chunk| {
        let value = count(chunk.statistics()?)?;
        total.checked_add(value)
    })
}

fn schema_field_id(schema: &Schema, path: &[String]) -> Option<i32> {
    let (first, rest) = path.split_first()?;
    let mut field = schema.field_with_name(first).ok()?;
    for part in rest {
        field = match field.data_type() {
            DataType::Struct(children) => children.iter().find(|c| c.name() == part)?,
            _ => return None,
        };
    }
    field.metadata().get(FIELD_ID_KEY)?.parse().ok()
}

fn unsigned(value: i64, what: &str) -> Result<u64, Error> {
    u64::try_from(value)
        .map_err(|_| Error::Metadata(format!("negative {what} in parquet metadata: {value}")))
}

pub fn file_metrics(metadata: &ParquetMetaData, schema: &Schema) -> Result<Value, Error> {
    let groups = metadata.row_groups();
    let mut offsets = Vec::with_capacity(groups.len());
    let mut counts = Vec::with_capacity(groups.len());
    let mut rows = 0u64;
    for group in groups {
        let start = group
            .columns()
            .iter()
            .map(|column| column.byte_range().0)
            .min()
            .ok_or_else(|| Error::Metadata("row group without columns".to_owned()))?;
        let count = unsigned(group.num_rows(), "row count")?;
        offsets.push(start);
        counts.push(count);
        rows = rows
            .checked_add(count)
            .ok_or_else(|| Error::Metadata("row count overflow".to_owned()))?;
    }
    if rows != unsigned(metadata.file_metadata().num_rows(), "row count")? {
        return Err(Error::Metadata(
            "file row count differs from the sum of row groups".to_owned(),
        ));
    }

    let width = groups.first().map_or(0, |group| group.columns().len());
    let mut columns = Vec::with_capacity(width);
    for index in 0..width {
        let chunks: Vec<&ColumnChunkMetaData> = groups
            .iter()
            .map(|group| {
                group
                    .columns()
                    .get(index)
                    .ok_or_else(|| Error::Metadata("row groups disagree on columns".to_owned()))
            })
            .collect::<Result<_, _>>()?;
        let first = chunks[0];
        let path = first.column_path().parts().to_vec();
        let mut column = Map::new();
        let id = first
            .column_descr()
            .self_type()
            .get_basic_info()
            .has_id()
            .then(|| first.column_descr().self_type().get_basic_info().id())
            .or_else(|| schema_field_id(schema, &path));
        column.insert("path".to_owned(), json!(path));
        if let Some(id) = id {
            column.insert("id".to_owned(), json!(id));
        }
        let mut compressed = 0u64;
        let mut values = 0u64;
        for chunk in &chunks {
            compressed += unsigned(chunk.compressed_size(), "compressed size")?;
            values += unsigned(chunk.num_values(), "value count")?;
        }
        column.insert("compressed_size".to_owned(), json!(compressed));
        column.insert("values".to_owned(), json!(values));
        if let Some(nulls) = counted(&chunks, Statistics::null_count_opt) {
            column.insert("nulls".to_owned(), json!(nulls));
        }
        let class = Class::of(first);
        if class == Class::Float
            && let Some(nans) = counted(&chunks, Statistics::nan_count_opt)
        {
            column.insert("nans".to_owned(), json!(nans));
        }
        let min = aggregate(&chunks, class, true)?.and_then(|v| v.json(class));
        let max = aggregate(&chunks, class, false)?.and_then(|v| v.json(class));
        if min.is_some() || max.is_some() {
            column.insert("bound_type".to_owned(), json!(class.name()));
        }
        if let Some(min) = min {
            column.insert("min".to_owned(), min);
        }
        if let Some(max) = max {
            column.insert("max".to_owned(), max);
        }
        columns.push(Value::Object(column));
    }

    Ok(json!({
        "rows": rows,
        "offsets": offsets,
        "groups": counts,
        "columns": columns,
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        ArrayRef, BinaryArray, Decimal128Array, Float64Array, Int32Array, Int64Array, StringArray,
        UInt64Array,
    };
    use arrow::datatypes::Field;
    use arrow::record_batch::RecordBatch;
    use bytes::Bytes;
    use parquet::file::metadata::ParquetMetaDataReader;

    use super::*;
    use crate::{Compression, EncoderThreads, ParallelParquetWriter};

    const ROWS: i64 = 2500;
    const GROUP: usize = 1000;

    fn keyed(name: &str, data_type: DataType, nullable: bool, id: Option<i32>) -> Field {
        let field = Field::new(name, data_type, nullable);
        match id {
            Some(id) => field.with_metadata([(FIELD_ID_KEY.to_owned(), id.to_string())]),
            None => field,
        }
    }

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            keyed("id", DataType::Int64, false, Some(7)),
            keyed("u", DataType::UInt64, false, None),
            keyed("f", DataType::Float64, true, None),
            keyed("zeros", DataType::Float64, false, None),
            keyed("nan", DataType::Float64, false, None),
            keyed("s", DataType::Utf8, true, None),
            keyed("long", DataType::Utf8, false, None),
            keyed("d", DataType::Decimal128(20, 3), false, None),
            keyed("b", DataType::Binary, false, None),
            keyed("empty", DataType::Int32, true, None),
        ]))
    }

    fn float(i: i64) -> Option<f64> {
        (i % 10 != 0).then_some((i as f64 - 1200.5) * 0.5)
    }

    fn text(i: i64) -> Option<String> {
        (i % 13 != 0).then(|| format!("s{:05}", (i * 7919) % ROWS))
    }

    fn long(i: i64) -> String {
        format!("{}{:04}", "x".repeat(100), i)
    }

    fn decimal(i: i64) -> i128 {
        (i128::from(i) - 1250) * 1_000_000_000_000_000
    }

    fn binary(i: i64) -> Vec<u8> {
        vec![(i % 251) as u8, 0xff, (i % 3) as u8]
    }

    fn batch(range: std::ops::Range<i64>) -> RecordBatch {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(range.clone())),
            Arc::new(UInt64Array::from_iter_values(
                range.clone().map(|i| i as u64 + (1 << 63)),
            )),
            Arc::new(Float64Array::from_iter(range.clone().map(float))),
            Arc::new(Float64Array::from_iter_values(
                range.clone().map(|i| if i % 2 == 0 { 0.0 } else { -0.0 }),
            )),
            Arc::new(Float64Array::from_iter_values(
                range.clone().map(|_| f64::NAN),
            )),
            Arc::new(StringArray::from_iter(range.clone().map(text))),
            Arc::new(StringArray::from_iter_values(range.clone().map(long))),
            Arc::new(
                Decimal128Array::from_iter_values(range.clone().map(decimal))
                    .with_precision_and_scale(20, 3)
                    .unwrap(),
            ),
            Arc::new(BinaryArray::from_iter_values(range.clone().map(binary))),
            Arc::new(Int32Array::from(vec![
                None;
                (range.end - range.start) as usize
            ])),
        ];
        RecordBatch::try_new(schema(), columns).unwrap()
    }

    fn write(with_metadata: bool) -> (Vec<u8>, Option<ParquetMetaData>, u64, String) {
        let mut writer = ParallelParquetWriter::new(
            DigestWriter::new(Vec::new()),
            schema(),
            Compression::Zstd,
            &[],
            None,
            Some(GROUP),
            EncoderThreads::new(2).unwrap(),
        )
        .unwrap();
        for range in [0..700, 700..1800, 1800..ROWS] {
            writer.write(&batch(range)).unwrap();
        }
        let (sink, metadata) = if with_metadata {
            let (sink, metadata) = writer.finish_with_metadata().unwrap();
            (sink, Some(metadata))
        } else {
            (writer.finish_counted().unwrap().0, None)
        };
        let (file, bytes, digest) = sink.into_parts();
        assert_eq!(bytes, file.len() as u64);
        (file, metadata, bytes, digest)
    }

    fn column<'a>(metrics: &'a Value, name: &str) -> &'a Map<String, Value> {
        metrics["columns"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["path"] == json!([name]))
            .unwrap()
            .as_object()
            .unwrap()
    }

    #[test]
    fn digest_matches_known_vector_and_counts_partial_writes() {
        struct OneByte(Vec<u8>);
        impl Write for OneByte {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                self.0.push(buf[0]);
                Ok(1)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut digest = DigestWriter::new(OneByte(Vec::new()));
        digest.write_all(b"abc").unwrap();
        let (inner, bytes, hash) = digest.into_parts();
        assert_eq!(inner.0, b"abc");
        assert_eq!(bytes, 3);
        assert_eq!(
            hash,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn capture_leaves_bytes_unchanged_and_hashes_the_exact_file() {
        let (plain, _, _, _) = write(false);
        let (captured, metadata, bytes, digest) = write(true);
        assert_eq!(plain, captured);
        assert_eq!(bytes, captured.len() as u64);
        let independent = Sha256::digest(&captured);
        assert_eq!(digest, hex(&independent));
        let reread = ParquetMetaDataReader::new()
            .parse_and_finish(&Bytes::from(captured))
            .unwrap();
        let metadata = metadata.unwrap();
        assert_eq!(metadata.num_row_groups(), 3);
        assert_eq!(
            file_metrics(&metadata, &schema()).unwrap(),
            file_metrics(&reread, &schema()).unwrap()
        );
    }

    #[test]
    fn metrics_aggregate_row_groups_against_the_source_values() {
        let (file, metadata, _, _) = write(true);
        let metrics = file_metrics(&metadata.unwrap(), &schema()).unwrap();
        assert_eq!(metrics["rows"], json!(ROWS));
        assert_eq!(metrics["groups"], json!([1000, 1000, 500]));

        let reread = ParquetMetaDataReader::new()
            .parse_and_finish(&Bytes::from(file.clone()))
            .unwrap();
        let expected: Vec<u64> = reread
            .row_groups()
            .iter()
            .map(|group| {
                group
                    .columns()
                    .iter()
                    .map(|c| {
                        c.dictionary_page_offset()
                            .map_or(c.data_page_offset(), |d| d.min(c.data_page_offset()))
                            as u64
                    })
                    .min()
                    .unwrap()
            })
            .collect();
        assert_eq!(metrics["offsets"], json!(expected));
        assert_eq!(expected[0], 4);
        assert!(expected.windows(2).all(|w| w[0] < w[1]));
        assert!(expected[2] < file.len() as u64);

        let id = column(&metrics, "id");
        assert_eq!(id["id"], json!(7));
        assert_eq!(id["bound_type"], json!("int"));
        assert_eq!((&id["min"], &id["max"]), (&json!(0), &json!(ROWS - 1)));
        assert_eq!(id["values"], json!(ROWS));
        assert_eq!(id["nulls"], json!(0));
        assert!(id["compressed_size"].as_u64().unwrap() > 0);
        assert!(column(&metrics, "u").get("id").is_none());

        let u = column(&metrics, "u");
        assert_eq!(u["bound_type"], json!("uint"));
        assert_eq!(u["min"], json!(1u64 << 63));
        assert_eq!(u["max"], json!((1u64 << 63) + ROWS as u64 - 1));

        let present: Vec<f64> = (0..ROWS).filter_map(float).collect();
        let f = column(&metrics, "f");
        assert_eq!(f["bound_type"], json!("float"));
        assert_eq!(
            f["min"],
            json!(present.iter().cloned().fold(f64::MAX, f64::min))
        );
        assert_eq!(
            f["max"],
            json!(present.iter().cloned().fold(f64::MIN, f64::max))
        );
        assert_eq!(f["nulls"], json!((0..ROWS).filter(|i| i % 10 == 0).count()));

        let zeros = column(&metrics, "zeros");
        assert!(zeros["min"].as_f64().unwrap().is_sign_negative());
        assert_eq!(zeros["min"].as_f64().unwrap(), 0.0);
        assert!(zeros["max"].as_f64().unwrap().is_sign_positive());
        assert_eq!(zeros["max"].as_f64().unwrap(), 0.0);

        let nan = column(&metrics, "nan");
        assert!(nan.get("min").is_none() && nan.get("max").is_none());
        assert!(nan.get("bound_type").is_none());

        let strings: Vec<String> = (0..ROWS).filter_map(text).collect();
        let s = column(&metrics, "s");
        assert_eq!(s["bound_type"], json!("utf8"));
        assert_eq!(s["min"], json!(strings.iter().min().unwrap()));
        assert_eq!(s["max"], json!(strings.iter().max().unwrap()));

        let truncated = column(&metrics, "long");
        assert!(truncated.get("min").is_none() && truncated.get("max").is_none());

        let d = column(&metrics, "d");
        assert_eq!(d["bound_type"], json!("decimal"));
        assert_eq!(d["min"], json!(decimal(0).to_string()));
        assert_eq!(d["max"], json!(decimal(ROWS - 1).to_string()));

        let blobs: Vec<Vec<u8>> = (0..ROWS).map(binary).collect();
        let b = column(&metrics, "b");
        assert_eq!(b["bound_type"], json!("hex"));
        assert_eq!(b["min"], json!(hex(blobs.iter().min().unwrap())));
        assert_eq!(b["max"], json!(hex(blobs.iter().max().unwrap())));

        let empty = column(&metrics, "empty");
        assert_eq!(empty["nulls"], empty["values"]);
        assert!(empty.get("min").is_none() && empty.get("bound_type").is_none());
    }
}
