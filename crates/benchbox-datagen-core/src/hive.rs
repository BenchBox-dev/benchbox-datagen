use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Decimal128Builder, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int32Builder,
    Int64Array, LargeStringArray, StringArray, StringBuilder, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
};
use arrow::datatypes::{DataType, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;

use crate::Error;
use crate::layout::{PartitionKey, PartitionTransform};

pub const HIVE_NULL_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

const FNV_OFFSET_BASIS: u64 = 0xcbf29ce484222325;
const FNV_PRIME: u64 = 0x100000001b3;

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash = FNV_OFFSET_BASIS;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

pub(crate) fn escape_hive_path_name(raw: &str) -> String {
    if raw.is_empty() {
        return HIVE_NULL_PARTITION.to_owned();
    }
    if raw == "." {
        return "%2E".to_owned();
    }
    if raw == ".." {
        return "%2E%2E".to_owned();
    }
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        let needs_escape = ch.is_ascii() && {
            let b = ch as u8;
            b <= 0x1F
                || b == 0x7F
                || matches!(
                    b,
                    b'"' | b'#'
                        | b'%'
                        | b'\''
                        | b'*'
                        | b'/'
                        | b':'
                        | b'='
                        | b'?'
                        | b'\\'
                        | b'['
                        | b']'
                        | b'^'
                        | b'{'
                        | b'}'
                )
        };
        if needs_escape {
            let _ = write!(out, "%{:02X}", ch as u8);
        } else {
            out.push(ch);
        }
    }
    out
}

pub(crate) fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let year = (y + i64::from(m <= 2)) as i32;
    (year, m, d)
}

pub(crate) fn partition_dir_key(key: &PartitionKey) -> String {
    match key.transform {
        PartitionTransform::Identity => key.column.clone(),
        PartitionTransform::Year => format!("{}_year", key.column),
        PartitionTransform::Month => format!("{}_month", key.column),
        PartitionTransform::Day => format!("{}_day", key.column),
        PartitionTransform::Hour => format!("{}_hour", key.column),
        PartitionTransform::Bucket(n) => format!("{}_bucket_{n}", key.column),
        PartitionTransform::Truncate(w) => format!("{}_trunc_{w}", key.column),
    }
}

pub(crate) fn validate_partition_keys(
    table: &str,
    schema: &SchemaRef,
    keys: &[PartitionKey],
    hive_drop_columns: Option<bool>,
) -> Result<(), Error> {
    let drop_partition_columns = hive_drop_columns.unwrap_or(false);
    if keys.is_empty() {
        return Err(Error::InvalidLayout(format!(
            "hive_partitioning for table {table:?} requires at least one partition_by key"
        )));
    }
    let mut dropped = BTreeSet::new();
    for key in keys {
        let field = schema.field_with_name(&key.column).map_err(|e| {
            Error::InvalidLayout(format!(
                "partition column {:?} not in schema for table {table:?}: {e}",
                key.column
            ))
        })?;
        let dt = field.data_type();
        let valid = match key.transform {
            PartitionTransform::Identity
                if hive_drop_columns.is_none()
                    && matches!(dt, DataType::Time32(_) | DataType::Time64(_)) =>
            {
                true
            }
            PartitionTransform::Identity => matches!(
                dt,
                DataType::Boolean
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Float32
                    | DataType::Float64
                    | DataType::Decimal128(_, _)
                    | DataType::Date32
                    | DataType::Date64
                    | DataType::Timestamp(_, _)
                    | DataType::Utf8
                    | DataType::LargeUtf8
            ),
            PartitionTransform::Year | PartitionTransform::Month | PartitionTransform::Day => {
                matches!(
                    dt,
                    DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
                )
            }
            PartitionTransform::Hour => matches!(dt, DataType::Timestamp(_, _)),
            PartitionTransform::Bucket(n) => {
                if n > i32::MAX as u32 + 1 {
                    return Err(Error::InvalidLayout(format!(
                        "bucket({n}) exceeds the Int32 bucket ID range"
                    )));
                }
                n > 0
                    && matches!(
                        dt,
                        DataType::Boolean
                            | DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Date32
                            | DataType::Date64
                            | DataType::Timestamp(_, _)
                            | DataType::Decimal128(_, _)
                            | DataType::Utf8
                            | DataType::LargeUtf8
                            | DataType::Binary
                    )
            }
            PartitionTransform::Truncate(w) => {
                w > 0
                    && matches!(
                        dt,
                        DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Decimal128(_, _)
                            | DataType::Utf8
                            | DataType::LargeUtf8
                    )
            }
        };
        if !valid {
            return Err(Error::InvalidLayout(format!(
                "partition key {table}.{} with transform {:?} does not support type {dt}",
                key.column, key.transform
            )));
        }
        if drop_partition_columns && key.transform == PartitionTransform::Identity {
            dropped.insert(key.column.as_str());
        }
    }
    if drop_partition_columns && dropped.len() >= schema.fields().len() {
        return Err(Error::InvalidLayout(format!(
            "hive_partitioning with drop_partition_columns=true for table {table:?} would drop all columns"
        )));
    }
    Ok(())
}

pub(crate) fn partition_sort_data_type(
    schema: &SchemaRef,
    key: &PartitionKey,
) -> Result<DataType, Error> {
    let dt = schema
        .field_with_name(&key.column)
        .map_err(|e| Error::InvalidLayout(format!("partition column {:?}: {e}", key.column)))?
        .data_type()
        .clone();
    Ok(match key.transform {
        PartitionTransform::Identity => match dt {
            DataType::LargeUtf8 => DataType::Utf8,
            other => other,
        },
        PartitionTransform::Year | PartitionTransform::Bucket(_) => DataType::Int32,
        PartitionTransform::Month | PartitionTransform::Day | PartitionTransform::Hour => {
            DataType::Utf8
        }
        PartitionTransform::Truncate(_) => match dt {
            DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => DataType::Int64,
            other => other,
        },
    })
}

pub(crate) fn projected_schema_and_indices(
    schema: &SchemaRef,
    keys: &[PartitionKey],
    drop_partition_columns: bool,
) -> (SchemaRef, Vec<usize>) {
    if !drop_partition_columns {
        return (schema.clone(), (0..schema.fields().len()).collect());
    }
    let dropped: BTreeSet<&str> = keys
        .iter()
        .filter(|k| k.transform == PartitionTransform::Identity)
        .map(|k| k.column.as_str())
        .collect();
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut indices = Vec::with_capacity(schema.fields().len());
    for (idx, field) in schema.fields().iter().enumerate() {
        if !dropped.contains(field.name().as_str()) {
            fields.push(field.clone());
            indices.push(idx);
        }
    }
    (
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        indices,
    )
}

pub(crate) fn project_batch(
    batch: &RecordBatch,
    projected_schema: &SchemaRef,
    indices: &[usize],
) -> Result<RecordBatch, Error> {
    if indices.len() == batch.num_columns() {
        return Ok(batch.clone());
    }
    let cols = indices
        .iter()
        .map(|&idx| batch.column(idx).clone())
        .collect::<Vec<_>>();
    RecordBatch::try_new(projected_schema.clone(), cols)
        .map_err(|e| Error::Encode(format!("failed to project partitioned batch: {e}")))
}

fn timestamp_to_secs(value: i64, unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => value,
        TimeUnit::Millisecond => value.div_euclid(1_000),
        TimeUnit::Microsecond => value.div_euclid(1_000_000),
        TimeUnit::Nanosecond => value.div_euclid(1_000_000_000),
    }
}

fn extract_days_and_hour(col: &ArrayRef, row: usize) -> Result<Option<(i64, u32)>, Error> {
    if col.is_null(row) {
        return Ok(None);
    }
    match col.data_type() {
        DataType::Date32 => {
            let v = col
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("Date32")
                .value(row);
            Ok(Some((i64::from(v), 0)))
        }
        DataType::Date64 => {
            let v = col
                .as_any()
                .downcast_ref::<Date64Array>()
                .expect("Date64")
                .value(row);
            Ok(Some((v.div_euclid(86_400_000), 0)))
        }
        DataType::Timestamp(unit, _) => {
            let raw = match unit {
                TimeUnit::Second => col
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .expect("TimestampSecond")
                    .value(row),
                TimeUnit::Millisecond => col
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .expect("TimestampMillisecond")
                    .value(row),
                TimeUnit::Microsecond => col
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .expect("TimestampMicrosecond")
                    .value(row),
                TimeUnit::Nanosecond => col
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .expect("TimestampNanosecond")
                    .value(row),
            };
            let secs = timestamp_to_secs(raw, *unit);
            let days = secs.div_euclid(86_400);
            let hour = (secs.rem_euclid(86_400) / 3600) as u32;
            Ok(Some((days, hour)))
        }
        other => Err(Error::InvalidLayout(format!(
            "temporal partition transform unsupported on type {other}"
        ))),
    }
}

fn compute_bucket_array(col: &ArrayRef, buckets: u32) -> Result<ArrayRef, Error> {
    let n = col.len();
    let m = u64::from(buckets);
    let mut builder = Int32Builder::with_capacity(n);
    match col.data_type() {
        DataType::Boolean => {
            let arr = col
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("Boolean");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value((fnv1a_64(&[u8::from(arr.value(i))]) % m) as i32);
                }
            }
        }
        DataType::Int8 => {
            let arr = col.as_any().downcast_ref::<Int8Array>().expect("Int8");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(
                        (fnv1a_64(&i64::from(arr.value(i)).to_le_bytes()) % m) as i32,
                    );
                }
            }
        }
        DataType::Int16 => {
            let arr = col.as_any().downcast_ref::<Int16Array>().expect("Int16");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(
                        (fnv1a_64(&i64::from(arr.value(i)).to_le_bytes()) % m) as i32,
                    );
                }
            }
        }
        DataType::Int32 => {
            let arr = col.as_any().downcast_ref::<Int32Array>().expect("Int32");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(
                        (fnv1a_64(&i64::from(arr.value(i)).to_le_bytes()) % m) as i32,
                    );
                }
            }
        }
        DataType::Int64 => {
            let arr = col.as_any().downcast_ref::<Int64Array>().expect("Int64");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value((fnv1a_64(&arr.value(i).to_le_bytes()) % m) as i32);
                }
            }
        }
        DataType::UInt8 => {
            let arr = col.as_any().downcast_ref::<UInt8Array>().expect("UInt8");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(
                        (fnv1a_64(&u64::from(arr.value(i)).to_le_bytes()) % m) as i32,
                    );
                }
            }
        }
        DataType::UInt16 => {
            let arr = col.as_any().downcast_ref::<UInt16Array>().expect("UInt16");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(
                        (fnv1a_64(&u64::from(arr.value(i)).to_le_bytes()) % m) as i32,
                    );
                }
            }
        }
        DataType::UInt32 => {
            let arr = col.as_any().downcast_ref::<UInt32Array>().expect("UInt32");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(
                        (fnv1a_64(&u64::from(arr.value(i)).to_le_bytes()) % m) as i32,
                    );
                }
            }
        }
        DataType::UInt64 => {
            let arr = col.as_any().downcast_ref::<UInt64Array>().expect("UInt64");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value((fnv1a_64(&arr.value(i).to_le_bytes()) % m) as i32);
                }
            }
        }
        DataType::Date32 => {
            let arr = col.as_any().downcast_ref::<Date32Array>().expect("Date32");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(
                        (fnv1a_64(&i64::from(arr.value(i)).to_le_bytes()) % m) as i32,
                    );
                }
            }
        }
        DataType::Date64 => {
            let arr = col.as_any().downcast_ref::<Date64Array>().expect("Date64");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value((fnv1a_64(&arr.value(i).to_le_bytes()) % m) as i32);
                }
            }
        }
        DataType::Timestamp(unit, _) => {
            for i in 0..n {
                if col.is_null(i) {
                    builder.append_null();
                } else {
                    let v = match unit {
                        TimeUnit::Second => col
                            .as_any()
                            .downcast_ref::<TimestampSecondArray>()
                            .expect("ts")
                            .value(i),
                        TimeUnit::Millisecond => col
                            .as_any()
                            .downcast_ref::<TimestampMillisecondArray>()
                            .expect("ts")
                            .value(i),
                        TimeUnit::Microsecond => col
                            .as_any()
                            .downcast_ref::<TimestampMicrosecondArray>()
                            .expect("ts")
                            .value(i),
                        TimeUnit::Nanosecond => col
                            .as_any()
                            .downcast_ref::<TimestampNanosecondArray>()
                            .expect("ts")
                            .value(i),
                    };
                    builder.append_value((fnv1a_64(&v.to_le_bytes()) % m) as i32);
                }
            }
        }
        DataType::Decimal128(_, _) => {
            let arr = col
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("Decimal128");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value((fnv1a_64(&arr.value(i).to_le_bytes()) % m) as i32);
                }
            }
        }
        DataType::Utf8 => {
            let arr = col.as_any().downcast_ref::<StringArray>().expect("Utf8");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value((fnv1a_64(arr.value(i).as_bytes()) % m) as i32);
                }
            }
        }
        DataType::LargeUtf8 => {
            let arr = col
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("LargeUtf8");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value((fnv1a_64(arr.value(i).as_bytes()) % m) as i32);
                }
            }
        }
        DataType::Binary => {
            let arr = col.as_any().downcast_ref::<BinaryArray>().expect("Binary");
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value((fnv1a_64(arr.value(i)) % m) as i32);
                }
            }
        }
        other => {
            return Err(Error::InvalidLayout(format!(
                "bucket partition transform unsupported on type {other}"
            )));
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn compute_truncate_array(col: &ArrayRef, width: u32, hive_paths: bool) -> Result<ArrayRef, Error> {
    let n = col.len();
    let w_i128 = i128::from(width);
    let w_u64 = u64::from(width);
    match col.data_type() {
        DataType::Utf8 => {
            let arr = col.as_any().downcast_ref::<StringArray>().expect("Utf8");
            let mut builder = StringBuilder::with_capacity(n, n * width.min(16) as usize);
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    let truncated: String = arr.value(i).chars().take(width as usize).collect();
                    if hive_paths && (truncated.is_empty() || truncated == HIVE_NULL_PARTITION) {
                        builder.append_null();
                    } else {
                        builder.append_value(&truncated);
                    }
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::LargeUtf8 => {
            let arr = col
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("LargeUtf8");
            let mut builder = StringBuilder::with_capacity(n, n * width.min(16) as usize);
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    let truncated: String = arr.value(i).chars().take(width as usize).collect();
                    if hive_paths && (truncated.is_empty() || truncated == HIVE_NULL_PARTITION) {
                        builder.append_null();
                    } else {
                        builder.append_value(&truncated);
                    }
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Int8 => {
            let arr = col.as_any().downcast_ref::<Int8Array>().expect("Int8");
            let out: Int64Array = arr
                .iter()
                .map(|v| v.map(|x| (i128::from(x) - i128::from(x).rem_euclid(w_i128)) as i64))
                .collect();
            Ok(Arc::new(out))
        }
        DataType::Int16 => {
            let arr = col.as_any().downcast_ref::<Int16Array>().expect("Int16");
            let out: Int64Array = arr
                .iter()
                .map(|v| v.map(|x| (i128::from(x) - i128::from(x).rem_euclid(w_i128)) as i64))
                .collect();
            Ok(Arc::new(out))
        }
        DataType::Int32 => {
            let arr = col.as_any().downcast_ref::<Int32Array>().expect("Int32");
            let out: Int64Array = arr
                .iter()
                .map(|v| v.map(|x| (i128::from(x) - i128::from(x).rem_euclid(w_i128)) as i64))
                .collect();
            Ok(Arc::new(out))
        }
        DataType::Int64 => {
            let arr = col.as_any().downcast_ref::<Int64Array>().expect("Int64");
            let mut values = Vec::with_capacity(n);
            for v in arr.iter() {
                match v {
                    None => values.push(None),
                    Some(x) => {
                        let truncated = i128::from(x) - i128::from(x).rem_euclid(w_i128);
                        let checked = i64::try_from(truncated).map_err(|_| {
                            Error::InvalidLayout(format!(
                                "truncate({width}) overflowed Int64 for value {x}"
                            ))
                        })?;
                        values.push(Some(checked));
                    }
                }
            }
            Ok(Arc::new(Int64Array::from(values)))
        }
        DataType::UInt8 => {
            let arr = col.as_any().downcast_ref::<UInt8Array>().expect("UInt8");
            let out: UInt8Array = arr
                .iter()
                .map(|v| v.map(|x| (u64::from(x) - (u64::from(x) % w_u64)) as u8))
                .collect();
            Ok(Arc::new(out))
        }
        DataType::UInt16 => {
            let arr = col.as_any().downcast_ref::<UInt16Array>().expect("UInt16");
            let out: UInt16Array = arr
                .iter()
                .map(|v| v.map(|x| (u64::from(x) - (u64::from(x) % w_u64)) as u16))
                .collect();
            Ok(Arc::new(out))
        }
        DataType::UInt32 => {
            let arr = col.as_any().downcast_ref::<UInt32Array>().expect("UInt32");
            let out: UInt32Array = arr
                .iter()
                .map(|v| v.map(|x| (u64::from(x) - (u64::from(x) % w_u64)) as u32))
                .collect();
            Ok(Arc::new(out))
        }
        DataType::UInt64 => {
            let arr = col.as_any().downcast_ref::<UInt64Array>().expect("UInt64");
            let out: UInt64Array = arr.iter().map(|v| v.map(|x| x - (x % w_u64))).collect();
            Ok(Arc::new(out))
        }
        DataType::Decimal128(precision, scale) => {
            let arr = col
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("Decimal128");
            let mut builder = Decimal128Builder::with_capacity(n);
            for i in 0..n {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    let v = arr.value(i);
                    builder.append_value(v - v.rem_euclid(w_i128));
                }
            }
            let finished = builder
                .finish()
                .with_precision_and_scale(*precision, *scale)
                .map_err(|e| Error::Encode(format!("decimal truncate failed: {e}")))?;
            Ok(Arc::new(finished))
        }
        other => Err(Error::InvalidLayout(format!(
            "truncate partition transform unsupported on type {other}"
        ))),
    }
}

pub(crate) fn compute_partition_array(
    batch: &RecordBatch,
    key: &PartitionKey,
    hive_paths: bool,
) -> Result<ArrayRef, Error> {
    let idx = batch.schema().index_of(&key.column).map_err(|e| {
        Error::InvalidLayout(format!(
            "partition column {:?} not in schema: {e}",
            key.column
        ))
    })?;
    let col = batch.column(idx);
    let n = batch.num_rows();
    match key.transform {
        PartitionTransform::Identity
            if !hive_paths && !matches!(col.data_type(), DataType::LargeUtf8) =>
        {
            Ok(col.clone())
        }
        PartitionTransform::Identity => match col.data_type() {
            DataType::Utf8 => {
                let arr = col.as_any().downcast_ref::<StringArray>().expect("Utf8");
                let mut builder = StringBuilder::with_capacity(n, arr.get_buffer_memory_size());
                for i in 0..n {
                    if arr.is_null(i) {
                        builder.append_null();
                    } else {
                        let s = arr.value(i);
                        if hive_paths && (s.is_empty() || s == HIVE_NULL_PARTITION) {
                            builder.append_null();
                        } else {
                            builder.append_value(s);
                        }
                    }
                }
                Ok(Arc::new(builder.finish()))
            }
            DataType::LargeUtf8 => {
                let arr = col
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .expect("LargeUtf8");
                let mut builder = StringBuilder::with_capacity(n, arr.get_buffer_memory_size());
                for i in 0..n {
                    if arr.is_null(i) {
                        builder.append_null();
                    } else {
                        let s = arr.value(i);
                        if hive_paths && (s.is_empty() || s == HIVE_NULL_PARTITION) {
                            builder.append_null();
                        } else {
                            builder.append_value(s);
                        }
                    }
                }
                Ok(Arc::new(builder.finish()))
            }
            _ => Ok(col.clone()),
        },
        PartitionTransform::Year => {
            let mut builder = Int32Builder::with_capacity(n);
            for i in 0..n {
                match extract_days_and_hour(col, i)? {
                    None => builder.append_null(),
                    Some((days, _)) => builder.append_value(civil_from_days(days).0),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        PartitionTransform::Month => {
            let mut builder = StringBuilder::with_capacity(n, n * 7);
            for i in 0..n {
                match extract_days_and_hour(col, i)? {
                    None => builder.append_null(),
                    Some((days, _)) => {
                        let (y, m, _) = civil_from_days(days);
                        builder.append_value(format!("{y:04}-{m:02}"));
                    }
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        PartitionTransform::Day => {
            let mut builder = StringBuilder::with_capacity(n, n * 10);
            for i in 0..n {
                match extract_days_and_hour(col, i)? {
                    None => builder.append_null(),
                    Some((days, _)) => {
                        let (y, m, d) = civil_from_days(days);
                        builder.append_value(format!("{y:04}-{m:02}-{d:02}"));
                    }
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        PartitionTransform::Hour => {
            let mut builder = StringBuilder::with_capacity(n, n * 13);
            for i in 0..n {
                match extract_days_and_hour(col, i)? {
                    None => builder.append_null(),
                    Some((days, hour)) => {
                        let (y, m, d) = civil_from_days(days);
                        builder.append_value(format!("{y:04}-{m:02}-{d:02}-{hour:02}"));
                    }
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        PartitionTransform::Bucket(buckets) => compute_bucket_array(col, buckets),
        PartitionTransform::Truncate(width) => compute_truncate_array(col, width, hive_paths),
    }
}

fn format_decimal128(value: i128, scale: i8) -> String {
    if scale <= 0 {
        let scaled = value * 10i128.pow((-scale) as u32);
        return scaled.to_string();
    }
    let neg = value < 0;
    let abs = value.unsigned_abs();
    let divisor = 10u128.pow(scale as u32);
    let whole = abs / divisor;
    let frac = abs % divisor;
    let sign = if neg { "-" } else { "" };
    format!("{sign}{whole}.{frac:0width$}", width = scale as usize)
}

pub(crate) fn format_partition_value(array: &ArrayRef, row: usize) -> Result<String, Error> {
    if array.is_null(row) {
        return Ok(HIVE_NULL_PARTITION.to_owned());
    }
    let raw = match array.data_type() {
        DataType::Boolean => array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("Boolean")
            .value(row)
            .to_string(),
        DataType::Int8 => array
            .as_any()
            .downcast_ref::<Int8Array>()
            .expect("Int8")
            .value(row)
            .to_string(),
        DataType::Int16 => array
            .as_any()
            .downcast_ref::<Int16Array>()
            .expect("Int16")
            .value(row)
            .to_string(),
        DataType::Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Int32")
            .value(row)
            .to_string(),
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64")
            .value(row)
            .to_string(),
        DataType::UInt8 => array
            .as_any()
            .downcast_ref::<UInt8Array>()
            .expect("UInt8")
            .value(row)
            .to_string(),
        DataType::UInt16 => array
            .as_any()
            .downcast_ref::<UInt16Array>()
            .expect("UInt16")
            .value(row)
            .to_string(),
        DataType::UInt32 => array
            .as_any()
            .downcast_ref::<UInt32Array>()
            .expect("UInt32")
            .value(row)
            .to_string(),
        DataType::UInt64 => array
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("UInt64")
            .value(row)
            .to_string(),
        DataType::Float32 => array
            .as_any()
            .downcast_ref::<Float32Array>()
            .expect("Float32")
            .value(row)
            .to_string(),
        DataType::Float64 => array
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("Float64")
            .value(row)
            .to_string(),
        DataType::Decimal128(_, scale) => {
            let v = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("Decimal128")
                .value(row);
            format_decimal128(v, *scale)
        }
        DataType::Date32 => {
            let days = i64::from(
                array
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .expect("Date32")
                    .value(row),
            );
            let (y, m, d) = civil_from_days(days);
            format!("{y:04}-{m:02}-{d:02}")
        }
        DataType::Date64 => {
            let ms = array
                .as_any()
                .downcast_ref::<Date64Array>()
                .expect("Date64")
                .value(row);
            let secs = ms.div_euclid(1_000);
            let sub_ms = ms.rem_euclid(1_000);
            let days = secs.div_euclid(86_400);
            let sod = secs.rem_euclid(86_400);
            let (y, m, d) = civil_from_days(days);
            if sod == 0 && sub_ms == 0 {
                format!("{y:04}-{m:02}-{d:02}")
            } else {
                let hh = sod / 3600;
                let mm = (sod % 3600) / 60;
                let ss = sod % 60;
                let formatted = if sub_ms == 0 {
                    format!("{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}")
                } else {
                    format!("{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}.{sub_ms:03}")
                };
                return Ok(escape_hive_path_name(&formatted));
            }
        }
        DataType::Timestamp(unit, tz) => {
            let raw_val = match unit {
                TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .expect("ts")
                    .value(row),
                TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .expect("ts")
                    .value(row),
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .expect("ts")
                    .value(row),
                TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .expect("ts")
                    .value(row),
            };
            let secs = timestamp_to_secs(raw_val, *unit);
            let days = secs.div_euclid(86_400);
            let sod = secs.rem_euclid(86_400);
            let (y, m, d) = civil_from_days(days);
            let hh = sod / 3600;
            let mm = (sod % 3600) / 60;
            let ss = sod % 60;
            let frac = match unit {
                TimeUnit::Second => String::new(),
                TimeUnit::Millisecond => {
                    let sub = raw_val.rem_euclid(1_000);
                    if sub == 0 {
                        String::new()
                    } else {
                        format!(".{sub:03}")
                    }
                }
                TimeUnit::Microsecond => {
                    let sub = raw_val.rem_euclid(1_000_000);
                    if sub == 0 {
                        String::new()
                    } else {
                        format!(".{sub:06}")
                    }
                }
                TimeUnit::Nanosecond => {
                    let sub = raw_val.rem_euclid(1_000_000_000);
                    if sub == 0 {
                        String::new()
                    } else {
                        format!(".{sub:09}")
                    }
                }
            };
            let tz_suffix = if tz.is_some() { "Z" } else { "" };
            return Ok(escape_hive_path_name(&format!(
                "{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}{frac}{tz_suffix}"
            )));
        }
        DataType::Utf8 => {
            let s = array
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("Utf8")
                .value(row);
            return Ok(escape_hive_path_name(s));
        }
        DataType::LargeUtf8 => {
            let s = array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("LargeUtf8")
                .value(row);
            return Ok(escape_hive_path_name(s));
        }
        other => {
            return Err(Error::Encode(format!(
                "unsupported Hive partition value type {other}"
            )));
        }
    };
    Ok(escape_hive_path_name(&raw))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn civil_date_matches_epoch_and_leap_years() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(10_957), (2000, 1, 1));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
    }

    #[test]
    fn hive_escaping_handles_reserved_separators_and_unicode() {
        assert_eq!(escape_hive_path_name(""), HIVE_NULL_PARTITION);
        assert_eq!(escape_hive_path_name("."), "%2E");
        assert_eq!(escape_hive_path_name(".."), "%2E%2E");
        assert_eq!(escape_hive_path_name("a/b=c%d?e"), "a%2Fb%3Dc%25d%3Fe");
        assert_eq!(escape_hive_path_name("café 日本語"), "café 日本語");
    }

    #[test]
    fn timezone_aware_timestamp_formats_utc_instant_with_z() {
        let arr: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from(vec![Some(1_704_067_200_123_456)])
                .with_timezone("+05:00"),
        );
        assert_eq!(
            format_partition_value(&arr, 0).unwrap(),
            "2024-01-01 00%3A00%3A00.123456Z"
        );
    }
}
