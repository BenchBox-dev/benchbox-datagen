use std::fmt::Write as _;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Decimal128Array, Int32Array, Int64Array, StringArray,
};
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Int8Type, Int16Type, Int32Type, Int64Type, Schema,
    Time32MillisecondType, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampSecondType, UInt8Type, UInt16Type,
};
use arrow::record_batch::RecordBatch;
use serde_json::Value;

use crate::Error;
use crate::hive::civil_from_days;
use crate::layout::{PartitionKey, PartitionTransform};

const MICROS_PER_HOUR: i64 = 3_600_000_000;
const MICROS_PER_DAY: i64 = 86_400_000_000;
const MILLIS_PER_DAY: i64 = 86_400_000;
const EPOCH_YEAR: i64 = 1970;

fn invalid(message: String) -> Error {
    Error::InvalidLayout(message)
}

fn encode(message: impl Into<String>) -> Error {
    Error::Encode(message.into())
}

fn is_string(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_narrow_int(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16
    )
}

fn is_integer(dt: &DataType) -> bool {
    is_narrow_int(dt) || matches!(dt, DataType::Int64)
}

fn decimal_ok(precision: u8, scale: i8) -> bool {
    (1..=38).contains(&precision) && (0..=precision as i8).contains(&scale)
}

fn is_date(dt: &DataType) -> bool {
    matches!(dt, DataType::Date32 | DataType::Date64)
}

fn is_iceberg_timestamp(dt: &DataType) -> bool {
    matches!(dt, DataType::Timestamp(TimeUnit::Microsecond, _))
}

fn identity_supported(dt: &DataType, iceberg: bool) -> bool {
    match dt {
        DataType::Boolean | DataType::Date32 | DataType::Date64 => true,
        DataType::Decimal128(p, s) => decimal_ok(*p, *s),
        DataType::Time64(TimeUnit::Microsecond) => true,
        DataType::Time32(TimeUnit::Millisecond) => !iceberg,
        DataType::Timestamp(unit, _) => {
            matches!(unit, TimeUnit::Microsecond)
                || (!iceberg && matches!(unit, TimeUnit::Second | TimeUnit::Millisecond))
        }
        other => is_integer(other) || is_string(other),
    }
}

fn bucket_supported(dt: &DataType) -> bool {
    match dt {
        DataType::Decimal128(p, s) => decimal_ok(*p, *s),
        DataType::Time64(TimeUnit::Microsecond)
        | DataType::Binary
        | DataType::FixedSizeBinary(_) => true,
        other => {
            is_integer(other) || is_date(other) || is_iceberg_timestamp(other) || is_string(other)
        }
    }
}

fn output_type(dt: &DataType, transform: PartitionTransform, iceberg: bool) -> Option<DataType> {
    match transform {
        PartitionTransform::Identity => identity_supported(dt, iceberg).then(|| dt.clone()),
        _ if !iceberg => None,
        PartitionTransform::Year | PartitionTransform::Month | PartitionTransform::Day => {
            (is_date(dt) || is_iceberg_timestamp(dt)).then_some(DataType::Int32)
        }
        PartitionTransform::Hour => is_iceberg_timestamp(dt).then_some(DataType::Int32),
        PartitionTransform::Bucket(n) => {
            (n > 0 && n <= i32::MAX as u32 + 1 && bucket_supported(dt)).then_some(DataType::Int32)
        }
        PartitionTransform::Truncate(w) => {
            if w == 0 {
                None
            } else if is_narrow_int(dt) {
                Some(DataType::Int32)
            } else if matches!(dt, DataType::Int64) {
                Some(DataType::Int64)
            } else if is_string(dt) {
                Some(DataType::Utf8)
            } else if let DataType::Decimal128(p, s) = dt {
                decimal_ok(*p, *s).then(|| dt.clone())
            } else {
                None
            }
        }
    }
}

pub fn data_type(schema: &Schema, key: &PartitionKey, iceberg: bool) -> Result<DataType, Error> {
    let field = schema
        .field_with_name(&key.column)
        .map_err(|e| invalid(format!("partition column {:?}: {e}", key.column)))?;
    output_type(field.data_type(), key.transform, iceberg).ok_or_else(|| {
        invalid(format!(
            "partition column {:?} with transform {:?} does not support type {} for {}",
            key.column,
            key.transform,
            field.data_type(),
            if iceberg { "Iceberg" } else { "Delta" }
        ))
    })
}

pub fn transform(
    batch: &RecordBatch,
    key: &PartitionKey,
    iceberg: bool,
) -> Result<ArrayRef, Error> {
    let idx = batch
        .schema()
        .index_of(&key.column)
        .map_err(|e| invalid(format!("partition column {:?}: {e}", key.column)))?;
    let col = batch.column(idx);
    output_type(col.data_type(), key.transform, iceberg).ok_or_else(|| {
        invalid(format!(
            "partition column {:?} with transform {:?} does not support type {} for {}",
            key.column,
            key.transform,
            col.data_type(),
            if iceberg { "Iceberg" } else { "Delta" }
        ))
    })?;
    match key.transform {
        PartitionTransform::Identity => Ok(col.clone()),
        PartitionTransform::Year => map_i32(col, |row| calendar(col, row, Calendar::Year)),
        PartitionTransform::Month => map_i32(col, |row| calendar(col, row, Calendar::Month)),
        PartitionTransform::Day => map_i32(col, |row| calendar(col, row, Calendar::Day)),
        PartitionTransform::Hour => map_i32(col, |row| {
            let micros = col.as_primitive::<TimestampMicrosecondType>().value(row);
            narrow(micros.div_euclid(MICROS_PER_HOUR), "hour")
        }),
        PartitionTransform::Bucket(n) => map_i32(col, |row| bucket(col, row, n)),
        PartitionTransform::Truncate(width) => truncate(col, width),
    }
}

fn map_i32(
    col: &ArrayRef,
    mut f: impl FnMut(usize) -> Result<i32, Error>,
) -> Result<ArrayRef, Error> {
    let values = (0..col.len())
        .map(|row| {
            if col.is_null(row) {
                Ok(None)
            } else {
                f(row).map(Some)
            }
        })
        .collect::<Result<Vec<Option<i32>>, Error>>()?;
    Ok(Arc::new(Int32Array::from(values)))
}

fn narrow(value: i64, what: &str) -> Result<i32, Error> {
    i32::try_from(value)
        .map_err(|_| encode(format!("{what} transform value {value} overflows Int32")))
}

#[derive(Clone, Copy)]
enum Calendar {
    Year,
    Month,
    Day,
}

fn calendar(col: &ArrayRef, row: usize, unit: Calendar) -> Result<i32, Error> {
    let days = days_since_epoch(col, row)?;
    match unit {
        Calendar::Day => narrow(days, "day"),
        Calendar::Year | Calendar::Month => {
            let (year, month, _) = civil_from_days(days);
            let years = i64::from(year) - EPOCH_YEAR;
            if matches!(unit, Calendar::Year) {
                narrow(years, "year")
            } else {
                narrow(years * 12 + i64::from(month) - 1, "month")
            }
        }
    }
}

fn days_since_epoch(col: &ArrayRef, row: usize) -> Result<i64, Error> {
    match col.data_type() {
        DataType::Date32 => Ok(i64::from(col.as_primitive::<Date32Type>().value(row))),
        DataType::Date64 => {
            let millis = col
                .as_primitive::<arrow::datatypes::Date64Type>()
                .value(row);
            if millis.rem_euclid(MILLIS_PER_DAY) != 0 {
                return Err(encode(format!(
                    "Date64 value {millis} is not a whole number of days"
                )));
            }
            Ok(millis / MILLIS_PER_DAY)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(col
            .as_primitive::<TimestampMicrosecondType>()
            .value(row)
            .div_euclid(MICROS_PER_DAY)),
        other => Err(invalid(format!(
            "calendar transform unsupported on {other}"
        ))),
    }
}

fn integer_at(col: &ArrayRef, row: usize) -> Option<i64> {
    Some(match col.data_type() {
        DataType::Int8 => i64::from(col.as_primitive::<Int8Type>().value(row)),
        DataType::Int16 => i64::from(col.as_primitive::<Int16Type>().value(row)),
        DataType::Int32 => i64::from(col.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => col.as_primitive::<Int64Type>().value(row),
        DataType::UInt8 => i64::from(col.as_primitive::<UInt8Type>().value(row)),
        DataType::UInt16 => i64::from(col.as_primitive::<UInt16Type>().value(row)),
        _ => return None,
    })
}

fn string_at(col: &ArrayRef, row: usize) -> Option<&str> {
    match col.data_type() {
        DataType::Utf8 => Some(col.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => Some(col.as_string::<i64>().value(row)),
        DataType::Utf8View => Some(col.as_string_view().value(row)),
        _ => None,
    }
}

fn murmur3_32(data: &[u8]) -> i32 {
    const C1: u32 = 0xcc9e_2d51;
    const C2: u32 = 0x1b87_3593;
    let mut hash = 0u32;
    let (blocks, tail) = data.as_chunks::<4>();
    for block in blocks {
        let k = u32::from_le_bytes(*block)
            .wrapping_mul(C1)
            .rotate_left(15)
            .wrapping_mul(C2);
        hash = (hash ^ k)
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe654_6b64);
    }
    if !tail.is_empty() {
        let mut k = 0u32;
        for (shift, byte) in tail.iter().enumerate() {
            k ^= u32::from(*byte) << (8 * shift);
        }
        hash ^= k.wrapping_mul(C1).rotate_left(15).wrapping_mul(C2);
    }
    hash ^= data.len() as u32;
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85eb_ca6b);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xc2b2_ae35);
    hash ^= hash >> 16;
    hash as i32
}

fn decimal_bytes(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let mut start = 0;
    while start + 1 < bytes.len() {
        let redundant = (bytes[start] == 0x00 && bytes[start + 1] & 0x80 == 0)
            || (bytes[start] == 0xff && bytes[start + 1] & 0x80 != 0);
        if !redundant {
            break;
        }
        start += 1;
    }
    bytes[start..].to_vec()
}

fn bucket(col: &ArrayRef, row: usize, buckets: u32) -> Result<i32, Error> {
    let hash = match col.data_type() {
        DataType::Date32 | DataType::Date64 => {
            murmur3_32(&days_since_epoch(col, row)?.to_le_bytes())
        }
        DataType::Timestamp(..) => murmur3_32(
            &col.as_primitive::<TimestampMicrosecondType>()
                .value(row)
                .to_le_bytes(),
        ),
        DataType::Time64(_) => murmur3_32(
            &col.as_primitive::<Time64MicrosecondType>()
                .value(row)
                .to_le_bytes(),
        ),
        DataType::Decimal128(..) => murmur3_32(&decimal_bytes(
            col.as_primitive::<Decimal128Type>().value(row),
        )),
        DataType::Binary => murmur3_32(col.as_binary::<i32>().value(row)),
        DataType::FixedSizeBinary(_) => murmur3_32(col.as_fixed_size_binary().value(row)),
        other => match (integer_at(col, row), string_at(col, row)) {
            (Some(v), _) => murmur3_32(&v.to_le_bytes()),
            (_, Some(s)) => murmur3_32(s.as_bytes()),
            _ => return Err(invalid(format!("bucket transform unsupported on {other}"))),
        },
    };
    let positive = u64::from((hash & i32::MAX) as u32);
    narrow((positive % u64::from(buckets)) as i64, "bucket")
}

fn truncate(col: &ArrayRef, width: u32) -> Result<ArrayRef, Error> {
    let n = col.len();
    match col.data_type() {
        DataType::Decimal128(precision, scale) => {
            let w = i128::from(width);
            let limit = 10i128.pow(u32::from(*precision));
            let values = (0..n)
                .map(|row| {
                    if col.is_null(row) {
                        return Ok(None);
                    }
                    let v = col.as_primitive::<Decimal128Type>().value(row);
                    let floored = v
                        .checked_sub(v.rem_euclid(w))
                        .filter(|f| f.abs() < limit)
                        .ok_or_else(|| {
                            encode(format!(
                                "decimal truncate of {v} overflows precision {precision}"
                            ))
                        })?;
                    Ok(Some(floored))
                })
                .collect::<Result<Vec<Option<i128>>, Error>>()?;
            let array = Decimal128Array::from(values)
                .with_precision_and_scale(*precision, *scale)
                .map_err(|e| encode(format!("decimal truncate failed: {e}")))?;
            Ok(Arc::new(array))
        }
        dt if is_string(dt) => {
            let values: Vec<Option<String>> = (0..n)
                .map(|row| {
                    if col.is_null(row) {
                        return None;
                    }
                    string_at(col, row).map(|s| s.chars().take(width as usize).collect())
                })
                .collect();
            Ok(Arc::new(StringArray::from(values)))
        }
        dt => {
            let w = i64::from(width);
            let wide = matches!(dt, DataType::Int64);
            let floored = (0..n)
                .map(|row| {
                    if col.is_null(row) {
                        return Ok(None);
                    }
                    let v = integer_at(col, row)
                        .ok_or_else(|| invalid(format!("truncate unsupported on {dt}")))?;
                    let f = v
                        .checked_sub(v.rem_euclid(w))
                        .ok_or_else(|| encode(format!("truncate of {v} overflows Int64")))?;
                    if !wide {
                        narrow(f, "truncate")?;
                    }
                    Ok(Some(f))
                })
                .collect::<Result<Vec<Option<i64>>, Error>>()?;
            if wide {
                Ok(Arc::new(Int64Array::from(floored)))
            } else {
                let narrowed = floored
                    .into_iter()
                    .map(|v| v.map(|x| x as i32))
                    .collect::<Vec<_>>();
                Ok(Arc::new(Int32Array::from(narrowed)))
            }
        }
    }
}

pub fn value(array: &ArrayRef, row: usize, iceberg: bool) -> Result<Value, Error> {
    if row >= array.len() {
        return Err(encode(format!(
            "partition row {row} out of range for {} rows",
            array.len()
        )));
    }
    let dt = array.data_type();
    if !identity_supported(dt, iceberg) {
        return Err(invalid(format!(
            "partition value unsupported for type {dt} in {}",
            if iceberg { "Iceberg" } else { "Delta" }
        )));
    }
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    if iceberg {
        iceberg_value(array, row)
    } else {
        delta_value(array, row)
    }
}

fn decimal_string(value: i128, scale: i8) -> String {
    let scale = scale as usize;
    let digits = value.unsigned_abs().to_string();
    let sign = if value < 0 { "-" } else { "" };
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (whole, frac) = padded.split_at(padded.len() - scale);
    format!("{sign}{whole}.{frac}")
}

fn micros_at(array: &ArrayRef, row: usize) -> Result<i64, Error> {
    let overflow = || encode("timestamp overflows microseconds");
    match array.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => array
            .as_primitive::<TimestampSecondType>()
            .value(row)
            .checked_mul(1_000_000)
            .ok_or_else(overflow),
        DataType::Timestamp(TimeUnit::Millisecond, _) => array
            .as_primitive::<TimestampMillisecondType>()
            .value(row)
            .checked_mul(1_000)
            .ok_or_else(overflow),
        _ => Ok(array.as_primitive::<TimestampMicrosecondType>().value(row)),
    }
}

fn iceberg_value(array: &ArrayRef, row: usize) -> Result<Value, Error> {
    Ok(match array.data_type() {
        DataType::Boolean => Value::Bool(array.as_boolean().value(row)),
        DataType::Decimal128(_, scale) => Value::String(decimal_string(
            array.as_primitive::<Decimal128Type>().value(row),
            *scale,
        )),
        DataType::Date32 | DataType::Date64 => Value::from(days_since_epoch(array, row)?),
        DataType::Time64(_) => {
            Value::from(array.as_primitive::<Time64MicrosecondType>().value(row))
        }
        DataType::Timestamp(..) => Value::from(micros_at(array, row)?),
        dt if is_string(dt) => Value::String(string_at(array, row).unwrap_or_default().to_owned()),
        _ => Value::from(integer_at(array, row).unwrap_or_default()),
    })
}

fn delta_date(days: i64) -> Result<String, Error> {
    let (year, month, day) = civil_from_days(days);
    if !(0..=9999).contains(&year) {
        return Err(encode(format!(
            "year {year} is outside the Delta date range"
        )));
    }
    Ok(format!("{year:04}-{month:02}-{day:02}"))
}

fn delta_time(micros: i64, fraction_digits: usize) -> Result<String, Error> {
    if !(0..MICROS_PER_DAY).contains(&micros) {
        return Err(encode(format!("time value {micros} is outside one day")));
    }
    let secs = micros / 1_000_000;
    let mut out = format!(
        "{:02}:{:02}:{:02}",
        secs / 3600,
        secs % 3600 / 60,
        secs % 60
    );
    let frac = micros % 1_000_000;
    if frac != 0 {
        let full = format!("{frac:06}");
        let _ = write!(out, ".{}", &full[..fraction_digits]);
    }
    Ok(out)
}

fn delta_value(array: &ArrayRef, row: usize) -> Result<Value, Error> {
    let text = match array.data_type() {
        DataType::Boolean => array.as_boolean().value(row).to_string(),
        DataType::Decimal128(_, scale) => {
            decimal_string(array.as_primitive::<Decimal128Type>().value(row), *scale)
        }
        DataType::Date32 | DataType::Date64 => delta_date(days_since_epoch(array, row)?)?,
        DataType::Time64(_) => {
            delta_time(array.as_primitive::<Time64MicrosecondType>().value(row), 6)?
        }
        DataType::Time32(_) => delta_time(
            i64::from(array.as_primitive::<Time32MillisecondType>().value(row)) * 1_000,
            3,
        )?,
        DataType::Timestamp(..) => {
            let micros = micros_at(array, row)?;
            let date = delta_date(micros.div_euclid(MICROS_PER_DAY))?;
            let time = delta_time(micros.rem_euclid(MICROS_PER_DAY), 6)?;
            format!("{date} {time}")
        }
        dt if is_string(dt) => {
            let s = string_at(array, row).unwrap_or_default();
            if s.is_empty() {
                return Err(invalid(
                    "Delta cannot distinguish an empty string partition value from null".to_owned(),
                ));
            }
            s.to_owned()
        }
        _ => integer_at(array, row).unwrap_or_default().to_string(),
    };
    Ok(Value::String(text))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        BinaryArray, BooleanArray, Date32Array, Date64Array, Float64Array, LargeStringArray,
        StringViewArray, Time32MillisecondArray, Time64MicrosecondArray, TimestampMicrosecondArray,
        TimestampNanosecondArray, UInt32Array, UInt64Array,
    };
    use arrow::datatypes::Field;
    use serde_json::json;

    fn key(column: &str, transform: PartitionTransform) -> PartitionKey {
        PartitionKey {
            column: column.to_owned(),
            transform,
        }
    }

    fn one(array: ArrayRef) -> RecordBatch {
        let schema = Schema::new(vec![Field::new("c", array.data_type().clone(), true)]);
        RecordBatch::try_new(Arc::new(schema), vec![array]).unwrap()
    }

    fn ints(array: &ArrayRef) -> Vec<Option<i64>> {
        (0..array.len())
            .map(|i| {
                (!array.is_null(i)).then(|| match array.data_type() {
                    DataType::Int32 => i64::from(array.as_primitive::<Int32Type>().value(i)),
                    _ => array.as_primitive::<Int64Type>().value(i),
                })
            })
            .collect()
    }

    fn run(array: ArrayRef, t: PartitionTransform) -> ArrayRef {
        transform(&one(array), &key("c", t), true).unwrap()
    }

    #[test]
    fn spec_bucket_vectors() {
        let hash = |array: ArrayRef| -> i64 {
            let n = i32::MAX as u32 + 1;
            let out = run(array, PartitionTransform::Bucket(n));
            ints(&out)[0].unwrap()
        };
        assert_eq!(
            hash(Arc::new(Int32Array::from(vec![34]))),
            2017239379 & 0x7fff_ffff
        );
        assert_eq!(
            hash(Arc::new(Int64Array::from(vec![34]))),
            2017239379 & 0x7fff_ffff
        );
        assert_eq!(
            hash(Arc::new(
                Decimal128Array::from(vec![1420])
                    .with_precision_and_scale(4, 2)
                    .unwrap()
            )),
            i64::from((-500754589i32) & i32::MAX)
        );
        assert_eq!(
            hash(Arc::new(Date32Array::from(vec![17486]))),
            i64::from((-653330422i32) & i32::MAX)
        );
        assert_eq!(
            hash(Arc::new(Time64MicrosecondArray::from(vec![81_068_000_000]))),
            i64::from((-662762989i32) & i32::MAX)
        );
        assert_eq!(
            hash(Arc::new(TimestampMicrosecondArray::from(vec![
                1_510_871_468_000_000
            ]))),
            i64::from((-2047944441i32) & i32::MAX)
        );
        assert_eq!(
            hash(Arc::new(StringArray::from(vec!["iceberg"]))),
            1210000089
        );
        assert_eq!(
            hash(Arc::new(BinaryArray::from_vec(vec![&[0u8, 1, 2, 3][..]]))),
            i64::from((-188683207i32) & i32::MAX)
        );
    }

    #[test]
    fn bucket_modulo_and_widening() {
        let out = run(
            Arc::new(Int32Array::from(vec![Some(34), None])),
            PartitionTransform::Bucket(16),
        );
        assert_eq!(ints(&out), vec![Some(2017239379 % 16), None]);
        let narrow = run(
            Arc::new(arrow::array::Int8Array::from(vec![34])),
            PartitionTransform::Bucket(16),
        );
        assert_eq!(ints(&narrow), vec![Some(2017239379 % 16)]);
    }

    #[test]
    fn unicode_hash_uses_utf8_bytes() {
        let text = run(
            Arc::new(StringArray::from(vec!["é日本"])),
            PartitionTransform::Bucket(1000),
        );
        let raw = run(
            Arc::new(BinaryArray::from_vec(vec!["é日本".as_bytes()])),
            PartitionTransform::Bucket(1000),
        );
        assert_eq!(ints(&text), ints(&raw));
        let view = run(
            Arc::new(StringViewArray::from(vec!["é日本"])),
            PartitionTransform::Bucket(1000),
        );
        assert_eq!(ints(&text), ints(&view));
    }

    #[test]
    fn decimal_hash_bytes_are_minimal_twos_complement() {
        assert_eq!(decimal_bytes(0), vec![0x00]);
        assert_eq!(decimal_bytes(127), vec![0x7f]);
        assert_eq!(decimal_bytes(128), vec![0x00, 0x80]);
        assert_eq!(decimal_bytes(-1), vec![0xff]);
        assert_eq!(decimal_bytes(-128), vec![0x80]);
        assert_eq!(decimal_bytes(-129), vec![0xff, 0x7f]);
        assert_eq!(decimal_bytes(1420), vec![0x05, 0x8c]);
    }

    #[test]
    fn integer_truncate_floors_negatives() {
        let out = run(
            Arc::new(Int32Array::from(vec![
                Some(1),
                Some(-1),
                Some(10),
                Some(-10),
                None,
            ])),
            PartitionTransform::Truncate(10),
        );
        assert_eq!(out.data_type(), &DataType::Int32);
        assert_eq!(
            ints(&out),
            vec![Some(0), Some(-10), Some(10), Some(-10), None]
        );
        let wide = run(
            Arc::new(Int64Array::from(vec![-1, 11, i64::MIN + 9])),
            PartitionTransform::Truncate(10),
        );
        assert_eq!(ints(&wide), vec![Some(-10), Some(10), Some(i64::MIN + 8)]);
    }

    #[test]
    fn truncate_overflow_is_an_error() {
        let batch = one(Arc::new(Int32Array::from(vec![i32::MIN + 5])));
        assert!(matches!(
            transform(&batch, &key("c", PartitionTransform::Truncate(100)), true),
            Err(Error::Encode(_))
        ));
        let batch = one(Arc::new(Int64Array::from(vec![i64::MIN + 5])));
        assert!(matches!(
            transform(&batch, &key("c", PartitionTransform::Truncate(100)), true),
            Err(Error::Encode(_))
        ));
    }

    #[test]
    fn decimal_truncate_follows_unscaled_value() {
        let array = Decimal128Array::from(vec![Some(1065), Some(-1065), Some(-1), None])
            .with_precision_and_scale(4, 2)
            .unwrap();
        let out = run(Arc::new(array), PartitionTransform::Truncate(50));
        let out = out.as_primitive::<Decimal128Type>();
        assert_eq!(out.data_type(), &DataType::Decimal128(4, 2));
        assert_eq!(out.value(0), 1050);
        assert_eq!(out.value(1), -1100);
        assert_eq!(out.value(2), -50);
        assert!(out.is_null(3));
        let max = Decimal128Array::from(vec![-9999])
            .with_precision_and_scale(4, 0)
            .unwrap();
        assert!(matches!(
            transform(
                &one(Arc::new(max)),
                &key("c", PartitionTransform::Truncate(10)),
                true
            ),
            Err(Error::Encode(_))
        ));
    }

    #[test]
    fn string_truncate_counts_code_points() {
        let out = run(
            Arc::new(StringArray::from(vec![
                Some("iceberg"),
                Some("éé日本x"),
                Some("😀😀😀"),
                Some(""),
                None,
            ])),
            PartitionTransform::Truncate(3),
        );
        let out = out.as_string::<i32>();
        assert_eq!(out.value(0), "ice");
        assert_eq!(out.value(1), "éé日");
        assert_eq!(out.value(2), "😀😀😀");
        assert_eq!(out.value(3), "");
        assert!(out.is_null(4));
        let large = run(
            Arc::new(LargeStringArray::from(vec!["😀😀😀😀"])),
            PartitionTransform::Truncate(2),
        );
        assert_eq!(large.as_string::<i32>().value(0), "😀😀");
    }

    #[test]
    fn calendar_transforms_before_and_after_epoch() {
        let days = |v: Vec<i32>, t| ints(&run(Arc::new(Date32Array::from(v)), t));
        let sample = vec![0, -1, -31, -365, -366, 17501, 365, 10957];
        assert_eq!(
            days(sample.clone(), PartitionTransform::Year),
            vec![
                Some(0),
                Some(-1),
                Some(-1),
                Some(-1),
                Some(-2),
                Some(47),
                Some(1),
                Some(30)
            ]
        );
        assert_eq!(
            days(sample.clone(), PartitionTransform::Month),
            vec![
                Some(0),
                Some(-1),
                Some(-1),
                Some(-12),
                Some(-13),
                Some(575),
                Some(12),
                Some(360)
            ]
        );
        assert_eq!(
            days(sample, PartitionTransform::Day),
            vec![
                Some(0),
                Some(-1),
                Some(-31),
                Some(-365),
                Some(-366),
                Some(17501),
                Some(365),
                Some(10957)
            ]
        );
    }

    #[test]
    fn timestamp_transforms_floor_toward_negative_infinity() {
        let micros = vec![
            Some(0),
            Some(-1),
            Some(-MICROS_PER_HOUR),
            Some(-MICROS_PER_HOUR - 1),
            Some(1_512_123_175_038_194),
            None,
        ];
        let array: ArrayRef =
            Arc::new(TimestampMicrosecondArray::from(micros).with_timezone("UTC"));
        assert_eq!(
            ints(&run(array.clone(), PartitionTransform::Hour)),
            vec![Some(0), Some(-1), Some(-1), Some(-2), Some(420034), None]
        );
        assert_eq!(
            ints(&run(array.clone(), PartitionTransform::Day)),
            vec![Some(0), Some(-1), Some(-1), Some(-1), Some(17501), None]
        );
        assert_eq!(
            ints(&run(array.clone(), PartitionTransform::Month)),
            vec![Some(0), Some(-1), Some(-1), Some(-1), Some(575), None]
        );
        assert_eq!(
            ints(&run(array, PartitionTransform::Year)),
            vec![Some(0), Some(-1), Some(-1), Some(-1), Some(47), None]
        );
    }

    #[test]
    fn date64_requires_whole_days() {
        let ok = run(
            Arc::new(Date64Array::from(vec![-MILLIS_PER_DAY, 0])),
            PartitionTransform::Day,
        );
        assert_eq!(ints(&ok), vec![Some(-1), Some(0)]);
        let bad = one(Arc::new(Date64Array::from(vec![1])));
        assert!(matches!(
            transform(&bad, &key("c", PartitionTransform::Day), true),
            Err(Error::Encode(_))
        ));
        let array: ArrayRef = Arc::new(Date64Array::from(vec![1]));
        assert!(value(&array, 0, true).is_err());
        assert!(value(&array, 0, false).is_err());
    }

    #[test]
    fn iceberg_values_are_typed_integers_and_scaled_decimals() {
        let v = |array: ArrayRef| value(&array, 0, true).unwrap();
        assert_eq!(v(Arc::new(BooleanArray::from(vec![true]))), json!(true));
        assert_eq!(v(Arc::new(Int32Array::from(vec![-7]))), json!(-7));
        assert_eq!(
            v(Arc::new(Int64Array::from(vec![i64::MIN]))),
            json!(i64::MIN)
        );
        assert_eq!(v(Arc::new(Date32Array::from(vec![-1]))), json!(-1));
        assert_eq!(
            v(Arc::new(Time64MicrosecondArray::from(vec![81_068_000_001]))),
            json!(81_068_000_001i64)
        );
        assert_eq!(
            v(Arc::new(
                TimestampMicrosecondArray::from(vec![-1]).with_timezone("UTC")
            )),
            json!(-1)
        );
        assert_eq!(v(Arc::new(StringArray::from(vec![""]))), json!(""));
        let decimal = |unscaled: i128, p, s| {
            let array = Decimal128Array::from(vec![unscaled])
                .with_precision_and_scale(p, s)
                .unwrap();
            v(Arc::new(array))
        };
        assert_eq!(decimal(1420, 4, 2), json!("14.20"));
        assert_eq!(decimal(-5, 4, 2), json!("-0.05"));
        assert_eq!(decimal(0, 4, 2), json!("0.00"));
        assert_eq!(decimal(-12, 4, 0), json!("-12"));
        assert_eq!(decimal(5, 4, 4), json!("0.0005"));
        let null: ArrayRef = Arc::new(Int32Array::from(vec![None]));
        assert_eq!(value(&null, 0, true).unwrap(), Value::Null);
    }

    #[test]
    fn delta_values_are_canonical_strings() {
        let v = |array: ArrayRef| value(&array, 0, false).unwrap();
        assert_eq!(v(Arc::new(BooleanArray::from(vec![false]))), json!("false"));
        assert_eq!(v(Arc::new(Int32Array::from(vec![-7]))), json!("-7"));
        assert_eq!(
            v(Arc::new(Date32Array::from(vec![-1]))),
            json!("1969-12-31")
        );
        assert_eq!(
            v(Arc::new(Date32Array::from(vec![17486]))),
            json!("2017-11-16")
        );
        assert_eq!(
            v(Arc::new(Time64MicrosecondArray::from(vec![81_068_000_000]))),
            json!("22:31:08")
        );
        assert_eq!(
            v(Arc::new(Time64MicrosecondArray::from(vec![81_068_000_250]))),
            json!("22:31:08.000250")
        );
        assert_eq!(
            v(Arc::new(Time32MillisecondArray::from(vec![81_068_250]))),
            json!("22:31:08.250")
        );
        assert_eq!(
            v(Arc::new(TimestampMicrosecondArray::from(vec![-1]))),
            json!("1969-12-31 23:59:59.999999")
        );
        assert_eq!(
            v(Arc::new(TimestampMicrosecondArray::from(vec![
                1_510_871_468_000_000
            ]))),
            json!("2017-11-16 22:31:08")
        );
        assert_eq!(
            v(Arc::new(arrow::array::TimestampMillisecondArray::from(
                vec![-1500]
            ))),
            json!("1969-12-31 23:59:58.500000")
        );
        assert_eq!(
            v(Arc::new(StringArray::from(vec!["é/ = 日"]))),
            json!("é/ = 日")
        );
        let dec = Decimal128Array::from(vec![-1420])
            .with_precision_and_scale(10, 3)
            .unwrap();
        assert_eq!(v(Arc::new(dec)), json!("-1.420"));
        let null: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>]));
        assert_eq!(value(&null, 0, false).unwrap(), Value::Null);
    }

    #[test]
    fn delta_refuses_ambiguous_and_out_of_range_values() {
        let empty: ArrayRef = Arc::new(StringArray::from(vec![""]));
        assert!(matches!(
            value(&empty, 0, false),
            Err(Error::InvalidLayout(_))
        ));
        let far: ArrayRef = Arc::new(Date32Array::from(vec![3_000_000]));
        assert!(matches!(value(&far, 0, false), Err(Error::Encode(_))));
        let wrapped: ArrayRef = Arc::new(Time64MicrosecondArray::from(vec![MICROS_PER_DAY]));
        assert!(value(&wrapped, 0, false).is_err());
        let oob: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        assert!(matches!(value(&oob, 1, false), Err(Error::Encode(_))));
    }

    #[test]
    fn data_type_validates_before_writes() {
        let schema = Schema::new(vec![
            Field::new("i", DataType::Int32, true),
            Field::new("l", DataType::Int64, true),
            Field::new("b", DataType::Boolean, true),
            Field::new("f", DataType::Float64, true),
            Field::new("u32", DataType::UInt32, true),
            Field::new("u64", DataType::UInt64, true),
            Field::new("s", DataType::LargeUtf8, true),
            Field::new("d", DataType::Date32, true),
            Field::new("t", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new("t32", DataType::Time32(TimeUnit::Millisecond), true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("tsn", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
            Field::new(
                "tsm",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("dec", DataType::Decimal128(12, 2), true),
            Field::new("neg", DataType::Decimal128(12, -2), true),
            Field::new("bin", DataType::Binary, true),
        ]);
        let dt = |c: &str, t, iceberg| data_type(&schema, &key(c, t), iceberg);
        use PartitionTransform::*;
        assert_eq!(dt("i", Identity, true).unwrap(), DataType::Int32);
        assert_eq!(dt("s", Identity, false).unwrap(), DataType::LargeUtf8);
        assert_eq!(dt("s", Truncate(4), true).unwrap(), DataType::Utf8);
        assert_eq!(dt("i", Truncate(4), true).unwrap(), DataType::Int32);
        assert_eq!(dt("l", Truncate(4), true).unwrap(), DataType::Int64);
        assert_eq!(
            dt("dec", Truncate(4), true).unwrap(),
            DataType::Decimal128(12, 2)
        );
        assert_eq!(dt("d", Year, true).unwrap(), DataType::Int32);
        assert_eq!(dt("ts", Hour, true).unwrap(), DataType::Int32);
        assert_eq!(dt("bin", Bucket(8), true).unwrap(), DataType::Int32);
        assert_eq!(
            dt("t", Identity, true).unwrap(),
            DataType::Time64(TimeUnit::Microsecond)
        );
        assert_eq!(
            dt("t32", Identity, false).unwrap(),
            DataType::Time32(TimeUnit::Millisecond)
        );
        assert!(dt("tsm", Identity, false).is_ok());

        for (column, t, iceberg) in [
            ("i", Year, true),
            ("i", Bucket(4), false),
            ("i", Truncate(4), false),
            ("i", Bucket(0), true),
            ("i", Truncate(0), true),
            ("i", Bucket(i32::MAX as u32 + 2), true),
            ("b", Bucket(4), true),
            ("f", Identity, true),
            ("f", Identity, false),
            ("u32", Identity, true),
            ("u64", Identity, false),
            ("d", Hour, true),
            ("t", Day, true),
            ("t", Truncate(2), true),
            ("t32", Identity, true),
            ("tsn", Identity, true),
            ("tsn", Identity, false),
            ("tsm", Identity, true),
            ("neg", Identity, true),
            ("bin", Identity, true),
            ("missing", Identity, true),
        ] {
            assert!(
                matches!(dt(column, t, iceberg), Err(Error::InvalidLayout(_))),
                "{column} {t:?} iceberg={iceberg}"
            );
        }
    }

    #[test]
    fn identity_and_delta_transform_pass_columns_through() {
        let array: ArrayRef = Arc::new(LargeStringArray::from(vec!["a", ""]));
        let out = transform(
            &one(array.clone()),
            &key("c", PartitionTransform::Identity),
            false,
        )
        .unwrap();
        assert_eq!(out.data_type(), &DataType::LargeUtf8);
        let bucket = transform(&one(array), &key("c", PartitionTransform::Bucket(4)), false);
        assert!(matches!(bucket, Err(Error::InvalidLayout(_))));
        let float: ArrayRef = Arc::new(Float64Array::from(vec![1.0]));
        assert!(value(&float, 0, true).is_err());
        let unsigned: ArrayRef = Arc::new(UInt32Array::from(vec![1]));
        assert!(value(&unsigned, 0, false).is_err());
        let huge: ArrayRef = Arc::new(UInt64Array::from(vec![u64::MAX]));
        assert!(value(&huge, 0, true).is_err());
        let nanos: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![1]));
        assert!(value(&nanos, 0, true).is_err());
    }
}
