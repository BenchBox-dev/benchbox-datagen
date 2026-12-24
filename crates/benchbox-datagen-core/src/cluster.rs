use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, BooleanBuilder, Date32Array, Decimal128Array,
    FixedSizeBinaryBuilder, Int8Array, Int16Array, Int32Array, Int64Array, StringArray,
    TimestampMicrosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;

use crate::Error;
use crate::layout::{ClusteringMethod, ClusteringSpec};

pub const MAX_CLUSTERING_COLUMNS: usize = 16;

pub(crate) fn is_supported_clustering_type(dt: &DataType) -> bool {
    matches!(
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
            | DataType::Timestamp(TimeUnit::Microsecond, _)
            | DataType::Decimal128(_, _)
            | DataType::Utf8
    )
}

pub(crate) fn validate_clustering_spec(
    table: &str,
    schema: &SchemaRef,
    spec: &ClusteringSpec,
) -> Result<Vec<usize>, Error> {
    let min_cols = match spec.method {
        ClusteringMethod::ZOrder => 1,
        ClusteringMethod::Hilbert => 2,
    };
    if spec.columns.len() < min_cols {
        return Err(Error::InvalidLayout(format!(
            "{} clustering for table {table:?} requires at least {min_cols} columns, got {}",
            spec.method.as_str(),
            spec.columns.len()
        )));
    }
    if spec.columns.len() > MAX_CLUSTERING_COLUMNS {
        return Err(Error::InvalidLayout(format!(
            "{} clustering for table {table:?} supports at most {MAX_CLUSTERING_COLUMNS} columns, got {}",
            spec.method.as_str(),
            spec.columns.len()
        )));
    }
    let mut indices = Vec::with_capacity(spec.columns.len());
    for column in &spec.columns {
        let idx = schema.index_of(column).map_err(|e| {
            Error::InvalidLayout(format!(
                "clustering column {column:?} not in schema for table {table:?}: {e}"
            ))
        })?;
        let dt = schema.field(idx).data_type();
        if !is_supported_clustering_type(dt) {
            return Err(Error::InvalidLayout(format!(
                "clustering column {table}.{column} has unsupported type {dt}; supported: integers, booleans, decimals, dates, timestamps, strings"
            )));
        }
        indices.push(idx);
    }
    Ok(indices)
}

pub(crate) fn bits_per_dimension(_dims: usize) -> u32 {
    64
}

fn encode_signed_64(value: i64) -> u64 {
    (value as u64) ^ (1_u64 << 63)
}

fn encode_decimal128(value: i128, precision: u8) -> u64 {
    if precision <= 18 {
        return encode_signed_64(value as i64);
    }
    let max_mag = 10_u128
        .checked_pow(u32::from(precision))
        .map_or(u128::MAX, |p| p - 1);
    let type_bits = (128 - max_mag.leading_zeros() + 1).min(128);
    let ordered = if type_bits == 128 {
        (value as u128) ^ (1_u128 << 127)
    } else {
        let mask = (1_u128 << type_bits) - 1;
        ((value as u128) ^ (1_u128 << (type_bits - 1))) & mask
    };
    if type_bits <= 64 {
        ordered as u64
    } else {
        (ordered >> (type_bits - 64)) as u64
    }
}

fn encode_utf8_prefix(s: &str) -> u64 {
    let bytes = s.as_bytes();
    let mut buf = [0_u8; 8];
    let len = bytes.len().min(8);
    buf[..len].copy_from_slice(&bytes[..len]);
    u64::from_be_bytes(buf)
}

fn extract_ordered_coord(col: &ArrayRef, row: usize, col_name: &str) -> Result<Option<u64>, Error> {
    if col.is_null(row) {
        return Ok(None);
    }
    let coord = match col.data_type() {
        DataType::Boolean => u64::from(
            col.as_any()
                .downcast_ref::<BooleanArray>()
                .expect("BooleanArray")
                .value(row),
        ),
        DataType::Int8 => encode_signed_64(i64::from(
            col.as_any()
                .downcast_ref::<Int8Array>()
                .expect("Int8Array")
                .value(row),
        )),
        DataType::Int16 => encode_signed_64(i64::from(
            col.as_any()
                .downcast_ref::<Int16Array>()
                .expect("Int16Array")
                .value(row),
        )),
        DataType::Int32 => encode_signed_64(i64::from(
            col.as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32Array")
                .value(row),
        )),
        DataType::Int64 => encode_signed_64(
            col.as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array")
                .value(row),
        ),
        DataType::UInt8 => u64::from(
            col.as_any()
                .downcast_ref::<UInt8Array>()
                .expect("UInt8Array")
                .value(row),
        ),
        DataType::UInt16 => u64::from(
            col.as_any()
                .downcast_ref::<UInt16Array>()
                .expect("UInt16Array")
                .value(row),
        ),
        DataType::UInt32 => u64::from(
            col.as_any()
                .downcast_ref::<UInt32Array>()
                .expect("UInt32Array")
                .value(row),
        ),
        DataType::UInt64 => col
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("UInt64Array")
            .value(row),
        DataType::Date32 => encode_signed_64(i64::from(
            col.as_any()
                .downcast_ref::<Date32Array>()
                .expect("Date32Array")
                .value(row),
        )),
        DataType::Timestamp(TimeUnit::Microsecond, _) => encode_signed_64(
            col.as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .expect("TimestampMicrosecondArray")
                .value(row),
        ),
        DataType::Decimal128(precision, _) => encode_decimal128(
            col.as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("Decimal128Array")
                .value(row),
            *precision,
        ),
        DataType::Utf8 => encode_utf8_prefix(
            col.as_any()
                .downcast_ref::<StringArray>()
                .expect("StringArray")
                .value(row),
        ),
        other => {
            return Err(Error::InvalidLayout(format!(
                "unsupported clustering column type {other} for {col_name:?}"
            )));
        }
    };
    Ok(Some(coord))
}

/// Moves bit `i` of `value` to bit `2 * i`.
fn spread_bits(value: u64) -> u128 {
    let half = |half: u64| {
        let mut bits = half & 0xffff_ffff;
        bits = (bits | (bits << 16)) & 0x0000_ffff_0000_ffff;
        bits = (bits | (bits << 8)) & 0x00ff_00ff_00ff_00ff;
        bits = (bits | (bits << 4)) & 0x0f0f_0f0f_0f0f_0f0f;
        bits = (bits | (bits << 2)) & 0x3333_3333_3333_3333;
        (bits | (bits << 1)) & 0x5555_5555_5555_5555
    };
    u128::from(half(value)) | (u128::from(half(value >> 32)) << 64)
}

pub fn z_order_bytes(coords: &[u64], out: &mut [u8]) {
    let dims = coords.len();
    debug_assert_eq!(out.len(), dims * 8);
    if let &[low, high] = coords {
        let key = spread_bits(low) | (spread_bits(high) << 1);
        out.copy_from_slice(&key.to_be_bytes());
        return;
    }
    out.fill(0);
    let total_bits = 64 * dims;
    for bit in 0..64 {
        for (dim, &value) in coords.iter().enumerate() {
            if ((value >> bit) & 1) != 0 {
                let msb_pos = total_bits - 1 - (bit * dims + dim);
                out[msb_pos / 8] |= 1_u8 << (7 - (msb_pos % 8));
            }
        }
    }
}

/// Multi-dimensional Hilbert curve index (Skilling 2004 / Butz) for `coords.len() >= 2`
/// with 64 bits per dimension, written big-endian into `out` (`coords.len() * 8` bytes).
pub fn hilbert_index_bytes(coords: &[u64], out: &mut [u8]) {
    let n = coords.len();
    debug_assert_eq!(out.len(), n * 8);
    let mut x = coords.to_vec();
    let mut q = 1_u64 << 63;
    while q > 1 {
        let p = q - 1;
        for i in 0..n {
            if (x[i] & q) != 0 {
                x[0] ^= p;
            } else {
                let t = (x[0] ^ x[i]) & p;
                x[0] ^= t;
                x[i] ^= t;
            }
        }
        q >>= 1;
    }
    for i in 1..n {
        x[i] ^= x[i - 1];
    }
    let mut t = 0_u64;
    let mut q = 1_u64 << 63;
    while q > 1 {
        if (x[n - 1] & q) != 0 {
            t ^= q - 1;
        }
        q >>= 1;
    }
    for item in &mut x {
        *item ^= t;
    }
    if let &[high, low] = x.as_slice() {
        let key = spread_bits(low) | (spread_bits(high) << 1);
        out.copy_from_slice(&key.to_be_bytes());
        return;
    }
    out.fill(0);
    let mut bit_pos = 0_usize;
    for bit in (0..64).rev() {
        for &coord in &x {
            if ((coord >> bit) & 1) != 0 {
                out[bit_pos / 8] |= 1_u8 << (7 - (bit_pos % 8));
            }
            bit_pos += 1;
        }
    }
}

pub(crate) fn compute_clustering_keys(
    batch: &RecordBatch,
    method: ClusteringMethod,
    column_indices: &[usize],
) -> Result<(ArrayRef, ArrayRef), Error> {
    let num_rows = batch.num_rows();
    let dims = column_indices.len();
    let key_bytes = dims * 8;
    let schema = batch.schema();
    let col_names: Vec<&str> = column_indices
        .iter()
        .map(|&idx| schema.field(idx).name().as_str())
        .collect();
    let cols: Vec<&ArrayRef> = column_indices
        .iter()
        .map(|&idx| batch.column(idx))
        .collect();

    let mut null_flags = BooleanBuilder::with_capacity(num_rows);
    let mut key_builder = FixedSizeBinaryBuilder::with_capacity(num_rows, key_bytes as i32);
    let mut coords = vec![0_u64; dims];
    let mut key_buf = vec![0_u8; key_bytes];

    for row in 0..num_rows {
        let mut has_null = false;
        for (dim, (&col, &name)) in cols.iter().zip(&col_names).enumerate() {
            match extract_ordered_coord(col, row, name)? {
                Some(v) => coords[dim] = v,
                None => {
                    has_null = true;
                    coords[dim] = 0;
                }
            }
        }
        null_flags.append_value(has_null);
        if has_null {
            key_buf.fill(0);
        } else {
            match method {
                ClusteringMethod::ZOrder => z_order_bytes(&coords, &mut key_buf),
                ClusteringMethod::Hilbert => hilbert_index_bytes(&coords, &mut key_buf),
            }
        }
        key_builder
            .append_value(&key_buf)
            .map_err(|e| Error::Encode(format!("failed to append clustering key: {e}")))?;
    }

    let null_array: ArrayRef = Arc::new(null_flags.finish());
    let key_array: ArrayRef = Arc::new(key_builder.finish());
    Ok((null_array, key_array))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn z_order_interleaves_bits_in_order() {
        let mut a = [0_u8; 16];
        let mut b = [0_u8; 16];
        let mut c = [0_u8; 16];
        let mut d = [0_u8; 16];
        z_order_bytes(&[0, 0], &mut a);
        z_order_bytes(&[1, 0], &mut b);
        z_order_bytes(&[0, 1], &mut c);
        z_order_bytes(&[1, 1], &mut d);
        assert_eq!(u128::from_be_bytes(a), 0);
        assert_eq!(u128::from_be_bytes(b), 1);
        assert_eq!(u128::from_be_bytes(c), 2);
        assert_eq!(u128::from_be_bytes(d), 3);
    }

    #[test]
    fn two_column_keys_match_the_bitwise_definition() {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        for _ in 0..200 {
            let mut next = || {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state
            };
            let (a, b) = (next(), next());
            let expected = (0..64).fold(0_u128, |key, bit| {
                key | (u128::from((a >> bit) & 1) << (2 * bit))
                    | (u128::from((b >> bit) & 1) << (2 * bit + 1))
            });
            let mut out = [0; 16];
            z_order_bytes(&[a, b], &mut out);
            assert_eq!(u128::from_be_bytes(out), expected);
        }
    }

    #[test]
    fn hilbert_nd_produces_distinct_ordered_keys_for_2d_and_3d() {
        let mut seen_2d = std::collections::BTreeSet::new();
        let mut buf_2d = [0_u8; 16];
        for x in 0..8_u64 {
            for y in 0..8_u64 {
                hilbert_index_bytes(&[x, y], &mut buf_2d);
                assert!(seen_2d.insert(buf_2d));
            }
        }
        assert_eq!(seen_2d.len(), 64);

        let mut seen_3d = std::collections::BTreeSet::new();
        let mut buf_3d = [0_u8; 24];
        for x in 0..4_u64 {
            for y in 0..4_u64 {
                for z in 0..4_u64 {
                    hilbert_index_bytes(&[x, y, z], &mut buf_3d);
                    assert!(seen_3d.insert(buf_3d));
                }
            }
        }
        assert_eq!(seen_3d.len(), 64);
    }

    #[test]
    fn decimal_and_signed_encoding_preserves_distinct_values_at_64_bits() {
        assert!(encode_decimal128(-500, 15) < encode_decimal128(0, 15));
        assert!(encode_decimal128(0, 15) < encode_decimal128(100, 15));
        assert!(encode_decimal128(100, 15) < encode_decimal128(101, 15));
        assert!(encode_decimal128(101, 15) < encode_decimal128(999_999_999_999_999, 15));

        assert!(encode_decimal128(i128::MIN, 38) < encode_decimal128(0, 38));
        assert!(encode_decimal128(0, 38) < encode_decimal128(i128::MAX, 38));

        assert!(encode_signed_64(i64::MIN) < encode_signed_64(-1));
        assert!(encode_signed_64(-1) < encode_signed_64(0));
        assert!(encode_signed_64(0) < encode_signed_64(1_704_067_200_000_000));
        assert!(encode_signed_64(1_704_067_200_000_000) < encode_signed_64(i64::MAX));
    }
}
