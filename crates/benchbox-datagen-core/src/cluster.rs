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

pub(crate) fn bits_per_dimension(dims: usize) -> u32 {
    (128 / dims.max(1)).min(64) as u32
}

fn encode_signed_domain(value: i128, type_bits: u32, target_bits: u32) -> u64 {
    debug_assert!((1..=128).contains(&type_bits));
    debug_assert!((1..=64).contains(&target_bits));
    if target_bits == 64 && type_bits <= 64 {
        return (value as i64 as u64) ^ (1_u64 << 63);
    }
    let ordered = if type_bits == 128 {
        (value as u128) ^ (1_u128 << 127)
    } else {
        let mask = (1_u128 << type_bits) - 1;
        ((value as u128) ^ (1_u128 << (type_bits - 1))) & mask
    };
    if target_bits >= type_bits {
        ordered as u64
    } else {
        (ordered >> (type_bits - target_bits)) as u64
    }
}

fn encode_unsigned_domain(value: u64, type_bits: u32, target_bits: u32) -> u64 {
    debug_assert!((1..=64).contains(&type_bits));
    debug_assert!((1..=64).contains(&target_bits));
    if target_bits >= type_bits {
        value
    } else {
        value >> (type_bits - target_bits)
    }
}

fn encode_utf8_prefix(s: &str, bits: u32) -> u64 {
    let bytes = s.as_bytes();
    let mut buf = [0_u8; 8];
    let len = bytes.len().min(8);
    buf[..len].copy_from_slice(&bytes[..len]);
    let full = u64::from_be_bytes(buf);
    if bits == 64 {
        full
    } else {
        full >> (64 - bits)
    }
}

fn extract_ordered_coord(
    col: &ArrayRef,
    row: usize,
    bits: u32,
    col_name: &str,
) -> Result<Option<u64>, Error> {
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
        DataType::Int8 => encode_signed_domain(
            i128::from(
                col.as_any()
                    .downcast_ref::<Int8Array>()
                    .expect("Int8Array")
                    .value(row),
            ),
            8,
            bits,
        ),
        DataType::Int16 => encode_signed_domain(
            i128::from(
                col.as_any()
                    .downcast_ref::<Int16Array>()
                    .expect("Int16Array")
                    .value(row),
            ),
            16,
            bits,
        ),
        DataType::Int32 => encode_signed_domain(
            i128::from(
                col.as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("Int32Array")
                    .value(row),
            ),
            32,
            bits,
        ),
        DataType::Int64 => encode_signed_domain(
            i128::from(
                col.as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Int64Array")
                    .value(row),
            ),
            64,
            bits,
        ),
        DataType::UInt8 => encode_unsigned_domain(
            u64::from(
                col.as_any()
                    .downcast_ref::<UInt8Array>()
                    .expect("UInt8Array")
                    .value(row),
            ),
            8,
            bits,
        ),
        DataType::UInt16 => encode_unsigned_domain(
            u64::from(
                col.as_any()
                    .downcast_ref::<UInt16Array>()
                    .expect("UInt16Array")
                    .value(row),
            ),
            16,
            bits,
        ),
        DataType::UInt32 => encode_unsigned_domain(
            u64::from(
                col.as_any()
                    .downcast_ref::<UInt32Array>()
                    .expect("UInt32Array")
                    .value(row),
            ),
            32,
            bits,
        ),
        DataType::UInt64 => encode_unsigned_domain(
            col.as_any()
                .downcast_ref::<UInt64Array>()
                .expect("UInt64Array")
                .value(row),
            64,
            bits,
        ),
        DataType::Date32 => encode_signed_domain(
            i128::from(
                col.as_any()
                    .downcast_ref::<Date32Array>()
                    .expect("Date32Array")
                    .value(row),
            ),
            32,
            bits,
        ),
        DataType::Timestamp(TimeUnit::Microsecond, _) => encode_signed_domain(
            i128::from(
                col.as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .expect("TimestampMicrosecondArray")
                    .value(row),
            ),
            64,
            bits,
        ),
        DataType::Decimal128(_, _) => encode_signed_domain(
            col.as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("Decimal128Array")
                .value(row),
            128,
            bits,
        ),
        DataType::Utf8 => encode_utf8_prefix(
            col.as_any()
                .downcast_ref::<StringArray>()
                .expect("StringArray")
                .value(row),
            bits,
        ),
        other => {
            return Err(Error::InvalidLayout(format!(
                "unsupported clustering column type {other} for {col_name:?}"
            )));
        }
    };
    Ok(Some(coord))
}

pub fn z_order_128(coords: &[u64], bits: u32) -> u128 {
    let dims = coords.len() as u32;
    let mut key = 0_u128;
    for bit in 0..bits {
        for (dim, &value) in coords.iter().enumerate() {
            let b = u128::from((value >> bit) & 1);
            key |= b << (bit * dims + dim as u32);
        }
    }
    key
}

/// Multi-dimensional Hilbert curve index (Skilling 2004 / Butz) for `coords.len() >= 2`
/// and `bits` bits per dimension (`coords.len() * bits <= 128`).
pub fn hilbert_index_nd(coords: &[u64], bits: u32) -> u128 {
    let n = coords.len();
    let mut x = coords.to_vec();
    let mut q = 1_u64 << (bits - 1);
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
    let mut q = 1_u64 << (bits - 1);
    while q > 1 {
        if (x[n - 1] & q) != 0 {
            t ^= q - 1;
        }
        q >>= 1;
    }
    for item in &mut x {
        *item ^= t;
    }
    // Transpose Gray-coded coordinates into a single 128-bit Hilbert index
    let mut index = 0_u128;
    for bit in (0..bits).rev() {
        for &coord in &x {
            index = (index << 1) | u128::from((coord >> bit) & 1);
        }
    }
    index
}

pub(crate) fn compute_clustering_keys(
    batch: &RecordBatch,
    method: ClusteringMethod,
    column_indices: &[usize],
) -> Result<(ArrayRef, ArrayRef), Error> {
    let num_rows = batch.num_rows();
    let dims = column_indices.len();
    let bits = bits_per_dimension(dims);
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
    let mut key_builder = FixedSizeBinaryBuilder::with_capacity(num_rows, 16);
    let mut coords = vec![0_u64; dims];

    for row in 0..num_rows {
        let mut has_null = false;
        for (dim, (&col, &name)) in cols.iter().zip(&col_names).enumerate() {
            match extract_ordered_coord(col, row, bits, name)? {
                Some(v) => coords[dim] = v,
                None => {
                    has_null = true;
                    coords[dim] = 0;
                }
            }
        }
        null_flags.append_value(has_null);
        let key = if has_null {
            0_u128
        } else {
            match method {
                ClusteringMethod::ZOrder => z_order_128(&coords, bits),
                ClusteringMethod::Hilbert => hilbert_index_nd(&coords, bits),
            }
        };
        key_builder
            .append_value(key.to_be_bytes())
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
        assert_eq!(z_order_128(&[0, 0], 2), 0);
        assert_eq!(z_order_128(&[1, 0], 2), 1);
        assert_eq!(z_order_128(&[0, 1], 2), 2);
        assert_eq!(z_order_128(&[1, 1], 2), 3);
    }

    #[test]
    fn hilbert_nd_is_bijective_for_2d_and_3d() {
        let mut seen_2d = std::collections::BTreeSet::new();
        for x in 0..8_u64 {
            for y in 0..8_u64 {
                let idx = hilbert_index_nd(&[x, y], 3);
                assert!(idx < 64);
                assert!(seen_2d.insert(idx));
            }
        }
        assert_eq!(seen_2d.len(), 64);

        let mut seen_3d = std::collections::BTreeSet::new();
        for x in 0..4_u64 {
            for y in 0..4_u64 {
                for z in 0..4_u64 {
                    let idx = hilbert_index_nd(&[x, y, z], 2);
                    assert!(idx < 64);
                    assert!(seen_3d.insert(idx));
                }
            }
        }
        assert_eq!(seen_3d.len(), 64);
    }

    #[test]
    fn full_domain_encoding_preserves_order_and_fits_target_bits() {
        let a = encode_signed_domain(i64::MIN as i128, 64, 42);
        let b = encode_signed_domain(-1, 64, 42);
        let c = encode_signed_domain(0, 64, 42);
        let d = encode_signed_domain(1_704_067_200_000_000, 64, 42);
        let e = encode_signed_domain(i64::MAX as i128, 64, 42);
        assert!(a < b && b <= c && c < d && d < e);
        assert!(e < (1_u64 << 42));

        let d_min = encode_signed_domain(i128::MIN, 128, 42);
        let d_zero = encode_signed_domain(0, 128, 42);
        let d_max = encode_signed_domain(i128::MAX, 128, 42);
        assert!(d_min < d_zero && d_zero < d_max);
        assert!(d_max < (1_u64 << 42));

        assert_eq!(encode_unsigned_domain(0, 64, 8), 0);
        assert_eq!(encode_unsigned_domain(u64::MAX, 64, 8), 255);
    }
}
