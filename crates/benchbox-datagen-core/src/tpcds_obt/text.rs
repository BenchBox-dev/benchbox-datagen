//! The delimited form of an OBT batch, byte-identical to DuckDB's `COPY ... (DELIMITER '|', HEADER FALSE, NULL '')`:
//! no header, no trailing delimiter, an empty field for NULL, and quoting only where DuckDB quotes.

use arrow::array::{Array, AsArray, Date32Array, Decimal128Array, Int32Array, StringArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;

enum Reader<'a> {
    Int(&'a Int32Array),
    Decimal(&'a Decimal128Array),
    Text(&'a StringArray),
    Date(&'a Date32Array),
}

impl<'a> Reader<'a> {
    fn new(array: &'a dyn Array) -> Reader<'a> {
        match array.data_type() {
            DataType::Int32 => Reader::Int(array.as_primitive()),
            DataType::Decimal128(15, 2) => Reader::Decimal(array.as_primitive()),
            DataType::Utf8 => Reader::Text(array.as_string()),
            DataType::Date32 => Reader::Date(array.as_primitive()),
            other => unreachable!("the OBT has no {other} column"),
        }
    }

    fn write(&self, row: usize, out: &mut Vec<u8>) {
        match self {
            Reader::Int(array) => {
                if array.is_valid(row) {
                    out.extend_from_slice(itoa::Buffer::new().format(array.value(row)).as_bytes());
                }
            }
            Reader::Decimal(array) => {
                if array.is_valid(row) {
                    push_decimal(array.value(row), out);
                }
            }
            Reader::Text(array) => {
                if array.is_valid(row) {
                    push_text(array.value(row).as_bytes(), out);
                }
            }
            Reader::Date(array) => {
                if array.is_valid(row) {
                    push_date(array.value(row), out);
                }
            }
        }
    }
}

/// Appends the rows of `batch` as delimited lines.
pub(crate) fn append_rows(batch: &RecordBatch, out: &mut Vec<u8>) {
    let readers: Vec<Reader<'_>> = batch
        .columns()
        .iter()
        .map(|column| Reader::new(column.as_ref()))
        .collect();
    for row in 0..batch.num_rows() {
        for (column, reader) in readers.iter().enumerate() {
            if column > 0 {
                out.push(b'|');
            }
            reader.write(row, out);
        }
        out.push(b'\n');
    }
}

/// A `DECIMAL(15,2)` as plain decimal text with two fractional digits.
fn push_decimal(unscaled: i128, out: &mut Vec<u8>) {
    if unscaled < 0 {
        out.push(b'-');
    }
    let magnitude = unscaled.unsigned_abs();
    out.extend_from_slice(itoa::Buffer::new().format(magnitude / 100).as_bytes());
    let cents = (magnitude % 100) as u8;
    out.extend_from_slice(&[b'.', b'0' + cents / 10, b'0' + cents % 10]);
}

/// A `DATE` as `YYYY-MM-DD` from days since 1970-01-01 (the proleptic Gregorian calendar).
fn push_date(days: i32, out: &mut Vec<u8>) {
    let shifted = i64::from(days) + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    out.extend_from_slice(format!("{year:04}-{month:02}-{day:02}").as_bytes());
}

/// A text value; DuckDB writes an empty string as `""` and quotes a value with the delimiter, a quote, a line break
/// or `#` (its comment character) anywhere in it.
fn push_text(value: &[u8], out: &mut Vec<u8>) {
    let needs_quotes = value.is_empty()
        || value
            .iter()
            .any(|byte| matches!(byte, b'|' | b'"' | b'\n' | b'\r' | b'#'));
    if !needs_quotes {
        out.extend_from_slice(value);
        return;
    }
    out.push(b'"');
    for &byte in value {
        if byte == b'"' {
            out.push(b'"');
        }
        out.push(byte);
    }
    out.push(b'"');
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    #[test]
    fn rows_use_duckdb_text_for_every_type_and_leave_nulls_empty() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int32, true),
            Field::new("d", DataType::Decimal128(15, 2), true),
            Field::new("t", DataType::Utf8, true),
            Field::new("c", DataType::Date32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![Some(-7), None, Some(0)])),
                Arc::new(
                    Decimal128Array::from(vec![Some(-5), Some(120_045), None])
                        .with_precision_and_scale(15, 2)
                        .unwrap(),
                ),
                Arc::new(StringArray::from(vec![
                    Some("plain"),
                    Some("a|b \"q\""),
                    Some("brand #2"),
                ])),
                Arc::new(Date32Array::from(vec![Some(0), Some(10_227), Some(-1)])),
            ],
        )
        .unwrap();
        let mut out = Vec::new();
        append_rows(&batch, &mut out);
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "-7|-0.05|plain|1970-01-01\n|1200.45|\"a|b \"\"q\"\"\"|1998-01-01\n0||\"brand #2\"|1969-12-31\n"
        );
    }

    #[test]
    fn dates_cover_leap_days_and_the_tpcds_range() {
        let mut out = Vec::new();
        for days in [11_016, 11_017, -25_567, 47_482] {
            push_date(days, &mut out);
            out.push(b' ');
        }
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "2000-02-29 2000-03-01 1900-01-01 2100-01-01 "
        );
    }
}
