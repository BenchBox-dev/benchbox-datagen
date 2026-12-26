use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use arrow::array::{Array, ArrayData, ArrayRef, RecordBatch, RecordBatchOptions, make_array};
use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::error::ArrowError;

use crate::Error;

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    while !buf.is_empty() {
        match std::os::windows::fs::FileExt::seek_read(file, buf, offset) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => {
                buf = &mut buf[read..];
                offset += read as u64;
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

pub(crate) fn batch_bytes(batch: &RecordBatch) -> Result<usize, Error> {
    batch.columns().iter().try_fold(0, |total, column| {
        let bytes = column
            .to_data()
            .get_slice_memory_size()
            .map_err(|e| Error::Encode(format!("failed to size a sort batch: {e}")))?;
        Ok(total + bytes)
    })
}

/// Marks a column stored as its own bytes. Otherwise the marker is the byte width of the offsets
/// from the smallest value.
const RAW: u8 = u8::MAX;

/// Calls a function with a width from 1 to 8 as its first constant argument.
macro_rules! with_width {
    ($width:expr, $function:ident[$($type:ty)?]($($argument:expr),*)) => {
        match $width {
            1 => $function::<1 $(, $type)?>($($argument),*),
            2 => $function::<2 $(, $type)?>($($argument),*),
            3 => $function::<3 $(, $type)?>($($argument),*),
            4 => $function::<4 $(, $type)?>($($argument),*),
            5 => $function::<5 $(, $type)?>($($argument),*),
            6 => $function::<6 $(, $type)?>($($argument),*),
            7 => $function::<7 $(, $type)?>($($argument),*),
            _ => $function::<8 $(, $type)?>($($argument),*),
        }
    };
}

fn byte_width(range: u64) -> u8 {
    (u64::BITS - range.leading_zeros()).div_ceil(8) as u8
}

fn put_offsets<const WIDTH: usize>(out: &mut Vec<u8>, offsets: impl ExactSizeIterator<Item = u64>) {
    let start = out.len();
    out.resize(start + offsets.len() * WIDTH, 0);
    for (slot, offset) in out[start..]
        .as_chunks_mut::<WIDTH>()
        .0
        .iter_mut()
        .zip(offsets)
    {
        slot.copy_from_slice(&offset.to_le_bytes()[..WIDTH]);
    }
}

fn pack(out: &mut Vec<u8>, values: impl ExactSizeIterator<Item = i64> + Clone) {
    let (min, max) = values
        .clone()
        .fold((i64::MAX, i64::MIN), |(min, max), value| {
            (min.min(value), max.max(value))
        });
    let width = byte_width(if min > max {
        0
    } else {
        max.wrapping_sub(min) as u64
    });
    out.push(width);
    out.extend_from_slice(&i128::from(min).to_le_bytes());
    let offsets = values.map(|value| value.wrapping_sub(min) as u64);
    if width > 0 {
        with_width!(width, put_offsets[](out, offsets));
    }
}

fn pack_wide(out: &mut Vec<u8>, values: &[i128]) {
    let (min, max) = values
        .iter()
        .fold((i128::MAX, i128::MIN), |(min, max), &value| {
            (min.min(value), max.max(value))
        });
    let range = if min > max {
        0
    } else {
        max.wrapping_sub(min) as u128
    };
    let Ok(range) = u64::try_from(range) else {
        out.push(RAW);
        out.extend(values.iter().flat_map(|value| value.to_ne_bytes()));
        return;
    };
    let width = byte_width(range);
    out.push(width);
    out.extend_from_slice(&min.to_le_bytes());
    let offsets = values.iter().map(|value| value.wrapping_sub(min) as u64);
    if width > 0 {
        with_width!(width, put_offsets[](out, offsets));
    }
}

fn pack_column(out: &mut Vec<u8>, data: &ArrayData) -> Result<(), Error> {
    let len = data.len();
    match data.nulls() {
        Some(nulls) if nulls.null_count() > 0 => {
            out.push(1);
            out.extend_from_slice(&nulls.inner().sliced());
        }
        _ => out.push(0),
    }
    match data.data_type() {
        DataType::Boolean => {
            let bits = BooleanBuffer::new(data.buffers()[0].clone(), data.offset(), len);
            out.extend_from_slice(&bits.sliced());
        }
        DataType::Utf8 => {
            let ends = &data.buffer::<i32>(0)[..len + 1];
            pack(
                out,
                ends[1..].iter().zip(ends).map(|(b, a)| i64::from(b - a)),
            );
            let text = &data.buffers()[1].as_slice()[ends[0] as usize..ends[len] as usize];
            out.extend_from_slice(text);
        }
        DataType::FixedSizeList(_, size) => {
            let size = *size as usize;
            pack_column(
                out,
                &data.child_data()[0].slice(data.offset() * size, len * size),
            )?;
        }
        DataType::Decimal128(_, _) => pack_wide(out, &data.buffer::<i128>(0)[..len]),
        other => {
            let raw = |out: &mut Vec<u8>, width: usize| {
                out.push(RAW);
                let start = data.offset() * width;
                out.extend_from_slice(&data.buffers()[0].as_slice()[start..start + len * width]);
            };
            match (other.is_floating(), other.primitive_width()) {
                (false, Some(8)) => pack(out, data.buffer::<i64>(0)[..len].iter().copied()),
                (false, Some(4)) => {
                    pack(
                        out,
                        data.buffer::<i32>(0)[..len].iter().map(|&v| i64::from(v)),
                    );
                }
                (_, Some(width)) => raw(out, width),
                (_, None) => {
                    return Err(Error::Encode(format!(
                        "cannot sort a table with a column of type {other}"
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Encodes `batch` on the calling thread, so only the append is serial.
pub(crate) fn encode_block(batch: &RecordBatch) -> Result<Vec<u8>, Error> {
    let mut out = Vec::with_capacity(batch_bytes(batch)? / 2 + 64);
    for column in batch.columns() {
        pack_column(&mut out, &column.to_data())?;
    }
    Ok(out)
}

struct Unpacker<'a> {
    bytes: &'a [u8],
}

impl<'a> Unpacker<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], ArrowError> {
        let (taken, rest) = self
            .bytes
            .split_at_checked(len)
            .ok_or_else(|| ArrowError::ParseError("sort block is too short".to_owned()))?;
        self.bytes = rest;
        Ok(taken)
    }

    fn bits(&mut self, len: usize) -> Result<BooleanBuffer, ArrowError> {
        let bytes = self.take(len.div_ceil(8))?;
        Ok(BooleanBuffer::new(Buffer::from(bytes), 0, len))
    }

    fn values<T>(
        &mut self,
        len: usize,
        convert: impl Fn(i128, u64) -> T,
    ) -> Result<Buffer, ArrowError>
    where
        T: arrow::datatypes::ArrowNativeType,
    {
        fn offsets<const WIDTH: usize, T>(bytes: &[u8], convert: impl Fn(u64) -> T) -> Vec<T> {
            bytes
                .as_chunks::<WIDTH>()
                .0
                .iter()
                .map(|chunk| {
                    let mut offset = [0; 8];
                    offset[..WIDTH].copy_from_slice(chunk);
                    convert(u64::from_le_bytes(offset))
                })
                .collect()
        }

        let width = self.take(1)?[0];
        if width == RAW {
            return Ok(Buffer::from(self.take(len * size_of::<T>())?));
        }
        let mut min = [0; 16];
        min.copy_from_slice(self.take(16)?);
        let min = i128::from_le_bytes(min);
        let bytes = self.take(len * usize::from(width))?;
        let convert = |offset| convert(min, offset);
        if width == 0 {
            return Ok(Buffer::from_vec(
                (0..len).map(|_| convert(0)).collect::<Vec<T>>(),
            ));
        }
        Ok(Buffer::from_vec(with_width!(
            width,
            offsets[T](bytes, convert)
        )))
    }

    fn column(&mut self, data_type: &DataType, len: usize) -> Result<ArrayData, ArrowError> {
        let nulls = match self.take(1)?[0] {
            0 => None,
            _ => Some(NullBuffer::new(self.bits(len)?)),
        };
        let builder = ArrayData::builder(data_type.clone()).len(len).nulls(nulls);
        match data_type {
            DataType::Boolean => builder.add_buffer(self.bits(len)?.into_inner()),
            DataType::Utf8 => {
                let lengths = self.values(len, |min, offset| {
                    (min as i64).wrapping_add(offset as i64) as i32
                })?;
                let mut ends = Vec::with_capacity(len + 1);
                let mut end = 0i32;
                ends.push(end);
                ends.extend(lengths.typed_data::<i32>().iter().map(|length| {
                    end += length;
                    end
                }));
                let text = Buffer::from(self.take(end as usize)?);
                builder.add_buffer(Buffer::from_vec(ends)).add_buffer(text)
            }
            DataType::FixedSizeList(field, size) => {
                builder.add_child_data(self.column(field.data_type(), len * *size as usize)?)
            }
            DataType::Decimal128(_, _) => builder
                .add_buffer(self.values(len, |min, offset| min.wrapping_add(i128::from(offset)))?),
            other => builder.add_buffer(match other.primitive_width() {
                Some(8) => {
                    self.values(len, |min, offset| (min as i64).wrapping_add(offset as i64))?
                }
                Some(4) => self.values(len, |min, offset| {
                    (min as i64).wrapping_add(offset as i64) as i32
                })?,
                Some(2) => self.values(len, |_, offset| offset as i16)?,
                _ => self.values(len, |_, offset| offset as i8)?,
            }),
        }
        .build()
    }
}

fn decode_block(schema: &SchemaRef, rows: usize, bytes: &[u8]) -> Result<RecordBatch, ArrowError> {
    let mut unpacker = Unpacker { bytes };
    let columns = schema
        .fields()
        .iter()
        .map(|field| Ok(make_array(unpacker.column(field.data_type(), rows)?)))
        .collect::<Result<Vec<ArrayRef>, ArrowError>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(schema.clone(), columns, &options)
}

/// Where one encoded batch of rows sits in a [`SpillFile`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct Block {
    offset: u64,
    len: usize,
    rows: usize,
}

/// One private temporary file of encoded batches. It is appended to by one thread, then read at
/// any offset by many, and it is removed on drop.
pub(crate) struct SpillFile {
    file: File,
    path: PathBuf,
    schema: SchemaRef,
    len: u64,
    _dir: tempfile::TempDir,
}

impl SpillFile {
    pub(crate) fn create(parent: &Path, table: &str, schema: SchemaRef) -> Result<Self, Error> {
        let mut builder = tempfile::Builder::new();
        #[cfg(unix)]
        builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
        let dir = builder
            .prefix(&format!(".benchbox-sort-{table}-"))
            .tempdir_in(parent)
            .map_err(|e| Error::Write(format!("{}: {e}", parent.display())))?;
        let path = dir.path().join("runs");
        let file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|e| Error::Write(format!("{}: {e}", path.display())))?;
        Ok(Self {
            file,
            path,
            schema,
            len: 0,
            _dir: dir,
        })
    }

    pub(crate) fn append(&mut self, encoded: &[u8], rows: usize) -> Result<Block, Error> {
        let block = Block {
            offset: self.len,
            len: encoded.len(),
            rows,
        };
        self.file
            .write_all(encoded)
            .map_err(|e| self.write_error(&e))?;
        self.len += encoded.len() as u64;
        Ok(block)
    }

    pub(crate) fn read(&self, block: Block) -> Result<RecordBatch, Error> {
        let mut bytes = vec![0; block.len];
        read_exact_at(&self.file, &mut bytes, block.offset).map_err(|e| self.write_error(&e))?;
        decode_block(&self.schema, block.rows, &bytes)
            .map_err(|e| Error::Encode(format!("{}: {e}", self.path.display())))
    }

    fn write_error(&self, error: &io::Error) -> Error {
        Error::Write(format!("{}: {error}", self.path.display()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        BooleanArray, Decimal128Array, FixedSizeListArray, Float32Array, Float64Array, Int8Array,
        Int16Array, Int32Array, Int64Array, StringArray, TimestampMicrosecondArray, UInt32Array,
        UInt64Array,
    };
    use arrow::datatypes::Field;

    use super::*;
    use crate::{Benchmark, GeneratorOptions, table_schema};

    fn sample() -> RecordBatch {
        let some = |i: i64| (i % 5 != 2).then_some(i);
        let floats = Arc::new(Float32Array::from_iter_values(
            (0..400).map(|i| i as f32 * 0.37),
        ));
        let item = Arc::new(Field::new("item", DataType::Float32, false));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(BooleanArray::from_iter(
                (0..100).map(|i| some(i).map(|i| i % 2 == 0)),
            )),
            Arc::new(Int8Array::from_iter(
                (0..100).map(|i| some(i).map(|i| i as i8 - 50)),
            )),
            Arc::new(Int16Array::from_iter_values((0..100).map(|i| i16::MIN + i))),
            Arc::new(Int32Array::from_iter_values(
                (0..100).map(|i| i32::MAX.wrapping_sub(i << 25)),
            )),
            Arc::new(Int64Array::from_iter(
                (0..100).map(|i| some(i).map(|i| -(i << 40))),
            )),
            Arc::new(Int64Array::from_iter_values(
                (0..100).map(|i| if i % 2 == 0 { i64::MIN } else { i64::MAX }),
            )),
            Arc::new(Int64Array::from(vec![7; 100])),
            Arc::new(UInt32Array::from_iter_values(
                (0..100).map(|i| u32::MAX - i),
            )),
            Arc::new(UInt64Array::from_iter_values(
                (0..100).map(|i| u64::MAX / (i + 1)),
            )),
            Arc::new(TimestampMicrosecondArray::from_iter_values(
                (0..100).map(|i| 1_700_000_000_000_000 + i * 977),
            )),
            Arc::new(Decimal128Array::from_iter_values(
                (0..100).map(|i| i * 12_345 - 99),
            )),
            Arc::new(Decimal128Array::from_iter_values(
                [i128::MIN, i128::MAX].repeat(50),
            )),
            Arc::new(Float64Array::from_iter_values((0..100).map(|i| {
                if i == 3 {
                    f64::NAN
                } else {
                    -1.0 / f64::from(i)
                }
            }))),
            Arc::new(StringArray::from_iter(
                (0..100).map(|i| some(i).map(|i| "é".repeat(i as usize % 300))),
            )),
            Arc::new(FixedSizeListArray::new(item, 4, floats, None)),
        ];
        let names = (0..columns.len()).map(|i| format!("c{i}"));
        RecordBatch::try_from_iter_with_nullable(
            names
                .zip(columns)
                .map(|(name, column)| (name, column, true)),
        )
        .unwrap()
    }

    #[test]
    fn blocks_read_back_in_any_order_and_a_short_file_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let batch = sample();
        let batches = [
            batch.clone(),
            batch.slice(13, 61),
            batch.slice(99, 1),
            batch.slice(4, 0),
        ];
        let mut spill = SpillFile::create(dir.path(), "t", batch.schema()).unwrap();
        let blocks: Vec<Block> = batches
            .iter()
            .map(|batch| {
                spill
                    .append(&encode_block(batch).unwrap(), batch.num_rows())
                    .unwrap()
            })
            .collect();
        for (block, batch) in blocks.iter().zip(&batches).rev() {
            let read = spill.read(*block).unwrap();
            assert_eq!(format!("{read:?}"), format!("{batch:?}"));
        }

        spill.file.set_len(blocks[1].offset + 1).unwrap();
        assert!(matches!(spill.read(blocks[1]), Err(Error::Write(_))));
        spill.read(blocks[0]).unwrap();

        drop(spill);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn a_failed_write_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let batch = sample();
        let mut spill = SpillFile::create(dir.path(), "t", batch.schema()).unwrap();
        spill.file = File::open(&spill.path).unwrap();
        let encoded = encode_block(&batch).unwrap();
        assert!(matches!(spill.append(&encoded, 100), Err(Error::Write(_))));
    }

    #[test]
    fn every_generated_column_type_can_be_spilled() {
        for benchmark in Benchmark::all() {
            for table in benchmark.tables() {
                let schema = table_schema(benchmark, table, &GeneratorOptions::Default).unwrap();
                let empty = RecordBatch::new_empty(schema.clone());
                let bytes = encode_block(&empty).unwrap();
                assert_eq!(
                    decode_block(&schema, 0, &bytes).unwrap(),
                    empty,
                    "{benchmark:?}.{table}"
                );
            }
        }
    }
}
