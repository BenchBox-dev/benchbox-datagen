//! One job of the OBT: a chunk of source rows (tickets or orders) of one channel. The job reads the sales lines
//! and the returns of the same source rows, pairs each return with its sale by walking both streams in step,
//! and builds the output columns from the sales line, the paired return and the dimension rows their keys name.

use std::collections::HashMap;
use std::ops::RangeInclusive;

use arrow::array::{
    Array, ArrayRef, AsArray, Int32Array, Int64Array, StringArray, StringBuilder, UInt32Array,
    UInt32Builder, new_null_array,
};
use arrow::compute::{cast, concat_batches, take};
use arrow::datatypes::{DataType, Int32Type, SchemaRef};
use arrow::record_batch::RecordBatch;

use super::dims::{Dimensions, encode_error, to_kind};
use super::plan::{Cell, INCOME_BAND_KEY_COLUMN, Key, Kind, Plan};
use super::text;
use crate::{Error, tpcds};

pub(crate) struct Context<'a> {
    pub plan: &'a Plan,
    pub dims: &'a Dimensions,
    pub schema: SchemaRef,
    pub scale_factor: f64,
    /// Build delimited text instead of an Arrow batch.
    pub delimited: bool,
}

pub(crate) struct Chunk {
    pub channel: usize,
    pub range: RangeInclusive<u64>,
    /// The first chunk of a requested part other than the first.
    pub starts_part: bool,
}

pub(crate) enum Data {
    Batch(RecordBatch),
    Text(Vec<u8>),
}

pub(crate) struct Output {
    pub channel: usize,
    pub rows: u64,
    pub with_returns: u64,
    /// Rows of `date_dim` and of `item` that are the `sold_date_sk` or `item_sk` of a row, one bit each.
    pub sold_dates: Vec<u64>,
    pub items: Vec<u64>,
    pub data: Data,
}

fn read(table: &str, scale_factor: f64, range: &RangeInclusive<u64>) -> Result<RecordBatch, Error> {
    let reader = tpcds::batches(table, scale_factor, range.clone());
    let schema = arrow::record_batch::RecordBatchReader::schema(&reader);
    let batches = reader
        .collect::<Result<Vec<_>, _>>()
        .map_err(encode_error)?;
    concat_batches(&schema, &batches).map_err(encode_error)
}

/// For each sale line the row of the returns batch that returns it. Both streams list the lines of the source rows
/// in generation order and the returns are the returned subsequence of the sales, so one pass pairs them.
fn pair(
    sales: &RecordBatch,
    returns: &RecordBatch,
    columns: [(usize, usize); 2],
) -> Result<UInt32Array, Error> {
    let int64 = |batch: &RecordBatch, column: usize| -> Result<Int64Array, Error> {
        let array = cast(batch.column(column), &DataType::Int64).map_err(encode_error)?;
        Ok(array.as_primitive::<arrow::datatypes::Int64Type>().clone())
    };
    let (sale_order, sale_item) = (int64(sales, columns[0].0)?, int64(sales, columns[1].0)?);
    let (return_order, return_item) =
        (int64(returns, columns[0].1)?, int64(returns, columns[1].1)?);
    let mut paired = UInt32Builder::with_capacity(sales.num_rows());
    let mut next = 0;
    for line in 0..sales.num_rows() {
        if next < returns.num_rows()
            && return_order.value(next) == sale_order.value(line)
            && return_item.value(next) == sale_item.value(line)
        {
            paired.append_value(next as u32);
            next += 1;
        } else {
            paired.append_null();
        }
    }
    if next != returns.num_rows() {
        return Err(Error::Encode(format!(
            "{} of {} returns rows match no sale line of the same source rows",
            returns.num_rows() - next,
            returns.num_rows()
        )));
    }
    Ok(paired.finish())
}

/// Builds the columns of one job lazily and shares what roles and columns have in common.
struct Builder<'a> {
    ctx: &'a Context<'a>,
    channel: usize,
    sales: &'a RecordBatch,
    returns: &'a RecordBatch,
    paired: &'a UInt32Array,
    sales_columns: HashMap<usize, ArrayRef>,
    returns_columns: HashMap<usize, ArrayRef>,
    rows: HashMap<usize, UInt32Array>,
    gathered: HashMap<(usize, usize), ArrayRef>,
    band_rows: HashMap<usize, UInt32Array>,
    bands: HashMap<(usize, usize), ArrayRef>,
    nulls: HashMap<usize, ArrayRef>,
}

impl Builder<'_> {
    fn sales_column(&mut self, column: usize) -> Result<ArrayRef, Error> {
        if let Some(array) = self.sales_columns.get(&column) {
            return Ok(array.clone());
        }
        let plan = self.ctx.plan;
        let kind = plan.tables[plan.channels[self.channel].sales].columns[column].1;
        let array = to_kind(self.sales.column(column), kind)?;
        self.sales_columns.insert(column, array.clone());
        Ok(array)
    }

    /// A returns column per sale line, NULL where the sale has no return.
    fn returns_column(&mut self, column: usize) -> Result<ArrayRef, Error> {
        if let Some(array) = self.returns_columns.get(&column) {
            return Ok(array.clone());
        }
        let plan = self.ctx.plan;
        let kind = plan.tables[plan.channels[self.channel].returns].columns[column].1;
        let source = to_kind(self.returns.column(column), kind)?;
        let array = take(source.as_ref(), self.paired, None).map_err(encode_error)?;
        self.returns_columns.insert(column, array.clone());
        Ok(array)
    }

    /// The dimension row of every sale line for `role` (a canonical role).
    fn rows_of(&mut self, role: usize) -> Result<UInt32Array, Error> {
        if let Some(rows) = self.rows.get(&role) {
            return Ok(rows.clone());
        }
        let plan = self.ctx.plan;
        let keys = match plan.roles[role].keys[self.channel] {
            Key::Sales(column) => self.sales_column(column)?,
            Key::Returns(column) => self.returns_column(column)?,
            Key::Via {
                role: parent,
                column,
            } => self.gather(plan.canonical[self.channel][parent], column)?,
            Key::Absent => unreachable!("an absent role has no rows to look up"),
        };
        let keys: &Int32Array = keys.as_primitive::<Int32Type>();
        let rows = self.ctx.dims.table(plan.roles[role].table).rows_of(keys);
        self.rows.insert(role, rows.clone());
        Ok(rows)
    }

    fn gather(&mut self, role: usize, column: usize) -> Result<ArrayRef, Error> {
        if let Some(array) = self.gathered.get(&(role, column)) {
            return Ok(array.clone());
        }
        let rows = self.rows_of(role)?;
        let table = self.ctx.dims.table(self.ctx.plan.roles[role].table);
        let array = take(table.columns[column].as_ref(), &rows, None).map_err(encode_error)?;
        self.gathered.insert((role, column), array.clone());
        Ok(array)
    }

    /// A column of the income band of the household demographics row `role` found.
    fn band(&mut self, role: usize, column: usize) -> Result<ArrayRef, Error> {
        if let Some(array) = self.bands.get(&(role, column)) {
            return Ok(array.clone());
        }
        let plan = self.ctx.plan;
        let rows = match self.band_rows.get(&role) {
            Some(rows) => rows.clone(),
            None => {
                let key_column = plan.tables[plan.roles[role].table].column(INCOME_BAND_KEY_COLUMN);
                let keys = self.gather(role, key_column)?;
                let rows = self
                    .ctx
                    .dims
                    .table(plan.income_band)
                    .rows_of(keys.as_primitive::<Int32Type>());
                self.band_rows.insert(role, rows.clone());
                rows
            }
        };
        let table = self.ctx.dims.table(plan.income_band);
        let array = take(table.columns[column].as_ref(), &rows, None).map_err(encode_error)?;
        self.bands.insert((role, column), array.clone());
        Ok(array)
    }

    fn null_column(&mut self, kind: Kind) -> ArrayRef {
        self.nulls
            .entry(kind as usize)
            .or_insert_with(|| new_null_array(&kind.data_type(), self.sales.num_rows()))
            .clone()
    }

    fn column(&mut self, index: usize) -> Result<ArrayRef, Error> {
        let plan = self.ctx.plan;
        let column = &plan.columns[index];
        let canonical = &plan.canonical[self.channel];
        match &column.cells[self.channel] {
            Cell::Null => Ok(self.null_column(column.kind)),
            Cell::Literal(value) => Ok(std::sync::Arc::new(StringArray::from_iter_values(
                std::iter::repeat_n(value.as_str(), self.sales.num_rows()),
            ))),
            Cell::HasReturn => {
                let mut flags =
                    StringBuilder::with_capacity(self.sales.num_rows(), self.sales.num_rows());
                for line in 0..self.sales.num_rows() {
                    flags.append_value(if self.paired.is_valid(line) { "Y" } else { "N" });
                }
                Ok(std::sync::Arc::new(flags.finish()))
            }
            Cell::Sales(source) => {
                let array = self.sales_column(*source)?;
                to_kind(&array, column.kind)
            }
            Cell::Returns(source) => {
                let array = self.returns_column(*source)?;
                to_kind(&array, column.kind)
            }
            Cell::Dim {
                role,
                column: source,
            } => self.gather(canonical[*role], *source),
            Cell::Band {
                role,
                column: source,
            } => self.band(canonical[*role], *source),
        }
    }
}

fn set_bits(bits: &mut [u64], keys: &Int32Array, first_sk: i64, rows: usize) {
    for key in keys.iter().flatten() {
        let row = i64::from(key) - first_sk;
        if (0..rows as i64).contains(&row) {
            bits[row as usize / 64] |= 1 << (row % 64);
        }
    }
}

pub(crate) fn run(ctx: &Context<'_>, chunk: &Chunk) -> Result<Output, Error> {
    let plan = ctx.plan;
    let channel = &plan.channels[chunk.channel];
    let sales = read(
        &plan.tables[channel.sales].name,
        ctx.scale_factor,
        &chunk.range,
    )?;
    let returns = read(
        &plan.tables[channel.returns].name,
        ctx.scale_factor,
        &chunk.range,
    )?;
    for (spec, batch) in [(channel.sales, &sales), (channel.returns, &returns)] {
        if batch.num_columns() != plan.tables[spec].columns.len() {
            return Err(Error::Encode(format!(
                "{} has {} columns, the OBT specification lists {}",
                plan.tables[spec].name,
                batch.num_columns(),
                plan.tables[spec].columns.len()
            )));
        }
    }
    let paired = pair(&sales, &returns, channel.pair)?;
    let mut builder = Builder {
        ctx,
        channel: chunk.channel,
        sales: &sales,
        returns: &returns,
        paired: &paired,
        sales_columns: HashMap::new(),
        returns_columns: HashMap::new(),
        rows: HashMap::new(),
        gathered: HashMap::new(),
        band_rows: HashMap::new(),
        bands: HashMap::new(),
        nulls: HashMap::new(),
    };
    let columns = (0..plan.columns.len())
        .map(|index| builder.column(index))
        .collect::<Result<Vec<_>, _>>()?;

    let coverage = &plan.coverage;
    let (dates, items) = (
        ctx.dims.table(coverage.date_dim),
        ctx.dims.table(coverage.item),
    );
    let mut sold_dates = vec![0u64; dates.rows.div_ceil(64)];
    let mut sold_items = vec![0u64; items.rows.div_ceil(64)];
    set_bits(
        &mut sold_dates,
        columns[coverage.sold_date_fact].as_primitive::<Int32Type>(),
        dates.first_sk,
        dates.rows,
    );
    set_bits(
        &mut sold_items,
        columns[coverage.item_fact].as_primitive::<Int32Type>(),
        items.first_sk,
        items.rows,
    );

    let rows = sales.num_rows();
    let batch = RecordBatch::try_new(ctx.schema.clone(), columns).map_err(encode_error)?;
    let data = if ctx.delimited {
        let mut bytes = Vec::with_capacity(rows * 3_072);
        text::append_rows(&batch, &mut bytes);
        Data::Text(bytes)
    } else {
        Data::Batch(batch)
    };
    Ok(Output {
        channel: chunk.channel,
        rows: rows as u64,
        with_returns: (rows - paired.null_count()) as u64,
        sold_dates,
        items: sold_items,
        data,
    })
}
