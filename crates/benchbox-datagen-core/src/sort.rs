use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use arrow::array::{Array, ArrayRef, BooleanBuilder, Float32Array, Float64Array, make_array};
use arrow::compute::{SortOptions, concat_batches, interleave_record_batch};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, Rows, SortField};

use crate::cluster::{compute_clustering_keys, validate_clustering_spec};
use crate::generate::{self, SlicePlan};
use crate::hive::{compute_partition_array, partition_sort_data_type};
use crate::layout::{
    ClusteringMethod, ClusteringSpec, NullOrder, PartitionKey, SortDirection, SortKey,
};
use crate::spill::{Block, SpillFile, batch_bytes, encode_block};
use crate::{Benchmark, Error, GeneratorOptions, conformed, pipeline};

/// Rows gathered in memory before they are sorted and spilled as one run.
const RUN_BYTES: usize = 128 << 20;
/// Memory shared by the workers that merge key ranges.
const MERGE_BYTES: usize = 192 << 20;
/// Larger tables get up to `MAX_GROWTH` times both limits. A block holds about
/// `run * range / table` bytes, so growing both with the square root of the table size keeps
/// blocks large enough to read efficiently.
const UNSCALED_TABLE_BYTES: f64 = (2u64 << 30) as f64;
const MAX_GROWTH: f64 = 3.0;
const MIN_RANGE_BYTES: usize = 4 << 20;
const MAX_RANGE_BYTES: usize = 32 << 20;
const BLOCK_BYTES: usize = 1 << 20;
const MIN_PIECE_BYTES: usize = 64 << 10;
const LOCAL_PARTS: usize = 128;
const SAMPLES_PER_CUT: usize = 64;
/// Tables up to this size are gathered once and sliced. Released files of small tables were
/// written that way, and nullable columns of a slice encode differently from a separate gather.
const SMALL_TABLE_ROWS: usize = 122_880;
const SMALL_TABLE_BYTES: usize = 64 << 20;
const OUTPUT_BATCH_BYTES: usize = 4 << 20;
const OUTPUT_BATCH_ROWS: usize = 8_192;

fn is_float_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Float32 | DataType::Float64)
}

fn is_nan_array(col: &ArrayRef) -> Result<ArrayRef, Error> {
    let mut builder = BooleanBuilder::with_capacity(col.len());
    match col.data_type() {
        DataType::Float32 => {
            let arr = col
                .as_any()
                .downcast_ref::<Float32Array>()
                .expect("Float32Array");
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(arr.value(i).is_nan());
                }
            }
        }
        DataType::Float64 => {
            let arr = col
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("Float64Array");
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(arr.value(i).is_nan());
                }
            }
        }
        other => {
            return Err(Error::Encode(format!(
                "expected float array for NaN check, got {other}"
            )));
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[derive(Clone, Copy)]
pub(crate) enum Partitions {
    Stream,
    Hive,
    Delta,
    Iceberg,
}

impl Partitions {
    fn data_type(self, schema: &SchemaRef, key: &PartitionKey) -> Result<DataType, Error> {
        match self {
            Self::Hive | Self::Stream => partition_sort_data_type(schema, key),
            Self::Delta | Self::Iceberg => {
                crate::partition::data_type(schema, key, matches!(self, Self::Iceberg))
            }
        }
    }

    pub(crate) fn transform(
        self,
        batch: &RecordBatch,
        key: &PartitionKey,
    ) -> Result<ArrayRef, Error> {
        match self {
            Self::Hive | Self::Stream => {
                compute_partition_array(batch, key, matches!(self, Self::Hive))
            }
            Self::Delta | Self::Iceberg => {
                crate::partition::transform(batch, key, matches!(self, Self::Iceberg))
            }
        }
    }
}

struct SortKeyPlan {
    partitions: Partitions,
    partition_keys: Vec<(PartitionKey, bool)>,
    columns: Vec<(usize, bool)>,
    clustering: Option<(ClusteringMethod, Vec<usize>)>,
    preserve_order: bool,
}

fn build_row_converter(
    table: &str,
    schema: &SchemaRef,
    partition_keys: &[PartitionKey],
    partitions: Partitions,
    sort_keys: &[SortKey],
    clustering: Option<&ClusteringSpec>,
) -> Result<(RowConverter, SortKeyPlan), Error> {
    let mut fields = Vec::with_capacity(partition_keys.len() * 2 + sort_keys.len() * 2 + 2);
    let mut resolved_partitions = Vec::with_capacity(partition_keys.len());
    for part in partition_keys {
        let data_type = partitions.data_type(schema, part)?;
        let is_float = is_float_type(&data_type);
        let asc = SortOptions {
            descending: false,
            nulls_first: false,
        };
        if is_float {
            fields.push(SortField::new_with_options(DataType::Boolean, asc));
        }
        fields.push(SortField::new_with_options(data_type, asc));
        resolved_partitions.push((part.clone(), is_float));
    }
    let mut indices = Vec::with_capacity(sort_keys.len());
    for key in sort_keys {
        let idx = schema.index_of(&key.column).map_err(|e| {
            Error::InvalidLayout(format!("sort column {:?} not in schema: {e}", key.column))
        })?;
        let data_type = schema.field(idx).data_type().clone();
        let nulls_first = key.nulls == NullOrder::First;
        let is_float = is_float_type(&data_type);
        if is_float {
            fields.push(SortField::new_with_options(
                DataType::Boolean,
                SortOptions {
                    descending: false,
                    nulls_first,
                },
            ));
        }
        let options = SortOptions {
            descending: key.direction == SortDirection::Desc,
            nulls_first,
        };
        fields.push(SortField::new_with_options(data_type, options));
        indices.push((idx, is_float));
    }
    let resolved_clustering = match clustering {
        Some(spec) => {
            let col_indices = validate_clustering_spec(table, schema, spec)?;
            let asc = SortOptions {
                descending: false,
                nulls_first: false,
            };
            let key_bytes = (col_indices.len() * 8) as i32;
            fields.push(SortField::new_with_options(DataType::Boolean, asc));
            fields.push(SortField::new_with_options(
                DataType::FixedSizeBinary(key_bytes),
                asc,
            ));
            Some((spec.method, col_indices))
        }
        None => None,
    };
    let preserve_order = fields.is_empty();
    if preserve_order {
        fields.push(SortField::new(DataType::Boolean));
    }
    let converter = RowConverter::new(fields)
        .map_err(|e| Error::Encode(format!("failed to initialize sort key converter: {e}")))?;
    Ok((
        converter,
        SortKeyPlan {
            partition_keys: resolved_partitions,
            partitions,
            columns: indices,
            clustering: resolved_clustering,
            preserve_order,
        },
    ))
}

fn key_columns(batch: &RecordBatch, plan: &SortKeyPlan) -> Result<Vec<ArrayRef>, Error> {
    if plan.preserve_order {
        return Ok(vec![Arc::new(arrow::array::BooleanArray::from(vec![
            false;
            batch
                .num_rows(
                )
        ]))]);
    }
    let mut cols = Vec::with_capacity(plan.partition_keys.len() * 2 + plan.columns.len() * 2 + 2);
    for (part, is_float) in &plan.partition_keys {
        let col = plan.partitions.transform(batch, part)?;
        if *is_float {
            cols.push(is_nan_array(&col)?);
        }
        cols.push(col);
    }
    for &(idx, is_float) in &plan.columns {
        let col = batch.column(idx);
        if is_float {
            cols.push(is_nan_array(col)?);
        }
        cols.push(col.clone());
    }
    if let Some((method, ref cluster_cols)) = plan.clustering {
        let (null_flags, curve_keys) = compute_clustering_keys(batch, method, cluster_cols)?;
        cols.push(null_flags);
        cols.push(curve_keys);
    }
    Ok(cols)
}

fn batch_rows(schema: &SchemaRef) -> usize {
    let bytes_per_row: usize = schema
        .fields()
        .iter()
        .map(|field| match field.data_type() {
            DataType::FixedSizeList(_, width) => *width as usize * size_of::<f32>(),
            DataType::Utf8 => 64,
            _ => 16,
        })
        .sum();
    (OUTPUT_BATCH_BYTES / bytes_per_row.max(1)).clamp(1, OUTPUT_BATCH_ROWS)
}

/// A row by batch number and row number. Batches are numbered in source order.
type Place = (u32, u32);

struct Keyed {
    batch: RecordBatch,
    keys: Rows,
}

impl Keyed {
    fn new(
        batch: RecordBatch,
        converter: &RowConverter,
        plan: &SortKeyPlan,
    ) -> Result<Self, Error> {
        let keys = converter
            .convert_columns(&key_columns(&batch, plan)?)
            .map_err(|e| Error::Encode(format!("failed to encode sort keys: {e}")))?;
        Ok(Self { batch, keys })
    }

    fn key(&self, row: u32) -> &[u8] {
        self.keys.row(row as usize).data()
    }
}

/// Whether release 0.4.9 kept this table in one run, by the sizes it compared.
fn is_small_table(batches: &[Keyed]) -> bool {
    let (rows, bytes) = batches.iter().fold((0, 0), |(rows, bytes), keyed| {
        let batch = &keyed.batch;
        let row_bytes = batch.get_array_memory_size().div_ceil(batch.num_rows());
        (
            rows + batch.num_rows(),
            bytes + row_bytes.max(1) * batch.num_rows(),
        )
    });
    rows <= SMALL_TABLE_ROWS && bytes <= SMALL_TABLE_BYTES
}

fn key_at(batches: &[Keyed], (batch, row): Place) -> &[u8] {
    batches[batch as usize].key(row)
}

fn key_prefix(key: &[u8]) -> u64 {
    let mut prefix = [0; 8];
    let len = key.len().min(8);
    prefix[..len].copy_from_slice(&key[..len]);
    u64::from_be_bytes(prefix)
}

/// Orders `places` by key, then by source position. Comparing the eight bytes after the prefix
/// that every key shares settles most pairs without touching the keys.
fn sort_places(batches: &[Keyed], places: Vec<Place>, presorted_runs: bool) -> Vec<Place> {
    let Some(&first) = places.first() else {
        return places;
    };
    let first = key_at(batches, first);
    let shared = places.iter().fold(first.len(), |shared, &place| {
        let key = key_at(batches, place);
        let shared = shared.min(key.len());
        if key[..shared] == first[..shared] {
            shared
        } else {
            first.iter().zip(key).take_while(|(a, b)| a == b).count()
        }
    });
    let mut entries: Vec<(u64, Place)> = places
        .into_iter()
        .map(|place| (key_prefix(&key_at(batches, place)[shared..]), place))
        .collect();
    let compare = |a: &(u64, Place), b: &(u64, Place)| {
        a.0.cmp(&b.0)
            .then_with(|| key_at(batches, a.1).cmp(key_at(batches, b.1)))
            .then_with(|| a.1.cmp(&b.1))
    };
    if presorted_runs {
        entries.sort_by(compare);
    } else {
        entries.sort_unstable_by(compare);
    }
    entries.into_iter().map(|(_, place)| place).collect()
}

/// Removes null buffers that mark no nulls. The Parquet writer places page boundaries
/// differently when such a buffer is present, so output bytes would otherwise depend on which
/// rows were gathered together.
fn without_empty_null_buffers(batch: RecordBatch) -> Result<RecordBatch, Error> {
    let redundant = |column: &ArrayRef| column.nulls().is_some_and(|n| n.null_count() == 0);
    if !batch.columns().iter().any(redundant) {
        return Ok(batch);
    }
    let columns = batch
        .columns()
        .iter()
        .map(|column| {
            if !redundant(column) {
                return Ok(column.clone());
            }
            let data = column.to_data().into_builder().nulls(None).build()?;
            Ok(make_array(data))
        })
        .collect::<Result<Vec<_>, ArrowError>>()
        .and_then(|columns| RecordBatch::try_new(batch.schema(), columns));
    columns.map_err(|e| Error::Encode(format!("failed to build a sorted batch: {e}")))
}

fn gather(batches: &[&RecordBatch], places: &[Place]) -> Result<RecordBatch, Error> {
    let indices: Vec<(usize, usize)> = places
        .iter()
        .map(|&(batch, row)| (batch as usize, row as usize))
        .collect();
    interleave_record_batch(batches, &indices)
        .map_err(|e| Error::Encode(format!("failed to gather sorted rows: {e}")))
}

/// Gathers `places` into batches that end on multiples of `rows`, counted from the start of the
/// table, so the batches are the same however the table was divided.
fn gather_aligned(
    batches: &[Keyed],
    places: &[Place],
    start: u64,
    rows: usize,
) -> Result<Vec<RecordBatch>, Error> {
    let sources: Vec<&RecordBatch> = batches.iter().map(|keyed| &keyed.batch).collect();
    let head = (rows - (start % rows as u64) as usize).min(places.len());
    let (head, rest) = places.split_at(head);
    std::iter::once(head)
        .chain(rest.chunks(rows))
        .filter(|chunk| !chunk.is_empty())
        .map(|chunk| without_empty_null_buffers(gather(&sources, chunk)?))
        .collect()
}

struct Rebatch {
    schema: SchemaRef,
    rows: usize,
    pending: Vec<RecordBatch>,
    pending_rows: usize,
    emitted: u64,
}

impl Rebatch {
    fn new(schema: SchemaRef) -> Self {
        Self {
            rows: batch_rows(&schema),
            schema,
            pending: Vec::new(),
            pending_rows: 0,
            emitted: 0,
        }
    }

    fn push(
        &mut self,
        batch: RecordBatch,
        sink: &mut impl FnMut(RecordBatch) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.pending_rows += batch.num_rows();
        self.pending.push(batch);
        if self.pending_rows >= self.rows {
            self.flush(sink)?;
        }
        Ok(())
    }

    fn flush(
        &mut self,
        sink: &mut impl FnMut(RecordBatch) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let batch = match self.pending.len() {
            0 => return Ok(()),
            1 => self.pending.remove(0),
            _ => concat_batches(&self.schema, &self.pending)
                .map_err(|e| Error::Encode(format!("failed to concat sorted batches: {e}")))?,
        };
        self.pending.clear();
        self.pending_rows = 0;
        self.emitted += batch.num_rows() as u64;
        sink(batch)
    }
}

/// A place in the key order where a buffer of rows is divided.
struct Cut {
    prefix: u64,
    key: Box<[u8]>,
    place: Place,
    shared: bool,
}

/// Picks up to `count - 1` keys that divide the rows of `batches` into about equal parts.
fn quantiles(batches: &[Keyed], count: usize) -> Vec<(Box<[u8]>, Place)> {
    let rows: usize = batches.iter().map(|keyed| keyed.batch.num_rows()).sum();
    if count < 2 || rows < 2 {
        return Vec::new();
    }
    let step = (rows / (count * SAMPLES_PER_CUT)).max(1);
    let mut sample = Vec::with_capacity(rows / step + 1);
    let mut skip = 0;
    for (index, keyed) in batches.iter().enumerate() {
        let len = keyed.batch.num_rows();
        while skip < len {
            sample.push((index as u32, skip as u32));
            skip += step;
        }
        skip -= len;
    }
    let sample = sort_places(batches, sample, false);
    (1..count)
        .map(|cut| cut * sample.len() / count)
        .filter(|&at| at > 0)
        .map(|at| (key_at(batches, sample[at]).into(), sample[at]))
        .collect()
}

/// Builds sorted cuts and the byte length of the prefix shared by all cuts.
fn build_cuts(mut raw: Vec<(Box<[u8]>, Place, bool)>) -> (Vec<Cut>, usize) {
    raw.sort_unstable_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    let shared = match (raw.first(), raw.last()) {
        (Some(first), Some(last)) => first
            .0
            .iter()
            .zip(last.0.iter())
            .take_while(|(a, b)| a == b)
            .count(),
        _ => 0,
    };
    let cuts = raw
        .into_iter()
        .map(|(key, place, is_shared)| Cut {
            prefix: key_prefix(&key[shared..]),
            key,
            place,
            shared: is_shared,
        })
        .collect();
    (cuts, shared)
}

/// The rows of one batch grouped by part: part `p` is `order[offsets[p]..offsets[p + 1]]`.
struct Routed {
    order: Vec<u32>,
    offsets: Vec<u32>,
}

fn route(keyed: &Keyed, batch: u32, cuts: &[Cut], shared: usize) -> Routed {
    let rows = keyed.batch.num_rows() as u32;
    let mut offsets = vec![0u32; cuts.len() + 2];
    let shared_prefix = cuts.first().map_or(&[][..], |cut| &cut.key[..shared]);
    let parts: Vec<u32> = (0..rows)
        .map(|row| {
            let key = keyed.key(row);
            let part = if cuts.is_empty() {
                0
            } else if shared > 0 {
                match key[..key.len().min(shared)].cmp(shared_prefix) {
                    std::cmp::Ordering::Less => 0,
                    std::cmp::Ordering::Greater => cuts.len(),
                    std::cmp::Ordering::Equal => {
                        let prefix = key_prefix(&key[shared..]);
                        let low = cuts.partition_point(|cut| cut.prefix < prefix);
                        let equal = cuts[low..].partition_point(|cut| cut.prefix == prefix);
                        low + cuts[low..low + equal]
                            .partition_point(|cut| (&*cut.key, cut.place) <= (key, (batch, row)))
                    }
                }
            } else {
                let prefix = key_prefix(key);
                let low = cuts.partition_point(|cut| cut.prefix < prefix);
                let equal = cuts[low..].partition_point(|cut| cut.prefix == prefix);
                low + cuts[low..low + equal]
                    .partition_point(|cut| (&*cut.key, cut.place) <= (key, (batch, row)))
            };
            offsets[part + 1] += 1;
            part as u32
        })
        .collect();
    for part in 1..offsets.len() {
        offsets[part] += offsets[part - 1];
    }
    let mut next = offsets.clone();
    let mut order = vec![0; rows as usize];
    for (row, part) in parts.into_iter().enumerate() {
        let slot = &mut next[part as usize];
        order[*slot as usize] = row as u32;
        *slot += 1;
    }
    Routed { order, offsets }
}

/// Rows in memory, divided into parts that are independent to sort.
struct Divided<'a> {
    batches: &'a [Keyed],
    routed: Vec<Routed>,
    parts: usize,
}

impl<'a> Divided<'a> {
    fn new(
        batches: &'a [Keyed],
        cuts: &[Cut],
        shared: usize,
        context: &Context<'_>,
    ) -> Result<Self, Error> {
        let mut routed = Vec::with_capacity(batches.len());
        context.parallel(
            batches.len(),
            context.workers,
            |index| Ok(route(&batches[index], index as u32, cuts, shared)),
            |batch| {
                routed.push(batch);
                Ok(())
            },
        )?;
        Ok(Self {
            batches,
            routed,
            parts: cuts.len() + 1,
        })
    }

    fn rows(&self, part: usize) -> usize {
        self.routed
            .iter()
            .map(|batch| (batch.offsets[part + 1] - batch.offsets[part]) as usize)
            .sum()
    }

    fn sorted(&self, part: usize) -> Vec<Place> {
        let mut places = Vec::with_capacity(self.rows(part));
        for (index, batch) in self.routed.iter().enumerate() {
            let rows = batch.offsets[part] as usize..batch.offsets[part + 1] as usize;
            places.extend(batch.order[rows].iter().map(|&row| (index as u32, row)));
        }
        sort_places(self.batches, places, false)
    }
}

/// A sorted piece of one run. Blocks of a run follow each other in key order.
struct RunBlock {
    first: Box<[u8]>,
    last: Box<[u8]>,
    group: usize,
    bytes: usize,
    block: Block,
}

/// The place in the global order just before a block: rows are ordered by key, run, then block.
#[derive(Clone, Copy)]
struct Boundary<'a> {
    key: &'a [u8],
    run: usize,
    index: usize,
}

impl Boundary<'_> {
    fn is_after(&self, key: &[u8], run: usize, index: usize) -> bool {
        (key, run, index) < (self.key, self.run, self.index)
    }
}

struct Piece {
    run: usize,
    index: usize,
}

struct Range<'a> {
    start: Option<Boundary<'a>>,
    end: Option<Boundary<'a>>,
    pieces: Vec<Piece>,
    bytes: usize,
}

/// Divides the runs into key ranges of about `range_bytes`. A range starts where all runs were
/// cut at the same key when it can, because then no block is needed by two ranges.
fn plan_ranges(runs: &[Vec<RunBlock>], range_bytes: usize) -> Vec<Range<'_>> {
    let mut starts: Vec<(Boundary<'_>, &RunBlock)> = runs
        .iter()
        .enumerate()
        .flat_map(|(run, blocks)| {
            blocks.iter().enumerate().map(move |(index, block)| {
                let key = &*block.first;
                (Boundary { key, run, index }, block)
            })
        })
        .collect();
    starts.sort_unstable_by_key(|(start, _)| (start.key, start.run, start.index));
    let mut boundaries = Vec::new();
    let (mut bytes, mut group) = (0, 0);
    for (start, block) in starts {
        if (bytes >= range_bytes / 2 && block.group != group) || bytes >= range_bytes * 3 / 2 {
            boundaries.push(start);
            bytes = 0;
        }
        bytes += block.bytes;
        group = block.group;
    }
    let mut next = vec![0; runs.len()];
    (0..=boundaries.len())
        .map(|range| {
            let start = range.checked_sub(1).map(|previous| boundaries[previous]);
            let end = boundaries.get(range).copied();
            let mut pieces = Vec::new();
            let mut bytes = 0;
            for (run, blocks) in runs.iter().enumerate() {
                let from = next[run];
                let to = end.map_or(blocks.len(), |end| {
                    from + blocks[from..]
                        .iter()
                        .enumerate()
                        .take_while(|(at, block)| end.is_after(&block.first, run, from + at))
                        .count()
                });
                next[run] = to;
                let from = match (start, from.checked_sub(1)) {
                    (Some(start), Some(before))
                        if !start.is_after(&blocks[before].last, run, before) =>
                    {
                        before
                    }
                    _ => from,
                };
                for (index, block) in blocks.iter().enumerate().take(to).skip(from) {
                    pieces.push(Piece { run, index });
                    bytes += block.bytes;
                }
            }
            Range {
                start,
                end,
                pieces,
                bytes,
            }
        })
        .collect()
}

/// Hands each range its first row number as soon as the ranges before it know their row counts.
struct Tickets<'a> {
    state: Mutex<TicketState>,
    changed: Condvar,
    cancel: &'a AtomicBool,
}

#[derive(Default)]
struct TicketState {
    next: usize,
    rows: u64,
    closed: bool,
}

impl Tickets<'_> {
    /// Returns `None` once an earlier range has failed, because then nothing after it is used.
    fn take(&self, range: usize, rows: usize) -> Option<u64> {
        let mut state = self.lock();
        while state.next != range {
            if state.closed || self.cancel.load(Ordering::Relaxed) {
                return None;
            }
            state = self
                .changed
                .wait_timeout(state, pipeline::CANCEL_POLL)
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .0;
        }
        let start = state.rows;
        state.next += 1;
        state.rows += rows as u64;
        self.changed.notify_all();
        Some(start)
    }

    fn lock(&self) -> MutexGuard<'_, TicketState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Admits merge ranges in strict range order while keeping active merge memory within `limit`.
struct MergeBudget<'a> {
    state: Mutex<MergeBudgetState>,
    changed: Condvar,
    limit: usize,
    cancel: &'a AtomicBool,
}

#[derive(Default)]
struct MergeBudgetState {
    next_admit: usize,
    used: usize,
    closed: bool,
}

struct MergePermit<'a, 'b> {
    budget: &'a MergeBudget<'b>,
    bytes: usize,
}

impl Drop for MergePermit<'_, '_> {
    fn drop(&mut self) {
        let mut state = self.budget.lock();
        state.used = state.used.saturating_sub(self.bytes);
        self.budget.changed.notify_all();
    }
}

impl<'a> MergeBudget<'a> {
    fn acquire(&self, range: usize, bytes: usize) -> Option<MergePermit<'_, 'a>> {
        let mut state = self.lock();
        while state.next_admit != range || (state.used > 0 && state.used + bytes > self.limit) {
            if state.closed || self.cancel.load(Ordering::Relaxed) {
                return None;
            }
            state = self
                .changed
                .wait_timeout(state, pipeline::CANCEL_POLL)
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .0;
        }
        state.next_admit += 1;
        state.used += bytes;
        self.changed.notify_all();
        Some(MergePermit {
            budget: self,
            bytes,
        })
    }

    fn close(&self) {
        self.lock().closed = true;
        self.changed.notify_all();
    }

    fn lock(&self) -> MutexGuard<'_, MergeBudgetState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

struct CloseUnlessDone<'a, 'b> {
    tickets: &'a Tickets<'b>,
    budget: &'a MergeBudget<'b>,
    done: bool,
}

impl Drop for CloseUnlessDone<'_, '_> {
    fn drop(&mut self) {
        if !self.done {
            self.tickets.lock().closed = true;
            self.tickets.changed.notify_all();
            self.budget.close();
        }
    }
}

struct Runs {
    limits: Limits,
    spill: SpillFile,
    blocks: Vec<Vec<RunBlock>>,
    shared_cuts: Vec<Box<[u8]>>,
}

struct Context<'a> {
    schema: SchemaRef,
    converter: RowConverter,
    plan: SortKeyPlan,
    limits: Limits,
    workers: usize,
    cancel: &'a AtomicBool,
}

impl Context<'_> {
    fn parallel<T: Send>(
        &self,
        jobs: usize,
        workers: usize,
        produce: impl Fn(usize) -> Result<T, Error> + Sync,
        consume: impl FnMut(T) -> Result<(), Error>,
    ) -> Result<(), Error> {
        pipeline::ordered(
            jobs as u64,
            workers,
            workers,
            self.cancel,
            Error::worker_failure,
            |job| produce(job as usize),
            consume,
        )
    }

    /// Sorts `batches` and appends them to the spill file as one run.
    fn spill_run(&self, batches: &[Keyed], bytes: usize, runs: &mut Runs) -> Result<(), Error> {
        let local = quantiles(batches, LOCAL_PARTS);
        let (shared_lo, active_shared) = if runs.shared_cuts.is_empty() {
            (0, &[][..])
        } else {
            let mut bounds: Option<(&[u8], &[u8])> = None;
            for keyed in batches {
                for row in 0..keyed.batch.num_rows() as u32 {
                    let key = keyed.key(row);
                    bounds = Some(match bounds {
                        None => (key, key),
                        Some((min, max)) => (min.min(key), max.max(key)),
                    });
                }
            }
            match bounds {
                None => (0, &[][..]),
                Some((min_key, max_key)) => {
                    let lo = runs.shared_cuts.partition_point(|k| &**k <= min_key);
                    let hi = runs.shared_cuts.partition_point(|k| &**k <= max_key);
                    (lo, &runs.shared_cuts[lo..hi])
                }
            }
        };
        let raw_cuts: Vec<(Box<[u8]>, Place, bool)> = local
            .into_iter()
            .map(|(key, place)| (key, place, false))
            .chain(active_shared.iter().map(|key| (key.clone(), (0, 0), true)))
            .collect();
        let (cuts, shared) = build_cuts(raw_cuts);
        let divided = Divided::new(batches, &cuts, shared, self)?;
        let rows: usize = batches.iter().map(|keyed| keyed.batch.num_rows()).sum();
        let row_bytes = bytes.div_ceil(rows).max(1);
        let block_rows = (runs.limits.block_bytes / row_bytes).max(1);
        let sources: Vec<&RecordBatch> = batches.iter().map(|keyed| &keyed.batch).collect();
        let groups: Vec<usize> = std::iter::once(shared_lo)
            .chain(cuts.iter().scan(shared_lo, |group, cut| {
                *group += usize::from(cut.shared);
                Some(*group)
            }))
            .collect();
        let mut blocks = Vec::with_capacity(divided.parts);
        self.parallel(
            divided.parts,
            self.workers,
            |part| {
                divided
                    .sorted(part)
                    .chunks(block_rows)
                    .map(|chunk| {
                        let encoded = encode_block(&gather(&sources, chunk)?)?;
                        let first = key_at(batches, chunk[0]).into();
                        let last = key_at(batches, chunk[chunk.len() - 1]).into();
                        Ok((encoded, chunk.len(), first, last, groups[part]))
                    })
                    .collect::<Result<Vec<_>, Error>>()
            },
            |encoded| {
                for (encoded, rows, first, last, group) in encoded {
                    blocks.push(RunBlock {
                        first,
                        last,
                        group,
                        bytes: rows * row_bytes,
                        block: runs.spill.append(&encoded, rows)?,
                    });
                }
                Ok(())
            },
        )?;
        runs.blocks.push(blocks);
        Ok(())
    }

    fn sort_in_memory(
        &self,
        batches: &[Keyed],
        bytes: usize,
        mut emit: impl FnMut(RecordBatch) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let output_rows = batch_rows(&self.schema);
        let rows: usize = batches.iter().map(|keyed| keyed.batch.num_rows()).sum();
        if is_small_table(batches) {
            let divided = Divided::new(batches, &[], 0, self)?;
            let sources: Vec<&RecordBatch> = batches.iter().map(|keyed| &keyed.batch).collect();
            let sorted = gather(&sources, &divided.sorted(0))?;
            return (0..rows).step_by(output_rows).try_for_each(|start| {
                if self.cancel.load(Ordering::Relaxed) {
                    return Err(Error::Cancelled);
                }
                emit(sorted.slice(start, output_rows.min(rows - start)))
            });
        }
        let parts = bytes.div_ceil(self.limits.range_bytes).max(
            (bytes / self.limits.block_bytes)
                .min(self.workers * 4)
                .max(1),
        );
        let raw_cuts: Vec<(Box<[u8]>, Place, bool)> = quantiles(batches, parts)
            .into_iter()
            .map(|(key, place)| (key, place, false))
            .collect();
        let (cuts, shared) = build_cuts(raw_cuts);
        let divided = Divided::new(batches, &cuts, shared, self)?;
        let mut rows = 0;
        let starts: Vec<u64> = (0..divided.parts)
            .map(|part| {
                let start = rows;
                rows += divided.rows(part) as u64;
                start
            })
            .collect();
        self.parallel(
            divided.parts,
            self.workers,
            |part| gather_aligned(batches, &divided.sorted(part), starts[part], output_rows),
            |sorted| sorted.into_iter().try_for_each(&mut emit),
        )
    }

    fn merge_range(
        &self,
        runs: &Runs,
        range: &Range<'_>,
        number: usize,
        tickets: &Tickets<'_>,
        budget: &MergeBudget<'_>,
        output_rows: usize,
    ) -> Result<Vec<RecordBatch>, Error> {
        let mut guard = CloseUnlessDone {
            tickets,
            budget,
            done: false,
        };
        let Some(_permit) = budget.acquire(number, range.bytes.saturating_mul(3)) else {
            guard.done = true;
            return Ok(Vec::new());
        };
        let mut batches = Vec::with_capacity(range.pieces.len());
        let mut places = Vec::new();
        for (batch, piece) in range.pieces.iter().enumerate() {
            if self.cancel.load(Ordering::Relaxed) {
                return Err(Error::Cancelled);
            }
            let rows = runs.spill.read(runs.blocks[piece.run][piece.index].block)?;
            let keyed = Keyed::new(rows, &self.converter, &self.plan)?;
            let rows = keyed.batch.num_rows();
            let before = |boundary: Option<Boundary<'_>>, otherwise: usize| {
                boundary.map_or(otherwise, |boundary| {
                    partition_point(rows, |row| {
                        boundary.is_after(keyed.key(row as u32), piece.run, piece.index)
                    })
                })
            };
            let kept = before(range.start, 0)..before(range.end, rows);
            places.extend(kept.map(|row| (batch as u32, row as u32)));
            batches.push(keyed);
        }
        let places = sort_places(&batches, places, true);
        let start = tickets.take(number, places.len());
        guard.done = true;
        let Some(start) = start else {
            return Ok(Vec::new());
        };
        gather_aligned(&batches, &places, start, output_rows)
    }

    fn merge_runs(
        &self,
        runs: &Runs,
        mut emit: impl FnMut(RecordBatch) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let ranges = plan_ranges(&runs.blocks, runs.limits.range_bytes);
        let tickets = Tickets {
            state: Mutex::default(),
            changed: Condvar::new(),
            cancel: self.cancel,
        };
        let budget = MergeBudget {
            state: Mutex::default(),
            changed: Condvar::new(),
            limit: runs.limits.merge_bytes,
            cancel: self.cancel,
        };
        let output_rows = batch_rows(&self.schema);
        self.parallel(
            ranges.len(),
            self.workers,
            |number| {
                self.merge_range(
                    runs,
                    &ranges[number],
                    number,
                    &tickets,
                    &budget,
                    output_rows,
                )
            },
            |sorted| sorted.into_iter().try_for_each(&mut emit),
        )
    }
}

fn partition_point(rows: usize, before: impl Fn(usize) -> bool) -> usize {
    let (mut low, mut high) = (0, rows);
    while low < high {
        let middle = low + (high - low) / 2;
        if before(middle) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low
}

#[derive(Clone, Copy)]
pub(crate) struct SortConfig<'a> {
    pub(crate) benchmark: Benchmark,
    pub(crate) table: &'static str,
    pub(crate) scale_factor: f64,
    pub(crate) options: &'a GeneratorOptions,
    pub(crate) slices: &'a SlicePlan,
    pub(crate) partition_keys: &'a [PartitionKey],
    pub(crate) partitions: Partitions,
    pub(crate) sort_keys: &'a [SortKey],
    pub(crate) clustering: Option<&'a ClusteringSpec>,
    pub(crate) spill_parent: &'a Path,
    pub(crate) workers: usize,
    pub(crate) window: usize,
    pub(crate) sort_workers: usize,
    pub(crate) cancel: &'a AtomicBool,
}

#[derive(Clone, Copy)]
struct Limits {
    run_bytes: usize,
    merge_bytes: usize,
    range_bytes: usize,
    block_bytes: usize,
    /// Runs are not cut into parts smaller than this.
    piece_bytes: usize,
}

impl Limits {
    fn for_workers(workers: usize) -> Self {
        Self {
            run_bytes: RUN_BYTES,
            merge_bytes: MERGE_BYTES,
            range_bytes: Self::range_bytes(MERGE_BYTES, workers),
            block_bytes: BLOCK_BYTES,
            piece_bytes: MIN_PIECE_BYTES,
        }
    }

    /// A range is held twice while it is gathered and once more while it waits its turn.
    fn range_bytes(merge_bytes: usize, workers: usize) -> usize {
        (merge_bytes / (3 * workers)).clamp(MIN_RANGE_BYTES, MAX_RANGE_BYTES)
    }

    fn grown_for(self, table_bytes: f64, workers: usize) -> Self {
        let growth = (table_bytes / UNSCALED_TABLE_BYTES)
            .sqrt()
            .clamp(1.0, MAX_GROWTH);
        if growth == 1.0 {
            return self;
        }
        let merge_bytes = (self.merge_bytes as f64 * growth) as usize;
        Self {
            run_bytes: (self.run_bytes as f64 * growth) as usize,
            merge_bytes,
            range_bytes: Self::range_bytes(merge_bytes, workers),
            ..self
        }
    }
}

/// Sends the rows of a table to `sink` in key order, ties in source order, with the total row
/// count. The batches do not depend on the worker count or on the memory limits.
pub(crate) fn sort_table_into<F>(config: &SortConfig<'_>, sink: F) -> Result<u64, Error>
where
    F: FnMut(u64, RecordBatch) -> Result<(), Error>,
{
    sort_table_with_limits(config, Limits::for_workers(config.sort_workers), sink)
}

fn sort_table_with_limits<F>(
    config: &SortConfig<'_>,
    limits: Limits,
    mut sink: F,
) -> Result<u64, Error>
where
    F: FnMut(u64, RecordBatch) -> Result<(), Error>,
{
    let schema = generate::schema(config.benchmark, config.table, config.options);
    let (converter, plan) = build_row_converter(
        config.table,
        &schema,
        config.partition_keys,
        config.partitions,
        config.sort_keys,
        config.clustering,
    )?;
    let context = Context {
        schema: schema.clone(),
        converter,
        plan,
        limits,
        workers: config.sort_workers,
        cancel: config.cancel,
    };

    let mut runs: Option<Runs> = None;
    let mut buffer: Vec<Keyed> = Vec::new();
    let mut buffered_bytes = 0;
    let mut total_rows = 0u64;
    let jobs = config.slices.count();
    pipeline::ordered(
        jobs,
        config.workers,
        config.window,
        config.cancel,
        Error::worker_failure,
        |job| {
            let batches = conformed(
                config.benchmark,
                config.table,
                config.scale_factor,
                config.options,
                &config.slices.at(job),
            )
            .map(|batch| {
                let batch = batch.map_err(|e| {
                    Error::Encode(format!("failed to generate batches for sort: {e}"))
                })?;
                let bytes = batch_bytes(&batch)?;
                let keyed = Keyed::new(batch, &context.converter, &context.plan)?;
                let bytes = bytes + keyed.keys.size();
                Ok((keyed, bytes))
            })
            .collect::<Result<Vec<_>, Error>>()?;
            Ok((job, batches))
        },
        |(job, batches)| {
            for (keyed, bytes) in batches {
                if keyed.batch.num_rows() == 0 {
                    continue;
                }
                total_rows += keyed.batch.num_rows() as u64;
                buffered_bytes += bytes;
                buffer.push(keyed);
                let run_bytes = runs.as_ref().map_or(&limits, |runs| &runs.limits).run_bytes;
                if buffered_bytes < run_bytes {
                    continue;
                }
                let runs = match &mut runs {
                    Some(runs) => runs,
                    None => {
                        let table_bytes = buffered_bytes as f64 * jobs as f64 / (job + 1) as f64;
                        let limits = limits.grown_for(table_bytes, config.sort_workers);
                        let parts = (table_bytes as usize / limits.range_bytes)
                            .min(limits.run_bytes / limits.piece_bytes);
                        let mut shared_cuts: Vec<Box<[u8]>> = quantiles(&buffer, parts)
                            .into_iter()
                            .map(|(key, _)| key)
                            .collect();
                        shared_cuts.dedup();
                        runs.insert(Runs {
                            limits,
                            spill: SpillFile::create(
                                config.spill_parent,
                                config.table,
                                schema.clone(),
                            )?,
                            blocks: Vec::new(),
                            shared_cuts,
                        })
                    }
                };
                context.spill_run(&buffer, buffered_bytes, runs)?;
                buffer.clear();
                buffered_bytes = 0;
            }
            Ok(())
        },
    )?;

    let mut output = Rebatch::new(schema);
    let mut sink = |batch| sink(total_rows, batch);
    match &mut runs {
        None if buffer.is_empty() => {}
        None => context.sort_in_memory(&buffer, buffered_bytes, |batch| {
            output.push(batch, &mut sink)
        })?,
        Some(runs) => {
            if !buffer.is_empty() {
                context.spill_run(&buffer, buffered_bytes, runs)?;
            }
            drop(buffer);
            context.merge_runs(runs, |batch| output.push(batch, &mut sink))?;
        }
    }
    output.flush(&mut sink)?;
    if output.emitted != total_rows {
        return Err(Error::Encode(format!(
            "incomplete external sort: expected {total_rows} rows, emitted {}",
            output.emitted
        )));
    }
    Ok(total_rows)
}

#[cfg(test)]
mod tests {
    use std::cmp::Reverse;
    use std::fs;

    use arrow::array::{Date32Array, Int64Array};

    use super::*;

    /// Small enough that every test table spills many runs and merges many ranges.
    const TINY: Limits = Limits {
        run_bytes: 64 << 10,
        merge_bytes: 1 << 20,
        range_bytes: 16 << 10,
        block_bytes: 4 << 10,
        piece_bytes: 1 << 10,
    };

    fn sorted<'a>(
        benchmark: Benchmark,
        table: &'static str,
        slices: &'a SlicePlan,
        spill_parent: &'a Path,
        cancel: &'a AtomicBool,
    ) -> SortConfig<'a> {
        SortConfig {
            benchmark,
            table,
            scale_factor: 0.01,
            options: &GeneratorOptions::Default,
            slices,
            partition_keys: &[],
            partitions: Partitions::Stream,
            sort_keys: &[],
            clustering: None,
            spill_parent,
            workers: 2,
            window: 4,
            sort_workers: 2,
            cancel,
        }
    }

    fn collect(config: &SortConfig<'_>, limits: Limits) -> Vec<RecordBatch> {
        let mut batches = Vec::new();
        sort_table_with_limits(config, limits, |_, batch| {
            batches.push(batch);
            Ok(())
        })
        .unwrap();
        batches
    }

    #[test]
    fn float_nan_follows_finite_values_and_precedes_nulls_in_both_directions() {
        use arrow::array::{Float64Array, Int64Array};
        use arrow::datatypes::{Field, Schema};

        let schema = Arc::new(Schema::new(vec![
            Field::new("val", DataType::Float64, true),
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(vec![
                    Some(f64::NAN),
                    None,
                    Some(-1.5),
                    Some(f64::INFINITY),
                    Some(2.0),
                    Some(f64::NEG_INFINITY),
                    Some(f64::NAN),
                ])),
                Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4, 5, 6])),
            ],
        )
        .unwrap();

        for (direction, expected_ids) in [
            (SortDirection::Asc, vec![5, 2, 4, 3, 0, 6, 1]),
            (SortDirection::Desc, vec![3, 4, 2, 5, 0, 6, 1]),
        ] {
            let keys = [SortKey {
                column: "val".to_owned(),
                direction,
                nulls: NullOrder::Last,
            }];
            let (converter, key_indices) =
                build_row_converter("t", &schema, &[], Partitions::Stream, &keys, None).unwrap();
            let keyed = [Keyed::new(batch.clone(), &converter, &key_indices).unwrap()];
            let places = sort_places(&keyed, (0..7).map(|row| (0, row)).collect(), false);
            let sorted = gather(&[&batch], &places).unwrap();
            let ids = sorted
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec();
            assert_eq!(ids, expected_ids, "direction={direction:?}");
        }
    }

    #[test]
    fn huge_synthetic_plan_resolves_distant_slices_without_enumerating_them() {
        let benchmark = "coffeeshop".parse().unwrap();
        let plan = generate::plan(
            benchmark,
            "order_lines",
            1e9,
            None,
            42,
            &GeneratorOptions::Default,
        );
        let last = plan.count() - 1;
        assert!(last > u64::from(u32::MAX));
        let generate::Slice::Synthetic {
            table,
            rows,
            header,
        } = plan.at(last)
        else {
            unreachable!()
        };
        assert_eq!(rows.end, table.rows());
        assert_eq!(rows.start, last * table.block_rows());
        assert!(!rows.is_empty() && !header);
    }

    #[test]
    fn external_merge_sort_spills_merges_and_cleans_up() {
        let dir = tempfile::tempdir().unwrap();
        let cancel = AtomicBool::new(false);
        let slices = generate::plan(
            Benchmark::Tpch,
            "orders",
            0.01,
            None,
            0,
            &GeneratorOptions::Default,
        );
        let sort_keys = vec![SortKey {
            column: "o_orderdate".to_owned(),
            direction: SortDirection::Desc,
            nulls: NullOrder::Last,
        }];
        let config = SortConfig {
            benchmark: Benchmark::Tpch,
            table: "orders",
            scale_factor: 0.01,
            options: &GeneratorOptions::Default,
            slices: &slices,
            partition_keys: &[],
            partitions: Partitions::Stream,
            sort_keys: &sort_keys,
            clustering: None,
            spill_parent: dir.path(),
            workers: 2,
            window: 4,
            sort_workers: 2,
            cancel: &cancel,
        };

        let mut collected = Vec::new();
        let total = sort_table_with_limits(&config, TINY, |_total, batch| {
            collected.push(batch);
            Ok(())
        })
        .unwrap();
        assert_eq!(total, 15_000);
        let rows = |batch: &RecordBatch| {
            let dates = batch.column_by_name("o_orderdate").unwrap();
            let keys = batch.column_by_name("o_orderkey").unwrap();
            let dates = dates.as_any().downcast_ref::<Date32Array>().unwrap();
            let keys = keys.as_any().downcast_ref::<Int64Array>().unwrap();
            let rows = dates.values().iter().zip(keys.values());
            rows.map(|(&date, &key)| (Reverse(date), key))
                .collect::<Vec<_>>()
        };
        let order: Vec<_> = collected.iter().flat_map(rows).collect();
        assert!(order.is_sorted(), "ties must keep the source order");
        for (sort_workers, limits) in [
            (1, TINY),
            (7, TINY),
            (
                3,
                Limits {
                    run_bytes: 300 << 10,
                    range_bytes: 1 << 10,
                    ..TINY
                },
            ),
            (1, Limits::for_workers(1)),
            (5, Limits::for_workers(5)),
        ] {
            let config = SortConfig {
                sort_workers,
                ..config
            };
            let mut batches = Vec::new();
            sort_table_with_limits(&config, limits, |_, batch| {
                batches.push(batch);
                Ok(())
            })
            .unwrap();
            assert!(batches == collected, "workers={sort_workers}");
        }
        let failed = sort_table_with_limits(&config, TINY, |_, _| {
            Err(Error::Write("sink failed".into()))
        });
        assert_eq!(failed, Err(Error::Write("sink failed".into())));

        let leftover: Vec<_> = fs::read_dir(dir.path()).unwrap().collect();
        assert!(leftover.is_empty(), "spill directory was not cleaned up");
    }

    #[test]
    fn merge_bounds_wide_vector_batches_without_losing_rows() {
        let dir = tempfile::tempdir().unwrap();
        let benchmark = "vector_search".parse::<Benchmark>().unwrap();
        let dimensions = 131_072;
        let options = GeneratorOptions::VectorSearch(crate::VectorSearchOptions { dimensions });
        let slices = generate::plan(benchmark, "vectors", 0.02, None, 42, &options);
        let config = SortConfig {
            benchmark,
            table: "vectors",
            scale_factor: 0.02,
            options: &options,
            slices: &slices,
            partition_keys: &[],
            partitions: Partitions::Stream,
            sort_keys: &[SortKey::new("id")],
            clustering: None,
            spill_parent: dir.path(),
            workers: 1,
            window: 1,
            sort_workers: 1,
            cancel: &AtomicBool::new(false),
        };
        let mut ids = Vec::new();
        let total = sort_table_with_limits(&config, TINY, |_, batch| {
            assert!(batch.num_rows() * dimensions * size_of::<f32>() <= OUTPUT_BATCH_BYTES);
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap();
            ids.extend_from_slice(column.values());
            Ok(())
        })
        .unwrap();
        let expected = crate::vector_search_vectors(0.02, dimensions).unwrap();
        assert_eq!(total, expected);
        assert_eq!(ids.len() as u64, expected);
        assert!(ids.windows(2).all(|pair| pair[1] == pair[0] + 1));
    }

    #[test]
    fn repeated_and_clustered_keys_spill_in_stable_order() {
        let dir = tempfile::tempdir().unwrap();
        let cancel = AtomicBool::new(false);
        let slices = generate::plan(
            Benchmark::Tpch,
            "orders",
            0.01,
            None,
            0,
            &GeneratorOptions::Default,
        );
        let base = sorted(Benchmark::Tpch, "orders", &slices, dir.path(), &cancel);
        let source = concat_batches(
            &generate::schema(Benchmark::Tpch, "orders", &GeneratorOptions::Default),
            &collect(&base, Limits::for_workers(1)),
        )
        .unwrap();
        let columns = |names: [&str; 2]| names.map(str::to_owned).to_vec();
        let hilbert = ClusteringSpec {
            method: ClusteringMethod::Hilbert,
            columns: columns(["o_orderdate", "o_custkey"]),
        };
        let z_order = ClusteringSpec {
            method: ClusteringMethod::ZOrder,
            columns: columns(["o_shippriority", "o_orderdate"]),
        };
        for (sort_keys, clustering) in [
            (vec![SortKey::new("o_shippriority")], None),
            (vec![SortKey::new("o_orderstatus")], None),
            (vec![], Some(&hilbert)),
            (vec![], Some(&z_order)),
        ] {
            let config = SortConfig {
                sort_keys: &sort_keys,
                clustering,
                ..base
            };
            let (converter, plan) = build_row_converter(
                "orders",
                &source.schema(),
                &[],
                Partitions::Stream,
                &sort_keys,
                clustering,
            )
            .unwrap();
            let keyed = Keyed::new(source.clone(), &converter, &plan).unwrap();
            let mut order: Vec<u32> = (0..source.num_rows() as u32).collect();
            order.sort_by(|&a, &b| keyed.key(a).cmp(keyed.key(b)));
            let places: Vec<Place> = order.into_iter().map(|row| (0, row)).collect();
            let expected = gather(&[&source], &places).unwrap();
            for sort_workers in [1, 5] {
                let config = SortConfig {
                    sort_workers,
                    ..config
                };
                let actual = concat_batches(&source.schema(), &collect(&config, TINY)).unwrap();
                assert!(actual == expected, "{sort_keys:?} {clustering:?}");
            }
        }
    }

    #[test]
    fn nullable_columns_encode_to_the_same_bytes_under_any_limits() {
        use benchbox_datagen_writers::{Compression, EncoderThreads, ParallelParquetWriter};

        let dir = tempfile::tempdir().unwrap();
        let cancel = AtomicBool::new(false);
        let slices = generate::plan(
            Benchmark::Tpcds,
            "store_sales",
            0.01,
            None,
            0,
            &GeneratorOptions::Default,
        );
        let sort_keys = [SortKey::new("ss_sold_date_sk")];
        let config = SortConfig {
            sort_keys: &sort_keys,
            ..sorted(
                Benchmark::Tpcds,
                "store_sales",
                &slices,
                dir.path(),
                &cancel,
            )
        };
        let bytes = |limits| {
            let batches = collect(&config, limits);
            let mut writer = ParallelParquetWriter::new(
                Vec::new(),
                batches[0].schema(),
                Compression::Snappy,
                &[],
                None,
                None,
                EncoderThreads::new(2).unwrap(),
            )
            .unwrap();
            for batch in &batches {
                writer.write(batch).unwrap();
            }
            writer.finish_counted().unwrap().0
        };
        let expected = bytes(TINY);
        for range_bytes in [256 << 10, 3 << 20, 64 << 20] {
            let limits = Limits {
                run_bytes: 1 << 20,
                merge_bytes: 256 << 20,
                range_bytes,
                ..TINY
            };
            assert!(bytes(limits) == expected, "range_bytes={range_bytes}");
        }
    }

    #[test]
    fn a_damaged_spill_file_stops_the_merge_with_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let cancel = AtomicBool::new(false);
        let slices = generate::plan(
            Benchmark::Tpch,
            "orders",
            0.01,
            None,
            0,
            &GeneratorOptions::Default,
        );
        let sort_keys = [SortKey::new("o_orderdate")];
        let config = SortConfig {
            sort_keys: &sort_keys,
            sort_workers: 4,
            ..sorted(Benchmark::Tpch, "orders", &slices, dir.path(), &cancel)
        };
        let mut emitted = 0;
        let result = sort_table_with_limits(&config, TINY, |_, batch| {
            if emitted == 0 {
                let scratch = fs::read_dir(dir.path()).unwrap().next().unwrap().unwrap();
                let file = fs::read_dir(scratch.path())
                    .unwrap()
                    .next()
                    .unwrap()
                    .unwrap();
                let file = fs::File::options().write(true).open(file.path()).unwrap();
                file.set_len(0).unwrap();
            }
            emitted += batch.num_rows();
            Ok(())
        });
        assert!(matches!(result, Err(Error::Write(_))), "{result:?}");
        assert!(emitted < 15_000);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);

        let config = SortConfig {
            spill_parent: &dir.path().join("missing"),
            ..config
        };
        let result = sort_table_with_limits(&config, TINY, |_, _| Ok(()));
        assert!(matches!(result, Err(Error::Write(_))), "{result:?}");
    }

    #[test]
    fn a_failed_range_releases_the_ranges_that_wait_for_it() {
        let cancel = AtomicBool::new(false);
        let tickets = Tickets {
            state: Mutex::default(),
            changed: Condvar::new(),
            cancel: &cancel,
        };
        let budget = MergeBudget {
            state: Mutex::default(),
            changed: Condvar::new(),
            limit: 100,
            cancel: &cancel,
        };
        assert_eq!(tickets.take(0, 5), Some(0));
        let permit = budget.acquire(0, 100).unwrap();
        std::thread::scope(|scope| {
            let waiting_ticket = scope.spawn(|| tickets.take(2, 1));
            let waiting_budget = scope.spawn(|| budget.acquire(1, 50).is_some());
            drop(CloseUnlessDone {
                tickets: &tickets,
                budget: &budget,
                done: false,
            });
            assert_eq!(waiting_ticket.join().unwrap(), None);
            assert!(!waiting_budget.join().unwrap());
        });
        drop(permit);
    }

    #[test]
    fn merge_budget_admits_in_order_and_allows_an_oversized_range() {
        let cancel = AtomicBool::new(false);
        let budget = MergeBudget {
            state: Mutex::default(),
            changed: Condvar::new(),
            limit: 100,
            cancel: &cancel,
        };
        let p0 = budget.acquire(0, 40).unwrap();
        let p1 = budget.acquire(1, 60).unwrap();
        assert_eq!(budget.lock().used, 100);
        drop(p0);
        drop(p1);
        let oversized = budget.acquire(2, 500).unwrap();
        assert_eq!(budget.lock().used, 500);
        drop(oversized);
        assert_eq!(budget.lock().used, 0);
    }

    #[test]
    fn cancellation_cleans_up_spill_directory() {
        let dir = tempfile::tempdir().unwrap();
        let cancel = AtomicBool::new(false);
        let slices = generate::plan(
            Benchmark::Tpch,
            "orders",
            0.01,
            None,
            0,
            &GeneratorOptions::Default,
        );
        let sort_keys = vec![SortKey::new("o_orderdate")];
        let config = SortConfig {
            benchmark: Benchmark::Tpch,
            table: "orders",
            scale_factor: 0.01,
            options: &GeneratorOptions::Default,
            slices: &slices,
            partition_keys: &[],
            partitions: Partitions::Stream,
            sort_keys: &sort_keys,
            clustering: None,
            spill_parent: dir.path(),
            workers: 1,
            window: 2,
            sort_workers: 2,
            cancel: &cancel,
        };

        let err = sort_table_with_limits(&config, TINY, |_total, _batch| {
            cancel.store(true, Ordering::Relaxed);
            Ok(())
        })
        .unwrap_err();
        assert_eq!(err, Error::Cancelled);

        let leftover: Vec<_> = fs::read_dir(dir.path()).unwrap().collect();
        assert!(
            leftover.is_empty(),
            "spill directory leaked after cancellation"
        );
    }
}
