use std::cmp::{Ordering as CmpOrdering, Reverse};
use std::collections::BinaryHeap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::array::{Array, ArrayRef, BooleanBuilder, Float32Array, Float64Array, UInt32Array};
use arrow::compute::{SortOptions, concat_batches, take};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::ipc::reader::FileReader;
use arrow::ipc::writer::FileWriter;
use arrow::record_batch::RecordBatch;
use arrow::row::{OwnedRow, RowConverter, Rows, SortField};

use crate::cluster::{compute_clustering_keys, validate_clustering_spec};
use crate::generate::{self, SlicePlan};
use crate::hive::{compute_partition_array, partition_sort_data_type};
use crate::layout::{
    ClusteringMethod, ClusteringSpec, NullOrder, PartitionKey, SortDirection, SortKey,
};
use crate::{Benchmark, Error, GeneratorOptions, conformed, pipeline};

const DEFAULT_RUN_ROW_LIMIT: usize = 122_880;
const DEFAULT_RUN_BYTE_LIMIT: usize = 64 * 1024 * 1024;
const MERGE_FAN_IN: usize = 16;
const OUTPUT_BATCH_ROWS: usize = 8_192;

struct SpillDir {
    path: tempfile::TempDir,
    next_file: u64,
}

impl SpillDir {
    fn create(parent: &Path, table: &str) -> Result<Self, Error> {
        let mut builder = tempfile::Builder::new();
        #[cfg(unix)]
        builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
        let path = builder
            .prefix(&format!(".benchbox-sort-{table}-"))
            .tempdir_in(parent)
            .map_err(|e| Error::Write(format!("{}: {e}", parent.display())))?;
        Ok(Self { path, next_file: 0 })
    }

    fn next_run_path(&mut self) -> PathBuf {
        let idx = self.next_file;
        self.next_file += 1;
        self.path.path().join(format!("run-{idx:06}.arrow"))
    }
}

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

fn sort_batch(
    batch: &RecordBatch,
    converter: &RowConverter,
    plan: &SortKeyPlan,
) -> Result<RecordBatch, Error> {
    let n = batch.num_rows();
    if n <= 1 || plan.preserve_order {
        return Ok(batch.clone());
    }
    let cols = key_columns(batch, plan)?;
    let rows = converter
        .convert_columns(&cols)
        .map_err(|e| Error::Encode(format!("failed to encode sort keys: {e}")))?;
    let mut order: Vec<u32> = (0..n as u32).collect();
    order.sort_unstable_by(|&a, &b| {
        rows.row(a as usize)
            .cmp(&rows.row(b as usize))
            .then_with(|| a.cmp(&b))
    });
    let index_array = UInt32Array::from(order);
    let sorted_columns = batch
        .columns()
        .iter()
        .map(|col| take(col.as_ref(), &index_array, None))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| Error::Encode(format!("failed to permute sorted batch: {e}")))?;
    RecordBatch::try_new(batch.schema(), sorted_columns)
        .map_err(|e| Error::Encode(format!("failed to build sorted batch: {e}")))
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
    (DEFAULT_RUN_BYTE_LIMIT / MERGE_FAN_IN / bytes_per_row.max(1)).clamp(1, OUTPUT_BATCH_ROWS)
}

fn spill_writer(path: &Path, schema: &SchemaRef) -> Result<FileWriter<File>, Error> {
    let file =
        File::create_new(path).map_err(|e| Error::Write(format!("{}: {e}", path.display())))?;
    FileWriter::try_new(file, schema).map_err(|e| Error::Encode(format!("{}: {e}", path.display())))
}

fn spill_sorted_batch(path: &Path, schema: &SchemaRef, batch: &RecordBatch) -> Result<(), Error> {
    let mut writer = spill_writer(path, schema)?;
    let rows = batch_rows(schema);
    let mut offset = 0;
    while offset < batch.num_rows() {
        let len = (batch.num_rows() - offset).min(rows);
        writer
            .write(&batch.slice(offset, len))
            .map_err(|e| Error::Encode(format!("{}: {e}", path.display())))?;
        offset += len;
    }
    writer
        .finish()
        .map_err(|e| Error::Encode(format!("{}: {e}", path.display())))?;
    Ok(())
}

struct HeapItem {
    key: OwnedRow,
    run_idx: usize,
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.run_idx == other.run_idx
    }
}

impl Eq for HeapItem {}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.key
            .cmp(&other.key)
            .then_with(|| self.run_idx.cmp(&other.run_idx))
    }
}

struct RunCursor {
    reader: FileReader<File>,
    batch: Option<RecordBatch>,
    rows: Option<Rows>,
    offset: usize,
}

impl RunCursor {
    fn open(
        path: &Path,
        converter: &RowConverter,
        key_indices: &SortKeyPlan,
    ) -> Result<Self, Error> {
        let file =
            File::open(path).map_err(|e| Error::Write(format!("{}: {e}", path.display())))?;
        let reader = FileReader::try_new(file, None)
            .map_err(|e| Error::Encode(format!("{}: {e}", path.display())))?;
        let mut cursor = Self {
            reader,
            batch: None,
            rows: None,
            offset: 0,
        };
        cursor.load_next_batch(converter, key_indices)?;
        Ok(cursor)
    }

    fn load_next_batch(
        &mut self,
        converter: &RowConverter,
        key_indices: &SortKeyPlan,
    ) -> Result<bool, Error> {
        self.batch = None;
        self.rows = None;
        self.offset = 0;
        for next in self.reader.by_ref() {
            let batch =
                next.map_err(|e| Error::Encode(format!("failed to read spill run: {e}")))?;
            if batch.num_rows() == 0 {
                continue;
            }
            let cols = key_columns(&batch, key_indices)?;
            let rows = converter
                .convert_columns(&cols)
                .map_err(|e| Error::Encode(format!("failed to encode merge keys: {e}")))?;
            self.batch = Some(batch);
            self.rows = Some(rows);
            return Ok(true);
        }
        Ok(false)
    }

    fn current_key(&self) -> Option<OwnedRow> {
        self.rows.as_ref().map(|rows| rows.row(self.offset).owned())
    }

    fn take_while_le(
        &mut self,
        limit_key: Option<&HeapItem>,
        run_idx: usize,
        max_rows: usize,
        converter: &RowConverter,
        key_indices: &SortKeyPlan,
    ) -> Result<(RecordBatch, Option<OwnedRow>), Error> {
        let batch = self
            .batch
            .as_ref()
            .expect("take_while_le called on exhausted cursor");
        let rows = self
            .rows
            .as_ref()
            .expect("take_while_le called on exhausted cursor");
        let start = self.offset;
        let end_cap = (start + max_rows).min(batch.num_rows());
        let mut end = start + 1;
        if let Some(limit) = limit_key {
            while end < end_cap {
                let cmp = rows
                    .row(end)
                    .as_ref()
                    .cmp(limit.key.as_ref())
                    .then_with(|| run_idx.cmp(&limit.run_idx));
                if cmp == CmpOrdering::Greater {
                    break;
                }
                end += 1;
            }
        } else {
            end = end_cap;
        }
        let slice = batch.slice(start, end - start);
        self.offset = end;
        let next_key = if self.offset < batch.num_rows() {
            Some(rows.row(self.offset).owned())
        } else if self.load_next_batch(converter, key_indices)? {
            self.current_key()
        } else {
            None
        };
        Ok((slice, next_key))
    }
}

fn merge_runs<F>(
    run_paths: &[PathBuf],
    schema: &SchemaRef,
    converter: &RowConverter,
    key_indices: &SortKeyPlan,
    cancel: &AtomicBool,
    mut sink: F,
) -> Result<u64, Error>
where
    F: FnMut(RecordBatch) -> Result<(), Error>,
{
    let batch_size = batch_rows(schema);
    let mut cursors = Vec::with_capacity(run_paths.len());
    let mut heap: BinaryHeap<Reverse<HeapItem>> = BinaryHeap::with_capacity(run_paths.len());
    for (run_idx, path) in run_paths.iter().enumerate() {
        if cancel.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }
        let cursor = RunCursor::open(path, converter, key_indices)?;
        if let Some(key) = cursor.current_key() {
            heap.push(Reverse(HeapItem { key, run_idx }));
        }
        cursors.push(cursor);
    }

    let mut total_rows = 0u64;
    let mut pending: Vec<RecordBatch> = Vec::new();
    let mut pending_rows = 0usize;

    while let Some(Reverse(top)) = heap.pop() {
        if cancel.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }
        let limit = heap.peek().map(|Reverse(item)| item);
        let budget = batch_size - pending_rows;
        let (slice, next_key) = cursors[top.run_idx].take_while_le(
            limit,
            top.run_idx,
            budget,
            converter,
            key_indices,
        )?;
        if let Some(key) = next_key {
            heap.push(Reverse(HeapItem {
                key,
                run_idx: top.run_idx,
            }));
        }
        pending_rows += slice.num_rows();
        pending.push(slice);
        if pending_rows == batch_size {
            let merged = concat_batches(schema, &pending)
                .map_err(|e| Error::Encode(format!("failed to concat merged batches: {e}")))?;
            pending.clear();
            pending_rows = 0;
            total_rows += merged.num_rows() as u64;
            sink(merged)?;
        }
    }

    if pending_rows > 0 {
        let merged = concat_batches(schema, &pending)
            .map_err(|e| Error::Encode(format!("failed to concat merged batches: {e}")))?;
        total_rows += merged.num_rows() as u64;
        sink(merged)?;
    }

    Ok(total_rows)
}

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
    pub(crate) cancel: &'a AtomicBool,
}

pub(crate) fn sort_table_into<F>(config: &SortConfig<'_>, sink: F) -> Result<u64, Error>
where
    F: FnMut(u64, RecordBatch) -> Result<(), Error>,
{
    sort_table_with_limits(config, DEFAULT_RUN_ROW_LIMIT, DEFAULT_RUN_BYTE_LIMIT, sink)
}

fn sort_table_with_limits<F>(
    config: &SortConfig<'_>,
    run_row_limit: usize,
    run_byte_limit: usize,
    mut sink: F,
) -> Result<u64, Error>
where
    F: FnMut(u64, RecordBatch) -> Result<(), Error>,
{
    let schema = generate::schema(config.benchmark, config.table, config.options);
    let (converter, key_indices) = build_row_converter(
        config.table,
        &schema,
        config.partition_keys,
        config.partitions,
        config.sort_keys,
        config.clustering,
    )?;

    let mut spill_dir: Option<SpillDir> = None;
    let mut spill_runs: Vec<PathBuf> = Vec::new();
    let mut pending: Vec<RecordBatch> = Vec::new();
    let mut pending_rows = 0usize;
    let mut pending_bytes = 0usize;
    let mut total_input_rows = 0u64;

    let flush_run = |pending: &mut Vec<RecordBatch>,
                     pending_rows: &mut usize,
                     pending_bytes: &mut usize,
                     spill_dir: &mut Option<SpillDir>,
                     spill_runs: &mut Vec<PathBuf>|
     -> Result<(), Error> {
        if *pending_rows == 0 {
            return Ok(());
        }
        let merged = concat_batches(&schema, &*pending)
            .map_err(|e| Error::Encode(format!("failed to concat run batches: {e}")))?;
        pending.clear();
        *pending_rows = 0;
        *pending_bytes = 0;
        let sorted = sort_batch(&merged, &converter, &key_indices)?;
        let dir = match spill_dir {
            Some(dir) => dir,
            None => spill_dir.insert(SpillDir::create(config.spill_parent, config.table)?),
        };
        let run_path = dir.next_run_path();
        spill_sorted_batch(&run_path, &schema, &sorted)?;
        spill_runs.push(run_path);
        Ok(())
    };

    pipeline::ordered(
        config.slices.count(),
        config.workers,
        config.window,
        config.cancel,
        Error::worker_failure,
        |index| {
            conformed(
                config.benchmark,
                config.table,
                config.scale_factor,
                config.options,
                &config.slices.at(index),
            )
            .collect::<Result<Vec<RecordBatch>, _>>()
            .map_err(|e| Error::Encode(format!("failed to generate batches for sort: {e}")))
        },
        |batches: Vec<RecordBatch>| {
            for batch in batches {
                if batch.num_rows() == 0 {
                    continue;
                }
                total_input_rows += batch.num_rows() as u64;
                let row_bytes = batch
                    .get_array_memory_size()
                    .div_ceil(batch.num_rows())
                    .max(1);
                let mut offset = 0;
                while offset < batch.num_rows() {
                    let room = (run_row_limit - pending_rows)
                        .min(run_byte_limit.saturating_sub(pending_bytes) / row_bytes);
                    if room == 0 && pending_rows > 0 {
                        flush_run(
                            &mut pending,
                            &mut pending_rows,
                            &mut pending_bytes,
                            &mut spill_dir,
                            &mut spill_runs,
                        )?;
                        continue;
                    }
                    let len = (batch.num_rows() - offset).min(room.max(1));
                    pending_rows += len;
                    pending_bytes += len * row_bytes;
                    pending.push(batch.slice(offset, len));
                    offset += len;
                }
            }
            Ok(())
        },
    )?;

    if spill_runs.is_empty() {
        if pending_rows == 0 {
            return Ok(0);
        }
        let merged = concat_batches(&schema, &pending)
            .map_err(|e| Error::Encode(format!("failed to concat run batches: {e}")))?;
        let sorted = sort_batch(&merged, &converter, &key_indices)?;
        let mut total = 0u64;
        let mut offset = 0;
        let batch_size = batch_rows(&schema);
        while offset < sorted.num_rows() {
            if config.cancel.load(Ordering::Relaxed) {
                return Err(Error::Cancelled);
            }
            let len = (sorted.num_rows() - offset).min(batch_size);
            let piece = sorted.slice(offset, len);
            total += piece.num_rows() as u64;
            sink(total_input_rows, piece)?;
            offset += len;
        }
        return Ok(total);
    }

    if pending_rows > 0 {
        flush_run(
            &mut pending,
            &mut pending_rows,
            &mut pending_bytes,
            &mut spill_dir,
            &mut spill_runs,
        )?;
    }

    let dir = spill_dir
        .as_mut()
        .expect("spill_dir exists whenever spill_runs is non-empty");
    while spill_runs.len() > MERGE_FAN_IN {
        let mut next_level = Vec::new();
        for group in spill_runs.chunks(MERGE_FAN_IN) {
            if config.cancel.load(Ordering::Relaxed) {
                return Err(Error::Cancelled);
            }
            let out_path = dir.next_run_path();
            let mut writer = spill_writer(&out_path, &schema)?;
            merge_runs(
                group,
                &schema,
                &converter,
                &key_indices,
                config.cancel,
                |batch| {
                    writer
                        .write(&batch)
                        .map_err(|e| Error::Encode(format!("{}: {e}", out_path.display())))
                },
            )?;
            writer
                .finish()
                .map_err(|e| Error::Encode(format!("{}: {e}", out_path.display())))?;
            for consumed in group {
                let _ = fs::remove_file(consumed);
            }
            next_level.push(out_path);
        }
        spill_runs = next_level;
    }

    let emitted = merge_runs(
        &spill_runs,
        &schema,
        &converter,
        &key_indices,
        config.cancel,
        |batch| sink(total_input_rows, batch),
    )?;
    if emitted != total_input_rows {
        return Err(Error::Encode(format!(
            "incomplete external sort: expected {total_input_rows} rows, emitted {emitted}"
        )));
    }
    Ok(emitted)
}

#[cfg(test)]
mod tests {
    use super::*;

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
            let sorted = sort_batch(&batch, &converter, &key_indices).unwrap();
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
    fn spill_without_footer_is_not_a_complete_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("truncated.arrow");
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(UInt32Array::from(vec![1, 2])) as ArrayRef,
        )])
        .unwrap();
        let schema = batch.schema();
        let (converter, plan) = build_row_converter(
            "t",
            &schema,
            &[],
            Partitions::Stream,
            &[SortKey::new("id")],
            None,
        )
        .unwrap();
        let mut writer = spill_writer(&path, &schema).unwrap();
        writer.write(&batch).unwrap();
        let first_end = fs::metadata(&path).unwrap().len();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        drop(writer);
        RunCursor::open(&path, &converter, &plan).unwrap();
        File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(first_end)
            .unwrap();
        assert!(matches!(
            RunCursor::open(&path, &converter, &plan),
            Err(Error::Encode(_))
        ));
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
            cancel: &cancel,
        };

        let mut collected = Vec::new();
        let total = sort_table_with_limits(&config, 500, usize::MAX, |_total, batch| {
            collected.push(batch);
            Ok(())
        })
        .unwrap();
        assert_eq!(total, 15_000);
        let schema = collected[0].schema();
        let spilled = concat_batches(&schema, &collected).unwrap();
        let mut in_memory = Vec::new();
        sort_table_with_limits(&config, 20_000, usize::MAX, |_, batch| {
            in_memory.push(batch);
            Ok(())
        })
        .unwrap();
        assert_eq!(spilled, concat_batches(&schema, &in_memory).unwrap());
        let failed = sort_table_with_limits(&config, 500, usize::MAX, |_, _| {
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
            cancel: &AtomicBool::new(false),
        };
        let mut ids = Vec::new();
        let total = sort_table_with_limits(&config, 4, usize::MAX, |_, batch| {
            assert!(
                batch.num_rows() * dimensions * size_of::<f32>()
                    <= DEFAULT_RUN_BYTE_LIMIT / MERGE_FAN_IN
            );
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
            cancel: &cancel,
        };

        let err = sort_table_with_limits(&config, 500, usize::MAX, |_total, _batch| {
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
