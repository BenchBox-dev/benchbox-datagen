use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, sync_channel};
use std::thread::{self, JoinHandle};

use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use arrow::record_batch::{RecordBatch, RecordBatchReader};

use crate::layout::is_generation_order;
use crate::sort::{SortConfig, sort_table_into};
use crate::{
    BatchReader, Error, Format, LayoutSpec, NormalizedTableLayout, TableRequest, generate, hive,
    record_batches, validate_layout, validated_table,
};

pub fn ordered_record_batches(
    request: TableRequest,
    layout: &LayoutSpec,
) -> Result<(BatchReader, String), Error> {
    let (table, seed) = validated_table(&request)?;
    if request.parts != 1 {
        return Err(Error::InvalidLayout(
            "independent parts cannot guarantee global order".to_owned(),
        ));
    }
    let mut layouts =
        validate_layout(request.benchmark, Format::Parquet, &request.options, layout)?;
    let spec = layouts
        .remove(table)
        .filter(|_| layout.tables.len() == 1)
        .ok_or_else(|| {
            Error::InvalidLayout(format!(
                "provide a nonempty layout for only the streamed table {table:?}"
            ))
        })?;
    if spec.hive_partitioning || layout.tables.values().any(|s| !s.parquet.is_empty()) {
        return Err(Error::InvalidLayout(
            "hive_partitioning and parquet options require file output".to_owned(),
        ));
    }
    let schema = generate::schema(request.benchmark, table, &request.options);
    if !spec.partition_by.is_empty() {
        hive::validate_partition_keys(table, &schema, &spec.partition_by, None)?;
    } else if is_generation_order(request.benchmark, table, &spec.sort) {
        return Ok((record_batches(&request)?, spec.hash));
    }
    let hash = spec.hash.clone();
    let reader = OrderedReader {
        schema,
        plan: Some((request, seed, spec)),
        cancel: Arc::new(AtomicBool::new(false)),
        batches: None,
        worker: None,
    };
    Ok((Box::new(reader), hash))
}

struct OrderedReader {
    schema: SchemaRef,
    plan: Option<(TableRequest, u64, NormalizedTableLayout)>,
    cancel: Arc<AtomicBool>,
    batches: Option<Receiver<RecordBatch>>,
    worker: Option<JoinHandle<Result<u64, Error>>>,
}

impl RecordBatchReader for OrderedReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

impl Iterator for OrderedReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some((request, seed, layout)) = self.plan.take() {
            let (send, recv) = sync_channel(0);
            let cancel = Arc::clone(&self.cancel);
            let worker = thread::Builder::new().spawn(move || {
                let slices = generate::plan(
                    request.benchmark,
                    layout.table,
                    request.scale_factor,
                    None,
                    seed,
                    &request.options,
                );
                let config = SortConfig {
                    benchmark: request.benchmark,
                    table: layout.table,
                    scale_factor: request.scale_factor,
                    options: &request.options,
                    slices: &slices,
                    partition_keys: &layout.partition_by,
                    hive_paths: false,
                    sort_keys: &layout.sort,
                    clustering: layout.clustering.as_ref(),
                    spill_parent: &std::env::temp_dir(),
                    workers: 2,
                    window: 2,
                    cancel: &cancel,
                };
                sort_table_into(&config, |_, batch| {
                    send.send(batch).map_err(|_| Error::Cancelled)
                })
            });
            match worker {
                Ok(handle) => self.worker = Some(handle),
                Err(err) => return Some(Err(err.into())),
            }
            self.batches = Some(recv);
        }
        if let Ok(batch) = self.batches.as_ref()?.recv() {
            return Some(Ok(batch));
        }
        self.batches = None;
        match self.worker.take()?.join() {
            Ok(Ok(_)) => None,
            Ok(Err(err)) => Some(Err(ArrowError::ExternalError(Box::new(err)))),
            Err(_) => Some(Err(ArrowError::ComputeError(
                "ordered generator panicked".to_owned(),
            ))),
        }
    }
}

impl Drop for OrderedReader {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
        self.batches = None;
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
