use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, sync_channel};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use arrow::record_batch::{RecordBatch, RecordBatchReader};

use crate::layout::is_generation_order;
use crate::sort::{SortConfig, sort_table_into};
use crate::{
    BatchReader, Error, Format, LayoutSpec, NormalizedTableLayout, TableRequest, generate, hive,
    record_batches, validate_layout, validated_table,
};

pub type InterruptibleWait = fn(&mut (dyn FnMut() + Send)) -> bool;

struct OriginWait {
    thread: thread::ThreadId,
    interruptible: InterruptibleWait,
}

impl OriginWait {
    fn run(&self, wait: &mut (dyn FnMut() + Send)) -> bool {
        if thread::current().id() == self.thread {
            (self.interruptible)(wait)
        } else {
            wait();
            false
        }
    }
}

pub fn ordered_record_batches(
    request: TableRequest,
    layout: &LayoutSpec,
    cancel: Arc<AtomicBool>,
    interrupted: InterruptibleWait,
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
    let interrupted = OriginWait {
        thread: thread::current().id(),
        interruptible: interrupted,
    };
    let schema = generate::schema(request.benchmark, table, &request.options);
    if !spec.partition_by.is_empty() {
        hive::validate_partition_keys(table, &schema, &spec.partition_by, None)?;
        if spec
            .partition_by
            .iter()
            .any(|key| matches!(key.transform, crate::PartitionTransform::Bucket(_)))
        {
            return Err(Error::InvalidLayout(
                "bucket partition ordering requires a destination-specific hash; Hive and Iceberg buckets differ".to_owned()
            ));
        }
    } else if is_generation_order(request.benchmark, table, &spec.sort) {
        let mut plain = record_batches(&request)?;
        let mut finished = false;
        let batches = std::iter::from_fn(move || {
            if finished {
                return None;
            }
            let mut result = None;
            if cancel.load(Ordering::Relaxed)
                || interrupted.run(&mut || result = plain.next())
                || cancel.load(Ordering::Relaxed)
            {
                finished = true;
                return Some(Err(ArrowError::ExternalError(Box::new(Error::Cancelled))));
            }
            result
        });
        let reader = arrow::record_batch::RecordBatchIterator::new(batches, schema);
        return Ok((Box::new(reader), spec.hash));
    }
    let hash = spec.hash.clone();
    let reader = OrderedReader {
        schema,
        plan: Some((request, seed, spec)),
        shutdown: Arc::new(AtomicBool::new(false)),
        cancel,
        interrupted,
        batches: None,
        worker: None,
    };
    Ok((Box::new(reader), hash))
}

struct OrderedReader {
    schema: SchemaRef,
    plan: Option<(TableRequest, u64, NormalizedTableLayout)>,
    shutdown: Arc<AtomicBool>,
    cancel: Arc<AtomicBool>,
    interrupted: OriginWait,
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
            if self.cancel.load(Ordering::Relaxed) {
                return Some(Err(ArrowError::ExternalError(Box::new(Error::Cancelled))));
            }
            let (send, recv) = sync_channel(0);
            let cancel = Arc::clone(&self.shutdown);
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
        let batches = self.batches.as_mut()?;
        while !self.cancel.load(Ordering::Relaxed) {
            let mut result = Err(RecvTimeoutError::Timeout);
            let slot = &mut result;
            let reader = &mut *batches;
            if self
                .interrupted
                .run(&mut move || *slot = reader.recv_timeout(Duration::from_millis(25)))
            {
                self.shutdown.store(true, Ordering::Relaxed);
                break;
            }
            match result {
                Ok(batch) if !self.cancel.load(Ordering::Relaxed) => return Some(Ok(batch)),
                Err(RecvTimeoutError::Timeout) => continue,
                _ => break,
            }
        }
        let cancelled =
            self.shutdown.swap(true, Ordering::Relaxed) || self.cancel.load(Ordering::Relaxed);
        self.batches = None;
        match self.worker.take()?.join() {
            Ok(Ok(_)) if cancelled => {
                Some(Err(ArrowError::ExternalError(Box::new(Error::Cancelled))))
            }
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
        self.shutdown.store(true, Ordering::Relaxed);
        self.batches = None;
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Benchmark, GeneratorOptions, SortKey, TableLayoutSpec};

    #[test]
    fn a_native_consumer_never_attaches_to_the_origin_runtime() {
        for key in ["o_orderdate", "o_orderkey"] {
            let mut layout = LayoutSpec::default();
            layout.tables.insert(
                "orders".to_owned(),
                TableLayoutSpec {
                    sort: vec![SortKey::new(key)],
                    ..Default::default()
                },
            );
            let (reader, _) = ordered_record_batches(
                TableRequest {
                    benchmark: Benchmark::Tpch,
                    table: "orders".to_owned(),
                    scale_factor: 0.01,
                    part: 1,
                    parts: 1,
                    seed: None,
                    options: GeneratorOptions::Default,
                },
                &layout,
                Arc::new(AtomicBool::new(false)),
                |_| panic!("attached on a foreign thread"),
            )
            .unwrap();
            let rows = thread::spawn(move || reader.map(|b| b.unwrap().num_rows()).sum::<usize>())
                .join()
                .unwrap();
            assert_eq!(rows, 15_000);
        }
    }

    #[test]
    fn sibling_streams_share_only_explicit_cancellation() {
        let cancel = Arc::new(AtomicBool::new(false));
        let mut layout = LayoutSpec::default();
        layout.tables.insert(
            "region".to_owned(),
            TableLayoutSpec {
                sort: vec![SortKey::new("r_name")],
                ..Default::default()
            },
        );
        let read = || {
            ordered_record_batches(
                TableRequest {
                    benchmark: Benchmark::Tpch,
                    table: "region".to_owned(),
                    scale_factor: 0.01,
                    part: 1,
                    parts: 1,
                    seed: None,
                    options: GeneratorOptions::Default,
                },
                &layout,
                cancel.clone(),
                |wait| {
                    wait();
                    false
                },
            )
            .unwrap()
            .0
        };
        let mut sibling = read();
        drop(read());
        assert_eq!(read().map(|b| b.unwrap().num_rows()).sum::<usize>(), 5);
        assert_eq!(sibling.next().unwrap().unwrap().num_rows(), 5);
        cancel.store(true, Ordering::Relaxed);
        assert!(sibling.next().unwrap().is_err());
    }
}
