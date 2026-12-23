use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::{
    ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory, compute_leaves,
};
use parquet::file::metadata::{KeyValue, ParquetMetaData};
use parquet::file::writer::SerializedFileWriter;

use crate::{
    Compression, Error, ROW_GROUP_BYTES_KEY, ROW_GROUP_ROWS, Sink, SortingColumn,
    VECTOR_ROW_GROUP_BYTES, Written, effective_row_group_rows, properties_with_rows,
};

/// Uncompressed rows that may wait for the encoder threads. One row group may always wait.
const QUEUED_BYTES: usize = 64 << 20;

type Task = Box<dyn FnOnce() + Send>;

/// Encoder threads that the files of one table share.
pub struct EncoderThreads {
    tasks: Option<mpsc::Sender<Task>>,
    threads: Vec<thread::JoinHandle<()>>,
}

impl EncoderThreads {
    pub fn new(threads: usize) -> Result<Arc<Self>, Error> {
        let (tasks, queue) = mpsc::channel::<Task>();
        let queue = Arc::new(Mutex::new(queue));
        let mut pool = Self {
            tasks: Some(tasks),
            threads: Vec::new(),
        };
        for _ in 0..threads.max(1) {
            let queue = queue.clone();
            pool.threads.push(thread::Builder::new().spawn(move || {
                loop {
                    let task = match queue.lock() {
                        Ok(queue) => queue.recv(),
                        Err(_) => return,
                    };
                    let Ok(task) = task else { return };
                    task();
                }
            })?);
        }
        Ok(Arc::new(pool))
    }

    fn run(&self, task: Task) -> Result<(), Error> {
        self.tasks
            .as_ref()
            .and_then(|tasks| tasks.send(task).ok())
            .ok_or_else(stopped)
    }
}

impl Drop for EncoderThreads {
    fn drop(&mut self) {
        self.tasks.take();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

fn stopped() -> Error {
    Error::Io(io::Error::other("Parquet encoder thread stopped"))
}

/// Tells the encoders to skip work that is still queued once its writer is gone.
#[derive(Default)]
struct Abandoned(Arc<AtomicBool>);

impl Drop for Abandoned {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

type EncodedColumn = Result<Vec<ArrowColumnChunk>, Error>;

fn encode_column(
    schema: &SchemaRef,
    column: usize,
    mut writers: Vec<ArrowColumnWriter>,
    batches: &[RecordBatch],
    abandoned: &AtomicBool,
) -> EncodedColumn {
    for batch in batches {
        if abandoned.load(Ordering::Relaxed) {
            return Err(stopped());
        }
        let leaves = compute_leaves(schema.field(column), batch.column(column))?;
        for (writer, leaf) in writers.iter_mut().zip(leaves) {
            writer.write(&leaf)?;
        }
    }
    Ok(writers
        .into_iter()
        .map(ArrowColumnWriter::close)
        .collect::<Result<_, _>>()?)
}

/// Writes the bytes [`crate::IncrementalParquetWriter`] writes for the same batches, but encodes
/// the columns of each row group on [`EncoderThreads`].
pub struct ParallelParquetWriter<W: Write + Send> {
    file: SerializedFileWriter<Sink<W>>,
    factory: ArrowRowGroupWriterFactory,
    schema: SchemaRef,
    encoders: Arc<EncoderThreads>,
    queued: VecDeque<(Vec<mpsc::Receiver<EncodedColumn>>, usize)>,
    queued_bytes: usize,
    abandoned: Abandoned,
    groups: usize,
    pending: Vec<RecordBatch>,
    pending_rows: usize,
    rows: u64,
    max_rows: usize,
    byte_capped: bool,
}

impl<W: Write + Send> ParallelParquetWriter<W> {
    pub fn new(
        sink: W,
        schema: SchemaRef,
        compression: Compression,
        extra_metadata: &[(String, String)],
        sorting_columns: Option<Vec<SortingColumn>>,
        row_group_rows: Option<usize>,
        encoders: Arc<EncoderThreads>,
    ) -> Result<Self, Error> {
        let max_rows = effective_row_group_rows(&schema, row_group_rows);
        let properties =
            properties_with_rows(compression, max_rows, extra_metadata, sorting_columns);
        let (file, factory) =
            ArrowWriter::try_new(Sink(Some(sink)), schema.clone(), Some(properties))?
                .into_serialized_writer()?;
        Ok(Self {
            file,
            factory,
            schema,
            encoders,
            queued: VecDeque::new(),
            queued_bytes: 0,
            abandoned: Abandoned::default(),
            groups: 0,
            pending: Vec::new(),
            pending_rows: 0,
            rows: 0,
            max_rows,
            byte_capped: row_group_rows.is_none() && max_rows < ROW_GROUP_ROWS,
        })
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let rows = (self.max_rows - self.pending_rows).min(batch.num_rows() - offset);
            self.pending.push(batch.slice(offset, rows));
            self.pending_rows += rows;
            offset += rows;
            if self.pending_rows == self.max_rows {
                self.submit()?;
            }
        }
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    fn submit(&mut self) -> Result<(), Error> {
        let batches = Arc::new(std::mem::take(&mut self.pending));
        self.pending_rows = 0;
        let bytes = batches
            .iter()
            .flat_map(|batch| batch.columns())
            .map(|column| column.to_data().get_slice_memory_size())
            .sum::<Result<usize, _>>()?;
        let mut writers = self.factory.create_column_writers(self.groups)?.into_iter();
        self.groups += 1;
        let mut columns = Vec::with_capacity(self.schema.fields().len());
        for (index, field) in self.schema.fields().iter().enumerate() {
            let leaves = compute_leaves(field, &batches[0].column(index).slice(0, 0))?.len();
            let writers: Vec<_> = writers.by_ref().take(leaves).collect();
            let (reply, encoded) = mpsc::channel();
            let (schema, batches) = (self.schema.clone(), batches.clone());
            let abandoned = self.abandoned.0.clone();
            self.encoders.run(Box::new(move || {
                let _ = reply.send(encode_column(&schema, index, writers, &batches, &abandoned));
            }))?;
            columns.push(encoded);
        }
        self.queued.push_back((columns, bytes));
        self.queued_bytes += bytes;
        while self.queued.len() > 1 && self.queued_bytes > QUEUED_BYTES {
            self.append_oldest()?;
        }
        Ok(())
    }

    fn append_oldest(&mut self) -> Result<(), Error> {
        let Some((columns, bytes)) = self.queued.pop_front() else {
            return Ok(());
        };
        let mut group = self.file.next_row_group()?;
        for column in columns {
            for chunk in column.recv().map_err(|_| stopped())?? {
                chunk.append_to_row_group(&mut group)?;
            }
        }
        group.close()?;
        self.queued_bytes -= bytes;
        Ok(())
    }

    pub fn finish_counted(self) -> Result<(W, Written), Error> {
        let rows = self.rows;
        let (sink, metadata) = self.finish_with_metadata()?;
        let row_groups = metadata.num_row_groups() as u64;
        Ok((sink, Written { rows, row_groups }))
    }

    pub fn finish_with_metadata(mut self) -> Result<(W, ParquetMetaData), Error> {
        if self.pending_rows > 0 {
            self.submit()?;
        }
        while !self.queued.is_empty() {
            self.append_oldest()?;
        }
        if self.byte_capped && self.rows > self.max_rows as u64 {
            self.file.append_key_value_metadata(KeyValue::new(
                ROW_GROUP_BYTES_KEY.to_owned(),
                VECTOR_ROW_GROUP_BYTES.to_string(),
            ));
        }
        let metadata = self.file.finish()?;
        let sink = self
            .file
            .inner_mut()
            .0
            .take()
            .ok_or_else(|| Error::Metadata("sink already taken".to_owned()))?;
        Ok((sink, metadata))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, Int64Array, StringArray};

    use super::*;
    use crate::IncrementalParquetWriter;

    #[test]
    fn bytes_match_the_single_threaded_writer_across_row_group_splits() {
        let batches: Vec<RecordBatch> = (0..9i64)
            .map(|batch| {
                let ids = Int64Array::from_iter((0..700).map(|row| {
                    let value = batch * 700 + row;
                    (value % 11 != 0).then_some(value)
                }));
                let names = StringArray::from_iter_values(
                    (0..700)
                        .map(|row| format!("{}-{}", batch * row, "x".repeat(row as usize % 90))),
                );
                RecordBatch::try_from_iter_with_nullable([
                    ("id", Arc::new(ids) as ArrayRef, true),
                    ("name", Arc::new(names) as ArrayRef, false),
                ])
                .unwrap()
            })
            .collect();
        let schema = batches[0].schema();
        let metadata = [("k".to_owned(), "v".to_owned())];
        for rows in [None, Some(1_000), Some(150)] {
            let mut expected = IncrementalParquetWriter::with_options_and_row_group_rows(
                Vec::new(),
                schema.clone(),
                Compression::Zstd,
                &metadata,
                None,
                rows,
            )
            .unwrap();
            let encoders = EncoderThreads::new(3).unwrap();
            let mut actual = ParallelParquetWriter::new(
                Vec::new(),
                schema.clone(),
                Compression::Zstd,
                &metadata,
                None,
                rows,
                encoders,
            )
            .unwrap();
            for batch in &batches {
                expected.write(batch).unwrap();
                actual.write(batch).unwrap();
            }
            let (expected, expected_written) = expected.finish_counted().unwrap();
            let (actual, actual_written) = actual.finish_counted().unwrap();
            assert_eq!(actual_written, expected_written);
            assert!(actual == expected, "row_group_rows={rows:?}");
        }
    }
}
