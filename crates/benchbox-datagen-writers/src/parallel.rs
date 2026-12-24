use std::collections::VecDeque;
use std::io::{self, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, mpsc};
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

/// Uncompressed rows handed to the encoder threads at a time.
const PIECE_BYTES: usize = 8 << 20;
/// Uncompressed rows the encoder threads may hold, whatever the size of a row group.
const IN_FLIGHT_BYTES: usize = 64 << 20;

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
                    // A column whose task panicked reports it to its writer.
                    let _ = catch_unwind(AssertUnwindSafe(task));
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

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Counts the uncompressed bytes that the encoder threads hold.
#[derive(Default)]
struct InFlight {
    bytes: Mutex<usize>,
    released: Condvar,
}

impl InFlight {
    fn reserve(&self, bytes: usize, limit: usize) {
        let mut used = lock(&self.bytes);
        while *used > 0 && *used + bytes > limit {
            used = self
                .released
                .wait(used)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        *used += bytes;
    }
}

/// Rows of one row group. Dropping the last reference makes room for more rows.
struct Piece {
    batches: Vec<RecordBatch>,
    bytes: usize,
    in_flight: Arc<InFlight>,
}

impl Drop for Piece {
    fn drop(&mut self) {
        self.batches.clear();
        *lock(&self.in_flight.bytes) -= self.bytes;
        self.in_flight.released.notify_all();
    }
}

type EncodedColumn = Result<Vec<ArrowColumnChunk>, Error>;

enum Work {
    Encode(Arc<Piece>),
    Close,
}

struct ColumnState {
    waiting: VecDeque<Work>,
    running: bool,
    reply: Option<mpsc::Sender<EncodedColumn>>,
}

/// One column of an open row group. Its pieces are encoded in order by at most one thread at a
/// time, and no thread waits for them.
struct Column {
    schema: SchemaRef,
    index: usize,
    writers: Mutex<Vec<ArrowColumnWriter>>,
    state: Mutex<ColumnState>,
    abandoned: Arc<AtomicBool>,
}

impl Column {
    fn push(self: &Arc<Self>, work: Work, encoders: &EncoderThreads) -> Result<(), Error> {
        let mut state = lock(&self.state);
        if state.reply.is_none() {
            return Ok(());
        }
        state.waiting.push_back(work);
        if state.running {
            return Ok(());
        }
        state.running = true;
        drop(state);
        let column = self.clone();
        encoders.run(Box::new(move || column.run()))
    }

    fn run(&self) {
        let guard = CloseOnPanic(self);
        loop {
            let work = {
                let mut state = lock(&self.state);
                match state.waiting.pop_front() {
                    Some(work) => work,
                    None => {
                        state.running = false;
                        break;
                    }
                }
            };
            let finished = match work {
                Work::Encode(piece) => match self.encode(&piece.batches) {
                    Ok(()) => continue,
                    Err(error) => Err(error),
                },
                Work::Close => std::mem::take(&mut *lock(&self.writers))
                    .into_iter()
                    .map(|writer| Ok(writer.close()?))
                    .collect(),
            };
            self.finish(Some(finished));
        }
        std::mem::forget(guard);
    }

    fn encode(&self, batches: &[RecordBatch]) -> Result<(), Error> {
        let mut writers = lock(&self.writers);
        for batch in batches {
            if self.abandoned.load(Ordering::Relaxed) {
                return Err(stopped());
            }
            let leaves = compute_leaves(self.schema.field(self.index), batch.column(self.index))?;
            for (writer, leaf) in writers.iter_mut().zip(leaves) {
                writer.write(&leaf)?;
            }
        }
        Ok(())
    }

    /// Reports the result and releases the rows that will no longer be encoded.
    fn finish(&self, result: Option<EncodedColumn>) {
        let mut state = lock(&self.state);
        let waiting = std::mem::take(&mut state.waiting);
        let reply = state.reply.take();
        drop(state);
        drop(waiting);
        if let (Some(reply), Some(result)) = (reply, result) {
            let _ = reply.send(result);
        }
    }
}

struct CloseOnPanic<'a>(&'a Column);

impl Drop for CloseOnPanic<'_> {
    fn drop(&mut self) {
        self.0.finish(None);
    }
}

/// A row group whose rows were all handed to the encoders.
struct ClosedGroup {
    columns: Vec<mpsc::Receiver<EncodedColumn>>,
    encoded: Vec<EncodedColumn>,
}

impl ClosedGroup {
    fn is_encoded(&mut self) -> bool {
        while let Some(column) = self.columns.get(self.encoded.len()) {
            match column.try_recv() {
                Ok(encoded) => self.encoded.push(encoded),
                Err(mpsc::TryRecvError::Empty) => return false,
                Err(mpsc::TryRecvError::Disconnected) => self.encoded.push(Err(stopped())),
            }
        }
        true
    }

    fn wait(mut self) -> Vec<EncodedColumn> {
        for column in &self.columns[self.encoded.len()..] {
            self.encoded
                .push(column.recv().unwrap_or_else(|_| Err(stopped())));
        }
        self.encoded
    }
}

/// Writes the bytes [`crate::IncrementalParquetWriter`] writes for the same batches, but encodes
/// the columns of each row group on [`EncoderThreads`]. Rows are encoded as they arrive, so the
/// memory held for them does not depend on the size of a row group.
pub struct ParallelParquetWriter<W: Write + Send> {
    file: SerializedFileWriter<Sink<W>>,
    factory: ArrowRowGroupWriterFactory,
    schema: SchemaRef,
    encoders: Arc<EncoderThreads>,
    abandoned: Abandoned,
    in_flight: Arc<InFlight>,
    piece_bytes: usize,
    in_flight_bytes: usize,
    pending: Vec<RecordBatch>,
    pending_bytes: usize,
    open: Vec<Arc<Column>>,
    open_replies: Vec<mpsc::Receiver<EncodedColumn>>,
    open_rows: usize,
    closed: VecDeque<ClosedGroup>,
    groups: usize,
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
            abandoned: Abandoned::default(),
            in_flight: Arc::default(),
            piece_bytes: PIECE_BYTES,
            in_flight_bytes: IN_FLIGHT_BYTES,
            pending: Vec::new(),
            pending_bytes: 0,
            open: Vec::new(),
            open_replies: Vec::new(),
            open_rows: 0,
            closed: VecDeque::new(),
            groups: 0,
            rows: 0,
            max_rows,
            byte_capped: row_group_rows.is_none() && max_rows < ROW_GROUP_ROWS,
        })
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let rows = (self.max_rows - self.open_rows).min(batch.num_rows() - offset);
            let slice = batch.slice(offset, rows);
            for column in slice.columns() {
                self.pending_bytes += column.to_data().get_slice_memory_size()?;
            }
            self.pending.push(slice);
            self.open_rows += rows;
            offset += rows;
            if self.open_rows == self.max_rows {
                self.close_group()?;
            } else if self.pending_bytes >= self.piece_bytes {
                self.encode_pending()?;
            }
        }
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    fn encode_pending(&mut self) -> Result<(), Error> {
        if self.open.is_empty() {
            self.open_group()?;
        }
        let bytes = std::mem::take(&mut self.pending_bytes);
        self.in_flight.reserve(bytes, self.in_flight_bytes);
        let piece = Arc::new(Piece {
            batches: std::mem::take(&mut self.pending),
            bytes,
            in_flight: self.in_flight.clone(),
        });
        for column in &self.open {
            column.push(Work::Encode(piece.clone()), &self.encoders)?;
        }
        Ok(())
    }

    fn open_group(&mut self) -> Result<(), Error> {
        let mut writers = self.factory.create_column_writers(self.groups)?.into_iter();
        self.groups += 1;
        for (index, field) in self.schema.fields().iter().enumerate() {
            let leaves = compute_leaves(field, &self.pending[0].column(index).slice(0, 0))?.len();
            let (reply, encoded) = mpsc::channel();
            self.open.push(Arc::new(Column {
                schema: self.schema.clone(),
                index,
                writers: Mutex::new(writers.by_ref().take(leaves).collect()),
                state: Mutex::new(ColumnState {
                    waiting: VecDeque::new(),
                    running: false,
                    reply: Some(reply),
                }),
                abandoned: self.abandoned.0.clone(),
            }));
            self.open_replies.push(encoded);
        }
        Ok(())
    }

    fn close_group(&mut self) -> Result<(), Error> {
        if !self.pending.is_empty() {
            self.encode_pending()?;
        }
        for column in self.open.drain(..) {
            column.push(Work::Close, &self.encoders)?;
        }
        self.open_rows = 0;
        self.closed.push_back(ClosedGroup {
            columns: std::mem::take(&mut self.open_replies),
            encoded: Vec::new(),
        });
        while self.closed.len() > self.encoders.threads.len()
            || self.closed.front_mut().is_some_and(ClosedGroup::is_encoded)
        {
            self.append_oldest()?;
        }
        Ok(())
    }

    fn append_oldest(&mut self) -> Result<(), Error> {
        let Some(closed) = self.closed.pop_front() else {
            return Ok(());
        };
        let mut group = self.file.next_row_group()?;
        for column in closed.wait() {
            for chunk in column? {
                chunk.append_to_row_group(&mut group)?;
            }
        }
        group.close()?;
        Ok(())
    }

    pub fn finish_counted(self) -> Result<(W, Written), Error> {
        let rows = self.rows;
        let (sink, metadata) = self.finish_with_metadata()?;
        let row_groups = metadata.num_row_groups() as u64;
        Ok((sink, Written { rows, row_groups }))
    }

    pub fn finish_with_metadata(mut self) -> Result<(W, ParquetMetaData), Error> {
        if self.open_rows > 0 {
            self.close_group()?;
        }
        while !self.closed.is_empty() {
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
    use arrow::buffer::{Buffer, ScalarBuffer};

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
            actual.piece_bytes = 20_000;
            actual.in_flight_bytes = 50_000;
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

    #[test]
    fn a_large_row_group_does_not_hold_its_rows_in_memory() {
        const ROWS: usize = 1_000;
        const BATCHES: usize = 300;
        let batch = |buffer: &Buffer| {
            let ids = Int64Array::new(ScalarBuffer::from(buffer.clone()), None);
            RecordBatch::try_from_iter([("id", Arc::new(ids) as ArrayRef)]).unwrap()
        };
        let buffers: Vec<Buffer> = (0..BATCHES as i64)
            .map(|batch| Buffer::from_vec((0..ROWS as i64).map(|row| row * batch).collect()))
            .collect();
        let mut writer = ParallelParquetWriter::new(
            Vec::new(),
            batch(&buffers[0]).schema(),
            Compression::Zstd,
            &[],
            None,
            Some(ROWS * BATCHES),
            EncoderThreads::new(2).unwrap(),
        )
        .unwrap();
        writer.piece_bytes = 20_000;
        writer.in_flight_bytes = 80_000;
        let batch_bytes = ROWS * size_of::<i64>();
        let limit = (writer.piece_bytes + writer.in_flight_bytes) / batch_bytes + 1;
        for (written, buffer) in buffers.iter().enumerate() {
            writer.write(&batch(buffer)).unwrap();
            let held = buffers.iter().filter(|b| b.strong_count() > 1).count();
            assert!(held <= limit, "{held} batches held after {written}");
        }
        let (_, written) = writer.finish_counted().unwrap();
        assert_eq!(
            (written.rows, written.row_groups),
            ((ROWS * BATCHES) as u64, 1)
        );
        assert!(buffers.iter().all(|buffer| buffer.strong_count() == 1));
    }

    #[test]
    fn a_panicking_encoder_is_an_error_and_frees_its_rows() {
        let encoders = EncoderThreads::new(1).unwrap();
        let ids = Arc::new(Int64Array::from(vec![1; 1_000])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("id", ids)]).unwrap();
        let mut writer = ParallelParquetWriter::new(
            Vec::new(),
            batch.schema(),
            Compression::Zstd,
            &[],
            None,
            None,
            encoders,
        )
        .unwrap();
        writer.piece_bytes = 1;
        writer.in_flight_bytes = 1;
        writer.write(&batch).unwrap();
        // The next piece has no such column, so reading it panics on the encoder thread.
        let empty = RecordBatch::try_new_with_options(
            Arc::new(arrow::datatypes::Schema::empty()),
            Vec::new(),
            &arrow::array::RecordBatchOptions::new().with_row_count(Some(10)),
        )
        .unwrap();
        writer.pending.push(empty);
        writer.pending_bytes = 1;
        writer.encode_pending().unwrap();
        for _ in 0..5 {
            writer.write(&batch).unwrap();
        }
        assert!(writer.finish_counted().is_err());
    }
}
