//! TPC-DI data generation, byte-identical to DIGen 1.1.0 (PDGF v2.5).
//!
//! [`write_tpcdi`] writes the complete DIGen output tree: the files of every table with
//! their audit files, `Batch<n>_audit.csv`, `Generator_audit.csv` and `digen_report.txt`;
//! [`count_tpcdi`] generates the same tree and only counts it. The random-number and seeding
//! primitives, the generator machinery PDGF's tables need and the update engine are below them.
//! See `README.md` in this directory for what the port learnt about PDGF.

mod custmgmt;
mod dict;
mod dicts_gen;
mod finwire;
mod generate;
mod java;
mod market;
mod model;
mod permutation;
#[allow(dead_code)]
mod props_gen;
mod report;
#[allow(dead_code)]
pub(crate) mod rng;
mod schema_gen;
mod trade;
mod update;
mod watch;

use std::fs::{self, File};
use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::ops::AddAssign;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread;

use generate::{Value, World};
use model::{Props, TableDef};
use update::{Action, Upd};

/// DIGen's scale factors start at 3; PDGF is started with the scale factor times 1000.
pub(crate) const MIN_SCALE_FACTOR: u32 = 3;
const PDGF_SCALE_PER_DIGEN_SCALE: f64 = 1000.0;
const ROWS_PER_CHUNK: usize = 8192;
/// PDGF's `DEFAULT_LINESEPARATOR`: every DIGen output file uses CRLF.
const LINE_END: &[u8] = b"\r\n";
const AUDIT_HEADER: &str = "DataSet, BatchID ,Date , Attribute , Value, DValue";
const HR_BROKER_JOB_FIELD: usize = 5;
const HR_BROKER_JOB_ID: i64 = 314;

#[derive(Debug, thiserror::Error)]
pub(crate) enum TpcdiError {
    #[error("TPC-DI scale factor must be at least {MIN_SCALE_FACTOR}, got {0}")]
    ScaleFactor(u32),
    #[error("generation was cancelled")]
    Cancelled,
    #[error("TPC-DI generation failed: {0}")]
    Generate(String),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl From<&str> for TpcdiError {
    fn from(message: &str) -> Self {
        Self::Generate(message.to_owned())
    }
}

impl From<String> for TpcdiError {
    fn from(message: String) -> Self {
        Self::Generate(message)
    }
}

/// The generator threads and the flag that stops them.
#[derive(Clone, Copy)]
pub(crate) struct Workers<'a> {
    pub(crate) threads: usize,
    pub(crate) cancel: &'a AtomicBool,
}

/// Where a directory of the tree is written; no path generates and counts without writing.
/// Files go to the writer thread when there is one, so that generation does not wait for the
/// disk, and are written in place otherwise.
struct Dir {
    path: Option<PathBuf>,
    writer: Option<WriteQueue>,
    /// The number of files asked for each large Batch 1 table (see [`write_history_file`]).
    parts: Option<NonZeroUsize>,
}

/// A file for the writer thread: where it goes and its chunks in order.
type FileJob = (PathBuf, Vec<Vec<u8>>);

/// The most bytes of finished files that may wait for the writer thread. A file larger than
/// that waits until the queue is empty and is then queued alone, so the memory the writer
/// holds does not depend on how fast the disk is.
const QUEUED_BYTES: usize = 64 << 20;

/// The way to the writer thread.
#[derive(Clone)]
struct WriteQueue {
    jobs: mpsc::Sender<FileJob>,
    backlog: Arc<Backlog>,
}

/// The bytes of files sent to the writer thread and not yet written.
struct Backlog {
    queued: Mutex<usize>,
    written: Condvar,
}

impl WriteQueue {
    /// Hands a file to the writer thread, waiting while too many bytes are queued.
    fn submit(&self, path: PathBuf, chunks: Vec<Vec<u8>>) -> io::Result<()> {
        let bytes: usize = chunks.iter().map(Vec::len).sum();
        let mut queued = self
            .backlog
            .queued
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        while *queued > 0 && *queued + bytes > QUEUED_BYTES {
            queued = self
                .backlog
                .written
                .wait(queued)
                .unwrap_or_else(PoisonError::into_inner);
        }
        *queued += bytes;
        drop(queued);
        self.jobs
            .send((path, chunks))
            .map_err(|_| io::Error::other("the file writer stopped"))
    }
}

/// One file written for a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WrittenFile {
    /// Path relative to the output directory, `/`-separated (for example `Batch1/HR.csv`).
    pub(crate) path: String,
    /// Newline-terminated lines in the file.
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
    /// The table of a numbered part file, whose name does not say it.
    pub(crate) part_of: Option<&'static str>,
}

/// Counts the audit files keep, summed over chunks.
#[derive(Debug, Clone, Copy, Default)]
struct Counters {
    /// HR rows whose job code is the broker job.
    brokers: u64,
    /// Prospect rows that matched a customer.
    matched: u64,
    /// Prospect rows whose agency id was created in this batch.
    new: u64,
    /// The numbered counters of the `Customer`, `Account` and `CustomerMgmt` audits.
    counts: [i64; CM_COUNTERS],
}

/// The most counters any audit keeps (`CustomerMgmt`'s twelve).
const CM_COUNTERS: usize = 12;

impl AddAssign for Counters {
    fn add_assign(&mut self, other: Self) {
        self.brokers += other.brokers;
        self.matched += other.matched;
        self.new += other.new;
        for (mine, theirs) in self.counts.iter_mut().zip(other.counts) {
            *mine += theirs;
        }
    }
}

/// How a table appears in the output: its file extension and field delimiter.
struct Output {
    table: &'static TableDef,
    extension: &'static str,
    delimiter: u8,
}

const fn plain(table: &'static TableDef) -> Output {
    Output {
        table,
        extension: ".txt",
        delimiter: b'|',
    }
}

/// The tables written once, in Batch 1: they are generated row by row without updates.
fn batch1_outputs() -> [Output; 7] {
    [
        plain(&schema_gen::STATUS_TYPE),
        plain(&schema_gen::TAX_RATE),
        plain(&schema_gen::DATE),
        plain(&schema_gen::TIME),
        Output {
            table: &schema_gen::HR,
            extension: ".csv",
            delimiter: b',',
        },
        plain(&schema_gen::INDUSTRY),
        plain(&schema_gen::TRADE_TYPE),
    ]
}

/// Every table definition the ported tables read, `Customer` being only referenced.
fn definitions() -> [&'static TableDef; 18] {
    [
        &schema_gen::STATUS_TYPE,
        &schema_gen::TAX_RATE,
        &schema_gen::DATE,
        &schema_gen::TIME,
        &schema_gen::BATCH_DATE,
        &schema_gen::HR,
        &schema_gen::CUSTOMER_MGMT_HELPER,
        &schema_gen::CUSTOMER,
        &schema_gen::ACCOUNT,
        &schema_gen::PROSPECT,
        &schema_gen::INDUSTRY,
        &schema_gen::TRADE_TYPE,
        &schema_gen::FINWIRE_CMP,
        &schema_gen::FINWIRE_SEC,
        &schema_gen::FINWIRE_FIN,
        &schema_gen::DAILY_MARKET,
        &schema_gen::WATCH_HISTORY,
        &schema_gen::TRADE_SOURCE,
    ]
}

/// Writes the whole DIGen output tree under `out_dir`: every table's files and their audit
/// files in `Batch1`, `Batch2` and `Batch3`, then `Batch<n>_audit.csv`, `Generator_audit.csv`
/// and `digen_report.txt` (see [`report`] for how the report differs from DIGen's).
/// `digen_scale` is DIGen's `-sf`; `workers` sets the number of generator threads (the output
/// does not depend on it). `parts` above 1 splits each large Batch 1 table into that many files
/// (see [`write_history_file`]). Returns every file written, the report last.
pub(crate) fn write_tpcdi(
    out_dir: &Path,
    digen_scale: u32,
    parts: Option<NonZeroUsize>,
    workers: Workers<'_>,
) -> Result<Vec<WrittenFile>, TpcdiError> {
    generate_tree(Some(out_dir), digen_scale, parts, workers)
}

/// The files [`write_tpcdi`] would write with their line and byte counts, without writing any.
pub(crate) fn count_tpcdi(
    digen_scale: u32,
    workers: Workers<'_>,
) -> Result<Vec<WrittenFile>, TpcdiError> {
    generate_tree(None, digen_scale, None, workers)
}

fn generate_tree(
    out_dir: Option<&Path>,
    digen_scale: u32,
    parts: Option<NonZeroUsize>,
    workers: Workers<'_>,
) -> Result<Vec<WrittenFile>, TpcdiError> {
    let start_millis = report::now_millis();
    if digen_scale < MIN_SCALE_FACTOR {
        return Err(TpcdiError::ScaleFactor(digen_scale));
    }
    let props = Props::new(f64::from(digen_scale) * PDGF_SCALE_PER_DIGEN_SCALE);
    let (mut written, customer_mgmt_actions) = write_tables(out_dir, &props, parts, workers)?;
    for batch in 1..=report::BATCHES {
        written.push(write_root_file(
            out_dir,
            &format!("Batch{batch}_audit.csv"),
            report::batch_audit(&props, batch),
        )?);
    }
    written.push(write_root_file(
        out_dir,
        "Generator_audit.csv",
        report::generator_audit(&props),
    )?);
    let records = report::batch_records(&written, customer_mgmt_actions);
    let run = report::RunInfo {
        digen_scale,
        out_dir: &out_dir.map(|dir| dir.to_string_lossy()).unwrap_or_default(),
        threads: workers.threads,
        start_millis,
        end_millis: report::now_millis(),
    };
    written.push(write_root_file(
        out_dir,
        "digen_report.txt",
        report::digen_report(&run, &records),
    )?);
    Ok(written)
}

/// The table files and their audits, and the number of `CustomerMgmt` actions (the records its
/// audit counts). The files are written by a thread of their own while the next ones are
/// generated.
fn write_tables(
    out_dir: Option<&Path>,
    props: &Props,
    parts: Option<NonZeroUsize>,
    workers: Workers<'_>,
) -> Result<(Vec<WrittenFile>, u64), TpcdiError> {
    if out_dir.is_none() {
        return generate_tables(None, props, parts, workers, None);
    }
    thread::scope(|scope| {
        let (jobs, incoming) = mpsc::channel();
        let queue = WriteQueue {
            jobs,
            backlog: Arc::new(Backlog {
                queued: Mutex::new(0),
                written: Condvar::new(),
            }),
        };
        let backlog = Arc::clone(&queue.backlog);
        let writer = scope.spawn(move || drain_files(&incoming, &backlog));
        let generated = generate_tables(out_dir, props, parts, workers, Some(queue));
        let written = writer
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("the file writer panicked")));
        let tables = generated?;
        written?;
        Ok(tables)
    })
}

/// Writes the files it is sent; after a failure it still takes the rest, so that generation
/// never blocks on a writer that stopped, and reports the first error.
fn drain_files(incoming: &Receiver<FileJob>, backlog: &Backlog) -> io::Result<()> {
    let mut failure = None;
    for (path, chunks) in incoming {
        let bytes: usize = chunks.iter().map(Vec::len).sum();
        if failure.is_none()
            && let Err(error) = write_chunks(&path, &chunks)
        {
            failure = Some(error);
        }
        drop(chunks);
        *backlog
            .queued
            .lock()
            .unwrap_or_else(PoisonError::into_inner) -= bytes;
        backlog.written.notify_all();
    }
    failure.map_or(Ok(()), Err)
}

fn write_chunks(path: &Path, chunks: &[Vec<u8>]) -> io::Result<()> {
    let mut file = File::create(path)?;
    for chunk in chunks {
        file.write_all(chunk)?;
    }
    Ok(())
}

fn generate_tables(
    out_dir: Option<&Path>,
    props: &Props,
    parts: Option<NonZeroUsize>,
    workers: Workers<'_>,
    writer: Option<WriteQueue>,
) -> Result<(Vec<WrittenFile>, u64), TpcdiError> {
    let world = World::new(&definitions(), props)?;
    let mut written = Vec::new();
    let batch_dir = |batch: usize| -> Result<Dir, TpcdiError> {
        let Some(root) = out_dir else {
            return Ok(Dir {
                path: None,
                writer: None,
                parts,
            });
        };
        let dir = root.join(format!("Batch{batch}"));
        fs::create_dir_all(&dir)?;
        Ok(Dir {
            path: Some(dir),
            writer: writer.clone(),
            parts,
        })
    };
    for output in batch1_outputs() {
        let table = world
            .table(output.table.name)
            .ok_or("table was not prepared")?;
        let ids: Vec<i64> = (0..table.rows).collect();
        let (chunks, counters) = run_chunks(ids.len(), workers, |range, bytes| {
            let mut values = Vec::with_capacity(table.field_count());
            let mut counters = Counters::default();
            for &id in &ids[range] {
                table.row(&world, id, &mut values)?;
                if output.table.name == "HR"
                    && values[HR_BROKER_JOB_FIELD] == Value::Long(HR_BROKER_JOB_ID)
                {
                    counters.brokers += 1;
                }
                encode(&values, output.delimiter, bytes);
            }
            Ok(counters)
        })?;
        let name = table.name;
        let dir = batch_dir(1)?;
        written.push(write_file(
            &dir,
            1,
            &format!("{name}{}", output.extension),
            chunks,
        )?);
        let mut audit = format!("{AUDIT_HEADER}\r\n");
        if name == "HR" {
            audit.push_str(&format!(
                "DimBroker,1,,HR_BROKERS,{},\r\n",
                counters.brokers
            ));
        }
        written.push(write_file(
            &dir,
            1,
            &format!("{name}_audit.csv"),
            vec![audit.into_bytes()],
        )?);
    }
    write_batch_dates(&world, &batch_dir, &mut written)?;
    write_prospect(&world, &batch_dir, workers, &mut written)?;
    let customer_mgmt_actions =
        write_customer_mgmt(&world, props, &batch_dir, workers, &mut written)?;
    write_customer_account(&world, props, &batch_dir, workers, &mut written)?;
    finwire::write_finwire(&world, &batch_dir, workers, &mut written)?;
    market::write_daily_market(&world, props, &batch_dir, workers, &mut written)?;
    watch::write_watch_history(&world, props, &batch_dir, workers, &mut written)?;
    trade::write_trade_source(&world, props, &batch_dir, workers, &mut written)?;
    Ok((written, customer_mgmt_actions))
}

fn encode(values: &[Value], delimiter: u8, out: &mut Vec<u8>) {
    for (i, value) in values.iter().enumerate() {
        if i > 0 {
            out.push(delimiter);
        }
        value.write_to(out);
    }
    out.extend_from_slice(LINE_END);
}

/// `BatchDate.txt` of each batch: the one row the update creates.
fn write_batch_dates(
    world: &World,
    batch_dir: &dyn Fn(usize) -> Result<Dir, TpcdiError>,
    written: &mut Vec<WrittenFile>,
) -> Result<(), TpcdiError> {
    let table = world
        .table("BatchDate")
        .ok_or("BatchDate was not prepared")?;
    let ubb = table.update_blackbox().ok_or("BatchDate has no updates")?;
    for update in 0..=ubb.last_update_id() {
        let mut bytes = Vec::new();
        let mut values = Vec::new();
        for index in 0..ubb.new_ids_count(update) {
            let upd = Upd {
                id: ubb.new_id(update, index),
                action: Action::New,
                update_id: update,
                field_update_ids: Some(vec![update; table.field_count()]),
                ca_action: None,
                rows_this_update: 0,
            };
            table.update_row(world, &upd, index, &mut values)?;
            encode(&values, b'|', &mut bytes);
        }
        let batch = update as usize + 1;
        written.push(write_file(
            &batch_dir(batch)?,
            batch,
            "BatchDate.txt",
            vec![bytes],
        )?);
    }
    Ok(())
}

/// `Prospect.csv` of each batch is a full dump of the table as of that update (ids that
/// are deleted by the next update are already left out), with its audit counters.
fn write_prospect(
    world: &World,
    batch_dir: &dyn Fn(usize) -> Result<Dir, TpcdiError>,
    workers: Workers<'_>,
    written: &mut Vec<WrittenFile>,
) -> Result<(), TpcdiError> {
    let table = world.table("Prospect").ok_or("Prospect was not prepared")?;
    let ubb = table.update_blackbox().ok_or("Prospect has no updates")?;
    for update in 0..=ubb.last_update_id() {
        let ids: Vec<i64> = (0..=ubb.max_id(update))
            .filter(|&id| !ubb.is_already_deleted(id, update))
            .collect();
        let (chunks, counters) = run_chunks(ids.len(), workers, |range, bytes| {
            let mut values = Vec::with_capacity(table.field_count());
            let mut counters = Counters::default();
            for row in range {
                let mut upd = ubb.update_of(ids[row], update)?;
                upd.field_update_ids = Some(ubb.field_update_ids(&upd)?);
                let info = table.update_row(world, &upd, row as i64, &mut values)?;
                counters.matched += u64::from(info.matched);
                counters.new += u64::from(
                    upd.field_update_ids
                        .as_ref()
                        .is_some_and(|f| f[0] == update),
                );
                encode(&values, b',', bytes);
            }
            Ok(counters)
        })?;
        let batch = update as usize + 1;
        let dir = batch_dir(batch)?;
        written.push(write_file(&dir, batch, "Prospect.csv", chunks)?);
        let records = ids.len();
        let mut audit = format!("{AUDIT_HEADER}\r\n");
        for (attribute, value) in [
            ("P_C_MATCHING", counters.matched),
            ("P_RECORDS", records as u64),
            ("P_NEW", counters.new),
        ] {
            audit.push_str(&format!("Prospect,{batch},,{attribute},{value},\r\n"));
        }
        written.push(write_file(
            &dir,
            batch,
            "Prospect_audit.csv",
            vec![audit.into_bytes()],
        )?);
    }
    Ok(())
}

/// `Batch1/CustomerMgmt.xml`: every action of the historical load as one XML document, and
/// its audit file.
fn write_customer_mgmt(
    world: &World,
    props: &Props,
    batch_dir: &dyn Fn(usize) -> Result<Dir, TpcdiError>,
    workers: Workers<'_>,
    written: &mut Vec<WrittenFile>,
) -> Result<u64, TpcdiError> {
    let helper = world
        .table("CustomerMgmtHelper")
        .and_then(|t| t.update_blackbox())
        .ok_or("CustomerMgmtHelper was not prepared")?;
    let steps = custmgmt::plan(world, helper.last_update_id())?;
    let layout = custmgmt::Layout::new(world)?;
    // The audit file is opened once, for update 0, so every row is judged against the first
    // batch date.
    let batch_date = props.first_batch_date_start as i64;
    let (mut chunks, counters) = run_chunks(steps.len(), workers, |range, bytes| {
        let mut counters = Counters::default();
        for step in &steps[range] {
            let facts = layout.write_step(world, step, bytes)?;
            count_customer_mgmt(&mut counters.counts, &facts, batch_date);
        }
        Ok(counters)
    })?;
    chunks.insert(0, custmgmt::XML_HEADER.as_bytes().to_vec());
    chunks.push(custmgmt::XML_FOOTER.as_bytes().to_vec());
    let dir = batch_dir(1)?;
    written.push(write_file(&dir, 1, "CustomerMgmt.xml", chunks)?);
    let c = &counters.counts;
    let mut audit = format!("{AUDIT_HEADER}\r\n");
    for (set, attribute, value) in [
        ("DimAccount", "CA_ADDACCT", c[1]),
        ("DimAccount", "CA_CLOSEACCT", c[2]),
        ("DimAccount", "CA_UPDACCT", c[3]),
        ("DimAccount", "CA_ID_HIST", -1),
        ("DimCustomer", "C_NEW", c[5]),
        ("DimCustomer", "C_UPDCUST", c[6]),
        ("DimCustomer", "C_ID_HIST", 0),
        ("DimCustomer", "C_INACT", c[8]),
        ("DimCustomer", "C_DOB_TO", c[9]),
        ("DimCustomer", "C_DOB_TY", c[10]),
        ("DimCustomer", "C_TIER_INV", c[11]),
    ] {
        audit.push_str(&format!("{set},1,,{attribute},{value},\r\n"));
    }
    written.push(write_file(
        &dir,
        1,
        "CustomerMgmt_audit.csv",
        vec![audit.into_bytes()],
    )?);
    Ok(c[0] as u64)
}

/// The `CustomerMgmt` audit counters one row adds to (numbered as in the audit definition).
fn count_customer_mgmt(counts: &mut [i64; CM_COUNTERS], facts: &custmgmt::StepFacts, batch: i64) {
    counts[0] += 1;
    let slot = match facts.action_label.as_str() {
        "ADDACCT" => 1,
        "CLOSEACCT" => 2,
        "UPDACCT" => 3,
        "NEW" => 5,
        "UPDCUST" => 6,
        "INACT" => 8,
        _ => 0,
    };
    if slot > 0 {
        counts[slot] += 1;
    }
    if let Some(dob) = facts.dob {
        count_dob(counts, 9, dob, batch);
    }
    if let Some(tier) = facts.tier {
        counts[11] += i64::from(!matches!(tier, Some(1..=3)));
    }
}

/// Counts a birth date against the batch date: more than a century before it goes to
/// `slot`, after it to `slot + 1`.
fn count_dob(counts: &mut [i64], slot: usize, dob: i64, batch: i64) {
    if dob < batch - ONE_CENTURY_MILLIS {
        counts[slot] += 1;
    } else if dob > batch {
        counts[slot + 1] += 1;
    }
}

/// PDGF's `Constants.ONE_CENTURY_IN_MS`.
const ONE_CENTURY_MILLIS: i64 = 3_155_760_000_000;

/// `Customer.txt` and `Account.txt` of batches 2 and 3, with their audit files. Each batch
/// is one update of the table, its new, changed and deleted rows shuffled by the update's
/// own permutation.
fn write_customer_account(
    world: &World,
    props: &Props,
    batch_dir: &dyn Fn(usize) -> Result<Dir, TpcdiError>,
    workers: Workers<'_>,
    written: &mut Vec<WrittenFile>,
) -> Result<(), TpcdiError> {
    let historical_updates = world
        .table("CustomerMgmtHelper")
        .and_then(|t| t.update_blackbox())
        .ok_or("CustomerMgmtHelper was not prepared")?
        .last_update_id();
    for name in ["Customer", "Account"] {
        let table = world.table(name).ok_or("table was not prepared")?;
        let ubb = table.update_blackbox().ok_or("table has no updates")?;
        for update in historical_updates + 1..=ubb.last_update_id() {
            let rows = ubb.rows_in_update(update);
            let (new, changed) = (ubb.new_ids_count(update), ubb.changed_ids_count(update));
            // Which id each row of the file is: new ids in the order their rows appear.
            let mut rows_of = Vec::with_capacity(rows as usize);
            let mut next_new = 0;
            for row in 0..rows {
                let slot = ubb.line_slot(update, row);
                rows_of.push(if slot < new {
                    next_new += 1;
                    (Action::New, ubb.new_id(update, next_new - 1))
                } else if slot < new + changed {
                    (Action::Change, ubb.changed_id(update, slot - new))
                } else {
                    (Action::Delete, ubb.deleted_id(update, slot - new - changed))
                });
            }
            let (chunks, counters) = run_chunks(rows_of.len(), workers, |range, bytes| {
                let mut values = Vec::with_capacity(table.field_count());
                let mut counters = Counters::default();
                for row in range {
                    let (action, id) = rows_of[row];
                    let mut upd = ubb.update_of(id, update)?;
                    debug_assert_eq!((upd.action, upd.update_id), (action, update));
                    upd.field_update_ids = Some(ubb.field_update_ids(&upd)?);
                    upd.rows_this_update = rows;
                    if name == "Account" {
                        upd.ca_action = Some(update::CaAction::of_account(action));
                    }
                    table.update_row(world, &upd, row as i64, &mut values)?;
                    let batch_date = props.first_batch_date_start as i64
                        + i64::from(update) * java::MILLIS_PER_DAY;
                    if name == "Customer" {
                        count_customer(&mut counters.counts, &values, batch_date);
                    } else {
                        count_account(&mut counters.counts, &values);
                    }
                    encode(&values, b'|', bytes);
                }
                Ok(counters)
            })?;
            let batch = (update + 1 - historical_updates) as usize;
            let dir = batch_dir(batch)?;
            written.push(write_file(&dir, batch, &format!("{name}.txt"), chunks)?);
            let c = &counters.counts;
            let lines: Vec<(&str, &str, i64)> = if name == "Customer" {
                vec![
                    ("DimCustomer", "C_NEW", c[1]),
                    ("DimCustomer", "C_UPDCUST", c[2]),
                    ("DimCustomer", "C_ID_HIST", 0),
                    ("DimCustomer", "C_INACT", c[4]),
                    ("DimCustomer", "C_DOB_TO", c[5]),
                    ("DimCustomer", "C_DOB_TY", c[6]),
                    ("DimCustomer", "C_TIER_INV", c[7]),
                ]
            } else {
                vec![
                    ("DimAccount", "CA_ADDACCT", c[1]),
                    ("DimAccount", "CA_CLOSEACCT", c[2]),
                    ("DimAccount", "CA_UPDACCT", c[3]),
                    ("DimAccount", "CA_ID_HIST", -1),
                ]
            };
            let mut audit = format!("{AUDIT_HEADER}\r\n");
            for (set, attribute, value) in lines {
                audit.push_str(&format!("{set},{batch},,{attribute},{value},\r\n"));
            }
            written.push(write_file(
                &dir,
                batch,
                &format!("{name}_audit.csv"),
                vec![audit.into_bytes()],
            )?);
        }
    }
    Ok(())
}

/// The `Customer` audit counters one row of `Customer.txt` adds to.
fn count_customer(counts: &mut [i64; CM_COUNTERS], values: &[Value], batch: i64) {
    let text = |i: usize| match &values[i] {
        Value::Text(t) => t.as_str(),
        _ => "",
    };
    counts[0] += 1;
    let inactive = text(4) == "INAC";
    match text(0) {
        "I" => counts[1] += 1,
        "U" if !inactive => counts[2] += 1,
        _ => {}
    }
    counts[4] += i64::from(inactive);
    if let Some(dob) = values[10].millis() {
        count_dob(counts, 5, dob, batch);
    }
    let tier = values[9].to_text().and_then(|t| t.parse::<i64>().ok());
    counts[7] += i64::from(!matches!(tier, Some(1..=3)));
}

/// The `Account` audit counters one row of `Account.txt` adds to.
fn count_account(counts: &mut [i64; CM_COUNTERS], values: &[Value]) {
    let text = |i: usize| match &values[i] {
        Value::Text(t) => t.as_str(),
        _ => "",
    };
    counts[0] += 1;
    match (text(0), text(7)) {
        ("I", _) => counts[1] += 1,
        ("U", "INAC") => counts[2] += 1,
        ("U", "ACTV") => counts[3] += 1,
        _ => {}
    }
}

/// Runs `work` over `count` items in chunks across `workers` workers. `work` appends the
/// encoded rows of its item range to the buffer; chunks come back in item order, with the
/// counters summed.
fn run_chunks<F>(
    count: usize,
    workers: Workers<'_>,
    work: F,
) -> Result<(Vec<Vec<u8>>, Counters), TpcdiError>
where
    F: Fn(std::ops::Range<usize>, &mut Vec<u8>) -> Result<Counters, String> + Sync,
{
    let (mut outputs, total) =
        run_chunks_n(count, workers, 1, |range, outs| work(range, &mut outs[0]))?;
    Ok((outputs.swap_remove(0), total))
}

/// The chunks of each output file, in item order.
type OutputChunks = Vec<Vec<Vec<u8>>>;

/// [`run_chunks`] for work that writes several files at once: `work` gets one buffer per
/// output, and the result holds each output's chunks in item order.
fn run_chunks_n<C, F>(
    count: usize,
    workers: Workers<'_>,
    outputs: usize,
    work: F,
) -> Result<(OutputChunks, C), TpcdiError>
where
    C: Default + AddAssign + Send,
    F: Fn(std::ops::Range<usize>, &mut [Vec<u8>]) -> Result<C, String> + Sync,
{
    let chunks = run_tasks(count.div_ceil(ROWS_PER_CHUNK), workers, |index| {
        let first = index * ROWS_PER_CHUNK;
        let mut bytes = vec![Vec::new(); outputs];
        let counters = work(first..(first + ROWS_PER_CHUNK).min(count), &mut bytes)?;
        Ok((bytes, counters))
    })?;
    let mut total = C::default();
    let mut files: OutputChunks = vec![Vec::with_capacity(chunks.len()); outputs];
    for (bytes, counters) in chunks {
        total += counters;
        for (file, chunk) in files.iter_mut().zip(bytes) {
            file.push(chunk);
        }
    }
    Ok((files, total))
}

/// The chunks and summed counters of one file.
type FileChunks = (Vec<Vec<u8>>, Counters);

/// [`run_chunks`] for several files at once, so that files too small to fill every worker
/// still keep them busy: `sizes` is the number of items of each file and `work` appends the
/// encoded rows of one file's item range to the buffer.
fn run_files<F>(
    sizes: &[usize],
    workers: Workers<'_>,
    work: F,
) -> Result<Vec<FileChunks>, TpcdiError>
where
    F: Fn(usize, std::ops::Range<usize>, &mut Vec<u8>) -> Result<Counters, String> + Sync,
{
    let tasks: Vec<(usize, usize)> = sizes
        .iter()
        .enumerate()
        .flat_map(|(file, &count)| {
            (0..count.div_ceil(ROWS_PER_CHUNK)).map(move |chunk| (file, chunk))
        })
        .collect();
    let chunks = run_tasks(tasks.len(), workers, |task| {
        let (file, chunk) = tasks[task];
        let first = chunk * ROWS_PER_CHUNK;
        let mut bytes = Vec::new();
        let counters = work(
            file,
            first..(first + ROWS_PER_CHUNK).min(sizes[file]),
            &mut bytes,
        )?;
        Ok((bytes, counters))
    })?;
    let mut files: Vec<FileChunks> = sizes
        .iter()
        .map(|_| (Vec::new(), Counters::default()))
        .collect();
    for (&(file, _), (bytes, counters)) in tasks.iter().zip(chunks) {
        files[file].0.push(bytes);
        files[file].1 += counters;
    }
    Ok(files)
}

/// Runs `count` tasks across the workers, handing them out in order; the results come back in
/// task order.
fn run_tasks<T, F>(count: usize, workers: Workers<'_>, task: F) -> Result<Vec<T>, TpcdiError>
where
    T: Send,
    F: Fn(usize) -> Result<T, String> + Sync,
{
    let next = AtomicUsize::new(0);
    let cancel = workers.cancel;
    let threads = workers.threads.clamp(1, count.max(1));
    let results: Vec<Result<Vec<(usize, T)>, String>> = thread::scope(|scope| {
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                scope.spawn(|| {
                    let mut done = Vec::new();
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        if index >= count || cancel.load(Ordering::Relaxed) {
                            return Ok(done);
                        }
                        done.push((index, task(index)?));
                    }
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| Err("generator thread panicked".to_owned()))
            })
            .collect()
    });
    if cancel.load(Ordering::Relaxed) {
        return Err(TpcdiError::Cancelled);
    }
    let mut all = Vec::with_capacity(count);
    for result in results {
        all.extend(result?);
    }
    all.sort_unstable_by_key(|(index, _)| *index);
    Ok(all.into_iter().map(|(_, result)| result).collect())
}

fn write_file(
    dir: &Dir,
    batch: usize,
    name: &str,
    chunks: Vec<Vec<u8>>,
) -> Result<WrittenFile, TpcdiError> {
    write_at(dir, name, format!("Batch{batch}/{name}"), chunks)
}

/// Writes the `.txt` file of one of the six large row tables (`Trade`, `TradeHistory`,
/// `CashTransaction`, `HoldingHistory`, `WatchHistory`, `DailyMarket`). In Batch 1, when more
/// than one part is asked for, the file is `<table>_00.txt`, `<table>_01.txt`, ... instead:
/// consecutive whole records of near-equal bytes, which concatenate to the plain file.
fn write_history_file(
    dir: &Dir,
    batch: usize,
    table: &'static str,
    chunks: Vec<Vec<u8>>,
    written: &mut Vec<WrittenFile>,
) -> Result<(), TpcdiError> {
    let plain = format!("{table}.txt");
    if batch != 1 {
        written.push(write_file(dir, batch, &plain, chunks)?);
        return Ok(());
    }
    if let Some(root) = &dir.path {
        remove_part_files(root, table);
    }
    let parts = dir.parts.map_or(1, NonZeroUsize::get);
    if parts == 1 {
        written.push(write_file(dir, batch, &plain, chunks)?);
        return Ok(());
    }
    // The plain file of an earlier run must not be read beside the parts.
    if let Some(root) = &dir.path
        && let Err(error) = fs::remove_file(root.join(&plain))
        && error.kind() != io::ErrorKind::NotFound
    {
        return Err(error.into());
    }
    let files = split_records(chunks, parts);
    let width = (files.len() - 1).to_string().len().max(2);
    for (index, chunks) in files.into_iter().enumerate() {
        let name = format!("{table}_{index:0width$}.txt");
        let mut file = write_file(dir, batch, &name, chunks)?;
        file.part_of = Some(table);
        written.push(file);
    }
    Ok(())
}

/// Removes the numbered part files of a table left by an earlier run.
fn remove_part_files(dir: &Path, table: &str) {
    // The number of digits depends on the number of parts of that run.
    for width in 2..=9 {
        for index in 0.. {
            if fs::remove_file(dir.join(format!("{table}_{index:0width$}.txt"))).is_err() {
                break;
            }
        }
    }
}

/// Cuts a file's chunks into at most `parts` files of consecutive whole lines: part `n` ends at
/// the first line end at or after `n / parts` of the bytes that follows the previous cut. No
/// part is empty, so there are fewer files than `parts` when there are too few lines.
fn split_records(chunks: Vec<Vec<u8>>, parts: usize) -> Vec<Vec<Vec<u8>>> {
    let total: usize = chunks.iter().map(Vec::len).sum();
    let target = |n: usize| (total as u128 * n as u128 / parts as u128) as usize;
    let mut files = Vec::new();
    let mut current = Vec::new();
    // Bytes in the files and chunks before `chunk`.
    let mut before = 0;
    let mut cuts = 1;
    for mut chunk in chunks {
        while cuts < parts && !chunk.is_empty() && before + chunk.len() >= target(cuts) {
            let from = target(cuts).saturating_sub(before + 1);
            let Some(newline) = chunk[from..].iter().position(|&byte| byte == b'\n') else {
                break;
            };
            let rest = chunk.split_off(from + newline + 1);
            before += chunk.len();
            current.push(std::mem::replace(&mut chunk, rest));
            files.push(std::mem::take(&mut current));
            cuts += 1;
        }
        if !chunk.is_empty() {
            before += chunk.len();
            current.push(chunk);
        }
    }
    if !current.is_empty() || files.is_empty() {
        files.push(current);
    }
    files
}

/// A file directly under the output directory.
fn write_root_file(
    out_dir: Option<&Path>,
    name: &str,
    bytes: Vec<u8>,
) -> Result<WrittenFile, TpcdiError> {
    let dir = Dir {
        path: out_dir.map(Path::to_path_buf),
        writer: None,
        parts: None,
    };
    write_at(&dir, name, name.to_owned(), vec![bytes])
}

fn write_at(
    dir: &Dir,
    name: &str,
    path: String,
    chunks: Vec<Vec<u8>>,
) -> Result<WrittenFile, TpcdiError> {
    let (mut rows, mut bytes) = (0u64, 0u64);
    let mut last = b'\n';
    for chunk in &chunks {
        rows += chunk.iter().filter(|&&b| b == b'\n').count() as u64;
        bytes += chunk.len() as u64;
        if let Some(&b) = chunk.last() {
            last = b;
        }
    }
    // A last line without a line end still counts as a row (the XML files end that way).
    rows += u64::from(last != b'\n');
    if let Some(root) = &dir.path {
        let target = root.join(name);
        match &dir.writer {
            Some(writer) => writer.submit(target, chunks)?,
            None => write_chunks(&target, &chunks)?,
        }
    }
    Ok(WrittenFile {
        path,
        rows,
        bytes,
        part_of: None,
    })
}

#[cfg(test)]
mod tests;
