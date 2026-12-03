//! TPC-DI data generation, byte-identical to DIGen 1.1.0 (PDGF v2.5).
//!
//! Built so far: the random-number and seeding primitives, the generator machinery PDGF's
//! tables need, the update engine, and the files of `HR`, `Date`, `Time`, `Industry`,
//! `StatusType`, `TaxRate` and `TradeType` (Batch 1) and of `Prospect` and `BatchDate`
//! (batches 1 to 3), each with its audit file where DIGen writes one. Nothing here is wired
//! to the public API or the Python package yet, so the dead-code allowance below is
//! temporary.
//! See `README.md` in this directory for what the port learnt about PDGF.
#![allow(dead_code)]

mod dict;
mod dicts_gen;
mod generate;
mod java;
mod model;
mod permutation;
mod props_gen;
pub(crate) mod rng;
mod schema_gen;
mod update;

use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::ops::AddAssign;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use generate::{Value, World};
use model::{Props, TableDef};
use update::{Action, Upd};

/// DIGen's scale factors start at 3; PDGF is started with the scale factor times 1000.
const MIN_SCALE_FACTOR: u32 = 3;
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

/// One file written for a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WrittenFile {
    /// Path relative to the output directory, `/`-separated (for example `Batch1/HR.csv`).
    pub(crate) path: String,
    /// Newline-terminated lines in the file.
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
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
}

impl AddAssign for Counters {
    fn add_assign(&mut self, other: Self) {
        self.brokers += other.brokers;
        self.matched += other.matched;
        self.new += other.new;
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
fn definitions() -> [&'static TableDef; 10] {
    [
        &schema_gen::STATUS_TYPE,
        &schema_gen::TAX_RATE,
        &schema_gen::DATE,
        &schema_gen::TIME,
        &schema_gen::BATCH_DATE,
        &schema_gen::HR,
        &schema_gen::CUSTOMER,
        &schema_gen::PROSPECT,
        &schema_gen::INDUSTRY,
        &schema_gen::TRADE_TYPE,
    ]
}

/// Writes the files of the ported tables under `out_dir`: the Batch 1 reference tables and
/// `HR`, and `Prospect` and `BatchDate` for batches 1 to 3, each with its audit file where
/// DIGen writes one. `digen_scale` is DIGen's `-sf`; `threads` is the number of generator
/// threads (the output does not depend on it).
pub(crate) fn write_files(
    out_dir: &Path,
    digen_scale: u32,
    threads: usize,
) -> Result<Vec<WrittenFile>, TpcdiError> {
    if digen_scale < MIN_SCALE_FACTOR {
        return Err(TpcdiError::ScaleFactor(digen_scale));
    }
    let props = Props::new(f64::from(digen_scale) * PDGF_SCALE_PER_DIGEN_SCALE);
    let world = World::new(&definitions(), &props)?;
    let mut written = Vec::new();
    let batch_dir = |batch: usize| -> Result<std::path::PathBuf, TpcdiError> {
        let dir = out_dir.join(format!("Batch{batch}"));
        fs::create_dir_all(&dir)?;
        Ok(dir)
    };
    for output in batch1_outputs() {
        let table = world
            .table(output.table.name)
            .ok_or("table was not prepared")?;
        let ids: Vec<i64> = (0..table.rows).collect();
        let (chunks, counters) = run_chunks(ids.len(), threads, |range, bytes| {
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
            &chunks,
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
            &[audit.into_bytes()],
        )?);
    }
    write_batch_dates(&world, &batch_dir, &mut written)?;
    write_prospect(&world, &batch_dir, threads, &mut written)?;
    Ok(written)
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
    batch_dir: &dyn Fn(usize) -> Result<std::path::PathBuf, TpcdiError>,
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
            };
            table.update_row(world, &upd, index, &mut values)?;
            encode(&values, b'|', &mut bytes);
        }
        let batch = update as usize + 1;
        written.push(write_file(
            &batch_dir(batch)?,
            batch,
            "BatchDate.txt",
            &[bytes],
        )?);
    }
    Ok(())
}

/// `Prospect.csv` of each batch is a full dump of the table as of that update (ids that
/// are deleted by the next update are already left out), with its audit counters.
fn write_prospect(
    world: &World,
    batch_dir: &dyn Fn(usize) -> Result<std::path::PathBuf, TpcdiError>,
    threads: usize,
    written: &mut Vec<WrittenFile>,
) -> Result<(), TpcdiError> {
    let table = world.table("Prospect").ok_or("Prospect was not prepared")?;
    let ubb = table.update_blackbox().ok_or("Prospect has no updates")?;
    for update in 0..=ubb.last_update_id() {
        let ids: Vec<i64> = (0..=ubb.max_id(update))
            .filter(|&id| !ubb.is_already_deleted(id, update))
            .collect();
        let (chunks, counters) = run_chunks(ids.len(), threads, |range, bytes| {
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
        written.push(write_file(&dir, batch, "Prospect.csv", &chunks)?);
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
            &[audit.into_bytes()],
        )?);
    }
    Ok(())
}

/// Runs `work` over `count` items in chunks across `threads` threads. `work` appends the
/// encoded rows of its item range to the buffer; chunks come back in item order, with the
/// counters summed.
fn run_chunks<F>(
    count: usize,
    threads: usize,
    work: F,
) -> Result<(Vec<Vec<u8>>, Counters), TpcdiError>
where
    F: Fn(std::ops::Range<usize>, &mut Vec<u8>) -> Result<Counters, String> + Sync,
{
    type Chunk = (usize, Vec<u8>, Counters);
    let chunk_count = count.div_ceil(ROWS_PER_CHUNK);
    let next = AtomicUsize::new(0);
    let workers = threads.clamp(1, chunk_count.max(1));
    let results: Vec<Result<Vec<Chunk>, String>> = thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut done = Vec::new();
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        if index >= chunk_count {
                            return Ok(done);
                        }
                        let first = index * ROWS_PER_CHUNK;
                        let mut bytes = Vec::new();
                        let counters =
                            work(first..(first + ROWS_PER_CHUNK).min(count), &mut bytes)?;
                        done.push((index, bytes, counters));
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
    let mut all = Vec::with_capacity(chunk_count);
    for result in results {
        all.extend(result?);
    }
    all.sort_unstable_by_key(|(index, ..)| *index);
    let mut total = Counters::default();
    for (.., counters) in &all {
        total += *counters;
    }
    Ok((all.into_iter().map(|(_, bytes, _)| bytes).collect(), total))
}

fn write_file(
    dir: &Path,
    batch: usize,
    name: &str,
    chunks: &[Vec<u8>],
) -> Result<WrittenFile, TpcdiError> {
    let mut writer = BufWriter::new(File::create(dir.join(name))?);
    let (mut rows, mut bytes) = (0u64, 0u64);
    for chunk in chunks {
        writer.write_all(chunk)?;
        rows += chunk.iter().filter(|&&b| b == b'\n').count() as u64;
        bytes += chunk.len() as u64;
    }
    writer.flush()?;
    Ok(WrittenFile {
        path: format!("Batch{batch}/{name}"),
        rows,
        bytes,
    })
}

#[cfg(test)]
mod tests;
