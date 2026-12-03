//! TPC-DI data generation, byte-identical to DIGen 1.1.0 (PDGF v2.5).
//!
//! Built so far: the random-number and seeding primitives, the generator machinery PDGF's
//! reference tables need, and the Batch 1 files of the tables that are generated row by
//! row without the update engine: `HR`, `Date`, `Time`, `Industry`, `StatusType`,
//! `TaxRate` and `TradeType`, each with its audit file. Nothing here is wired to the public
//! API or the Python package yet, so the dead-code allowance below is temporary.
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

use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use generate::{PreparedTable, Value};
use model::{Props, TableDef};

/// DIGen's scale factors start at 3; PDGF is started with the scale factor times 1000.
const MIN_SCALE_FACTOR: u32 = 3;
const PDGF_SCALE_PER_DIGEN_SCALE: f64 = 1000.0;
const ROWS_PER_CHUNK: i64 = 8192;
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

/// One generated chunk of rows: its index, the encoded lines, and its broker-job count.
type Chunk = (usize, Vec<u8>, u64);

/// One file written for a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WrittenFile {
    /// Path relative to the output directory, `/`-separated (for example `Batch1/HR.csv`).
    pub(crate) path: String,
    /// Newline-terminated lines in the file.
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
}

/// How a table appears in the output: its file extension, field delimiter, and whether its
/// audit file also counts brokers.
struct Output {
    table: &'static TableDef,
    extension: &'static str,
    delimiter: u8,
    counts_brokers: bool,
}

const fn plain(table: &'static TableDef) -> Output {
    Output {
        table,
        extension: ".txt",
        delimiter: b'|',
        counts_brokers: false,
    }
}

/// The Batch 1 tables ported so far, in schema order.
fn outputs() -> [Output; 7] {
    [
        plain(&schema_gen::STATUS_TYPE),
        plain(&schema_gen::TAX_RATE),
        plain(&schema_gen::DATE),
        plain(&schema_gen::TIME),
        Output {
            table: &schema_gen::HR,
            extension: ".csv",
            delimiter: b',',
            counts_brokers: true,
        },
        plain(&schema_gen::INDUSTRY),
        plain(&schema_gen::TRADE_TYPE),
    ]
}

/// Writes the Batch 1 files of the ported tables, and their audit files, under
/// `out_dir/Batch1/`. `digen_scale` is DIGen's `-sf`; `threads` is the number of
/// generator threads (the output does not depend on it).
pub(crate) fn write_batch1_reference(
    out_dir: &Path,
    digen_scale: u32,
    threads: usize,
) -> Result<Vec<WrittenFile>, TpcdiError> {
    if digen_scale < MIN_SCALE_FACTOR {
        return Err(TpcdiError::ScaleFactor(digen_scale));
    }
    let props = Props::new(f64::from(digen_scale) * PDGF_SCALE_PER_DIGEN_SCALE);
    let batch_dir = out_dir.join("Batch1");
    fs::create_dir_all(&batch_dir)?;
    let mut written = Vec::new();
    for output in outputs() {
        let table = PreparedTable::new(output.table, &props).map_err(TpcdiError::Generate)?;
        let (chunks, brokers) = generate_chunks(&table, &output, threads)?;
        let name = table.name;
        written.push(write_file(
            &batch_dir,
            &format!("{name}{}", output.extension),
            chunks.iter().map(Vec::as_slice),
        )?);
        let mut audit = format!("{AUDIT_HEADER}\r\n");
        if output.counts_brokers {
            audit.push_str(&format!("DimBroker,1,,HR_BROKERS,{brokers},\r\n"));
        }
        written.push(write_file(
            &batch_dir,
            &format!("{name}_audit.csv"),
            [audit.as_bytes()],
        )?);
    }
    Ok(written)
}

/// Generates the table's rows in chunks across `threads` threads; chunks come back in row
/// order. The second value counts rows whose job code is the broker job.
fn generate_chunks(
    table: &PreparedTable,
    output: &Output,
    threads: usize,
) -> Result<(Vec<Vec<u8>>, u64), TpcdiError> {
    let chunk_count = ((table.rows + ROWS_PER_CHUNK - 1) / ROWS_PER_CHUNK) as usize;
    let next = AtomicUsize::new(0);
    let workers = threads.clamp(1, chunk_count.max(1));
    let results: Vec<Result<Vec<Chunk>, String>> = thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut done = Vec::new();
                    let mut values = Vec::with_capacity(table.field_count());
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        if index >= chunk_count {
                            return Ok(done);
                        }
                        let first = index as i64 * ROWS_PER_CHUNK;
                        let last = (first + ROWS_PER_CHUNK).min(table.rows);
                        let mut bytes = Vec::new();
                        let mut brokers = 0;
                        for row in first..last {
                            table.row(row, &mut values)?;
                            if output.counts_brokers
                                && values[HR_BROKER_JOB_FIELD] == Value::Long(HR_BROKER_JOB_ID)
                            {
                                brokers += 1;
                            }
                            for (i, value) in values.iter().enumerate() {
                                if i > 0 {
                                    bytes.push(output.delimiter);
                                }
                                value.write_to(&mut bytes);
                            }
                            bytes.extend_from_slice(LINE_END);
                        }
                        done.push((index, bytes, brokers));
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
        all.extend(result.map_err(TpcdiError::Generate)?);
    }
    all.sort_unstable_by_key(|(index, ..)| *index);
    let brokers = all.iter().map(|(.., brokers)| brokers).sum();
    Ok((
        all.into_iter().map(|(_, bytes, _)| bytes).collect(),
        brokers,
    ))
}

fn write_file<'a>(
    dir: &Path,
    name: &str,
    chunks: impl IntoIterator<Item = &'a [u8]>,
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
        path: format!("Batch1/{name}"),
        rows,
        bytes,
    })
}

#[cfg(test)]
mod tests;
