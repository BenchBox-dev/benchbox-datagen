use std::io::{self, Write};
use std::ops::{Range, RangeInclusive};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow::datatypes::SchemaRef;

use crate::synthetic::{self, Generator, Table};
use crate::{BatchReader, Benchmark, Error, GeneratorOptions, pipeline, schema, tpcds, tpch};

#[derive(Debug, Clone)]
pub(crate) enum Slice {
    Tpch {
        part: i32,
        parts: i32,
    },
    Tpcds(RangeInclusive<u64>),
    Synthetic {
        table: Arc<dyn Table>,
        rows: Range<u64>,
        header: bool,
    },
}

pub(crate) fn schema(benchmark: Benchmark, table: &str, options: &GeneratorOptions) -> SchemaRef {
    match benchmark {
        Benchmark::Tpch => schema::tpch(table),
        Benchmark::Tpcds => schema::tpcds(table),
        Benchmark::Synthetic(id) => id.generator().schema(table, options),
    }
    .expect("every table of every benchmark has a schema")
}

pub(crate) fn batches(
    benchmark: Benchmark,
    table: &str,
    scale_factor: f64,
    slice: &Slice,
) -> BatchReader {
    match (benchmark, slice) {
        (Benchmark::Tpch, Slice::Tpch { part, parts }) => {
            tpch::batches(table, scale_factor, *part, *parts)
        }
        (Benchmark::Tpcds, Slice::Tpcds(range)) => {
            tpcds::batches(table, scale_factor, range.clone())
        }
        (Benchmark::Synthetic(_), Slice::Synthetic { table, rows, .. }) => {
            Box::new(synthetic::Reader::new(table.clone(), rows.start, rows.end))
        }
        _ => unreachable!("slices are built for their own benchmark"),
    }
}

pub(crate) fn write_delimited<W: Write>(
    benchmark: Benchmark,
    table: &str,
    scale_factor: f64,
    slice: &Slice,
    sink: &mut W,
) -> io::Result<u64> {
    match (benchmark, slice) {
        (Benchmark::Tpch, Slice::Tpch { part, parts }) => {
            tpch::write_delimited(table, scale_factor, *part, *parts, sink)
        }
        (Benchmark::Tpcds, Slice::Tpcds(range)) => {
            tpcds::write_delimited(table, scale_factor, range.clone(), sink)
        }
        (Benchmark::Synthetic(id), slice @ Slice::Synthetic { .. }) => {
            write_synthetic(id.generator(), table, slice, sink)
        }
        _ => unreachable!("slices are built for their own benchmark"),
    }
}

pub(crate) fn encode_delimited_into(
    benchmark: Benchmark,
    table: &str,
    scale_factor: f64,
    slice: &Slice,
    out: &mut Vec<u8>,
) -> io::Result<u64> {
    match (benchmark, slice) {
        (
            Benchmark::Synthetic(id),
            Slice::Synthetic {
                table: source,
                rows,
                header,
            },
        ) => {
            let mut format = id.generator().text_format(table);
            format.header &= *header;
            synthetic::encode_delimited_into(source, &format, rows.start, rows.end, out)
        }
        _ => write_delimited(benchmark, table, scale_factor, slice, out),
    }
}

pub(crate) fn delimited_extension(benchmark: Benchmark, table: &str) -> &'static str {
    match benchmark {
        Benchmark::Synthetic(id) => id.generator().text_format(table).extension,
        Benchmark::Tpch | Benchmark::Tpcds => "tbl",
    }
}

pub(crate) fn text_format(benchmark: Benchmark, table: &str) -> synthetic::delimited::TextFormat {
    match benchmark {
        Benchmark::Synthetic(id) => id.generator().text_format(table),
        Benchmark::Tpch | Benchmark::Tpcds => synthetic::delimited::TextFormat {
            native_tpc: true,
            ..synthetic::delimited::TextFormat::tbl()
        },
    }
}

pub(crate) fn part_slice(
    benchmark: Benchmark,
    table: &str,
    scale_factor: f64,
    part: i32,
    parts: i32,
    seed: u64,
    options: &GeneratorOptions,
) -> Slice {
    match benchmark {
        Benchmark::Tpch => Slice::Tpch { part, parts },
        Benchmark::Tpcds => Slice::Tpcds(tpcds::part_range(table, scale_factor, part, parts)),
        Benchmark::Synthetic(id) => synthetic_part(
            id.generator(),
            table,
            scale_factor,
            part,
            parts,
            seed,
            options,
        ),
    }
}

pub(crate) fn write_synthetic<W: Write>(
    generator: &dyn Generator,
    table: &str,
    slice: &Slice,
    sink: &mut W,
) -> io::Result<u64> {
    let Slice::Synthetic {
        table: source,
        rows,
        header,
    } = slice
    else {
        unreachable!("slices are built for their own benchmark")
    };
    let mut format = generator.text_format(table);
    format.header &= *header;
    synthetic::write_delimited(source, &format, rows.start, rows.end, sink)
}

pub(crate) fn synthetic_part(
    generator: &dyn Generator,
    table: &str,
    scale_factor: f64,
    part: i32,
    parts: i32,
    seed: u64,
    options: &GeneratorOptions,
) -> Slice {
    let source = generator.open(table, scale_factor, seed, options);
    let (start, end) = if generator.splittable(table) {
        synthetic::part_rows(source.rows(), part, parts)
    } else if part == 1 {
        (0, source.rows())
    } else {
        (0, 0)
    };
    Slice::Synthetic {
        table: source,
        rows: start..end,
        header: part == 1,
    }
}

pub(crate) enum SlicePlan {
    Tpch(i32),
    Tpcds { total: u64, step: u64 },
    Synthetic { source: Arc<dyn Table>, step: u64 },
}

impl SlicePlan {
    pub(crate) fn count(&self) -> u64 {
        match self {
            Self::Tpch(parts) => *parts as u64,
            Self::Tpcds { total, step } => total.div_ceil(*step).max(1),
            Self::Synthetic { source, step } => source.rows().div_ceil(*step).max(1),
        }
    }

    pub(crate) fn at(&self, index: u64) -> Slice {
        match self {
            Self::Tpch(parts) => Slice::Tpch {
                part: index as i32 + 1,
                parts: *parts,
            },
            Self::Tpcds { total, step } => {
                let start = index * step;
                Slice::Tpcds(start + 1..=start.saturating_add(*step).min(*total))
            }
            Self::Synthetic { source, step } => {
                let start = index * step;
                Slice::Synthetic {
                    table: source.clone(),
                    rows: start..start.saturating_add(*step).min(source.rows()),
                    header: index == 0,
                }
            }
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = Slice> + '_ {
        (0..self.count()).map(|i| self.at(i))
    }
}

pub(crate) fn synthetic_plan(
    generator: &dyn Generator,
    table: &str,
    scale_factor: f64,
    chunk_rows: Option<u64>,
    seed: u64,
    options: &GeneratorOptions,
) -> SlicePlan {
    let source = generator.open(table, scale_factor, seed, options);
    let block_rows = source.block_rows();
    let step = chunk_rows.map_or(block_rows, |rows| {
        rows.max(1).div_ceil(block_rows).saturating_mul(block_rows)
    });
    SlicePlan::Synthetic { source, step }
}

pub(crate) fn warm(slice: &Slice, cancel: &AtomicBool) -> Result<(), Error> {
    match slice {
        Slice::Synthetic { table, rows, .. } if rows.start < rows.end => {
            if table.warm(rows.start / table.block_rows(), cancel) {
                Ok(())
            } else {
                Err(Error::Cancelled)
            }
        }
        _ => Ok(()),
    }
}

pub(crate) fn splittable(benchmark: Benchmark, table: &str, scale_factor: f64) -> bool {
    match benchmark {
        Benchmark::Tpch => !matches!(table, "nation" | "region"),
        Benchmark::Tpcds => tpcds::splittable(table, scale_factor),
        Benchmark::Synthetic(id) => id.generator().splittable(table),
    }
}

pub(crate) fn part_ranges(
    benchmark: Benchmark,
    table: &str,
    scale_factor: f64,
    parts: i32,
    seed: u64,
    options: &GeneratorOptions,
) -> Vec<Range<u64>> {
    match benchmark {
        Benchmark::Tpch => {
            let mut start = 0;
            (1..=parts)
                .map(|part| {
                    let rows = tpch::part_driver_rows(table, scale_factor, part, parts);
                    start += rows;
                    start - rows..start
                })
                .collect()
        }
        Benchmark::Tpcds => (1..=parts)
            .map(|part| {
                let range = tpcds::part_range(table, scale_factor, part, parts);
                range.start() - 1..*range.end()
            })
            .collect(),
        Benchmark::Synthetic(id) => (1..=parts)
            .map(|part| {
                match synthetic_part(
                    id.generator(),
                    table,
                    scale_factor,
                    part,
                    parts,
                    seed,
                    options,
                ) {
                    Slice::Synthetic { rows, .. } => rows,
                    _ => unreachable!("synthetic parts are synthetic slices"),
                }
            })
            .collect(),
    }
}

pub(crate) fn plan(
    benchmark: Benchmark,
    table: &str,
    scale_factor: f64,
    chunk_rows: Option<u64>,
    seed: u64,
    options: &GeneratorOptions,
) -> SlicePlan {
    match benchmark {
        Benchmark::Tpch => {
            let (driver_rows, default_chunk_rows) = tpch::chunk_driver_rows(table, scale_factor);
            let chunks = driver_rows
                .div_ceil(chunk_rows.unwrap_or(default_chunk_rows).max(1))
                .clamp(1, i32::MAX as u64) as i32;
            SlicePlan::Tpch(chunks)
        }
        Benchmark::Tpcds => {
            let total = tpcds::source_rows(table, scale_factor);
            let step = chunk_rows
                .unwrap_or_else(|| tpcds::chunk_source_rows(table))
                .max(1);
            SlicePlan::Tpcds { total, step }
        }
        Benchmark::Synthetic(id) => synthetic_plan(
            id.generator(),
            table,
            scale_factor,
            chunk_rows,
            seed,
            options,
        ),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableScale {
    pub table: &'static str,
    pub id_count: u64,
    pub source_rows: u64,
}

pub(crate) fn table_scales(
    benchmark: Benchmark,
    scale_factor: f64,
    options: &GeneratorOptions,
) -> Vec<TableScale> {
    match benchmark {
        Benchmark::Synthetic(id) => id.generator().table_scales(scale_factor, options),
        Benchmark::Tpch | Benchmark::Tpcds => benchmark
            .tables()
            .iter()
            .map(|table| match benchmark {
                Benchmark::Tpch => {
                    let rows = tpch::row_count(table, scale_factor);
                    TableScale {
                        table,
                        id_count: rows,
                        source_rows: if *table == "lineitem" {
                            tpch::row_count("orders", scale_factor)
                        } else {
                            rows
                        },
                    }
                }
                _ => TableScale {
                    table,
                    id_count: tpcds::id_count(table, scale_factor),
                    source_rows: tpcds::source_rows(table, scale_factor),
                },
            })
            .collect(),
    }
}

pub(crate) fn row_counts(
    benchmark: Benchmark,
    scale_factor: f64,
    options: &GeneratorOptions,
    workers: usize,
    cancel: &AtomicBool,
) -> Result<Vec<(&'static str, u64)>, Error> {
    benchmark
        .tables()
        .iter()
        .map(|table| {
            let rows = match benchmark {
                Benchmark::Tpch => tpch::row_count(table, scale_factor),
                Benchmark::Tpcds => tpcds_row_count(table, scale_factor, workers, cancel)?,
                Benchmark::Synthetic(id) => id.generator().row_count(table, scale_factor, options),
            };
            Ok((*table, rows))
        })
        .collect()
}

fn tpcds_row_count(
    table: &str,
    scale_factor: f64,
    workers: usize,
    cancel: &AtomicBool,
) -> Result<u64, Error> {
    let generated = matches!(
        table,
        "store_sales"
            | "store_returns"
            | "catalog_sales"
            | "catalog_returns"
            | "web_sales"
            | "web_returns"
    );
    if !generated {
        return Ok(tpcds::source_rows(table, scale_factor));
    }
    let slices = plan(
        Benchmark::Tpcds,
        table,
        scale_factor,
        Some(25_000),
        0,
        &GeneratorOptions::Default,
    );
    let mut total = 0;
    pipeline::ordered(
        slices.count(),
        workers,
        workers * 2,
        cancel,
        Error::worker_failure,
        |index| {
            let Slice::Tpcds(range) = slices.at(index) else {
                unreachable!("TPC-DS plans contain only TPC-DS slices")
            };
            Ok(tpcds::count_rows(table, scale_factor, range))
        },
        |rows: u64| {
            total += rows;
            Ok(())
        },
    )?;
    Ok(total)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyRange {
    pub table: &'static str,
    pub column: &'static str,
    pub min: i64,
    pub max: i64,
}

pub(crate) const fn key(table: &'static str, column: &'static str, min: i64, max: i64) -> KeyRange {
    KeyRange {
        table,
        column,
        min,
        max,
    }
}

fn tpch_order_key(index: i64) -> i64 {
    ((index >> 3) << 5) + (index & 7)
}

pub(crate) fn key_ranges(
    benchmark: Benchmark,
    scale_factor: f64,
    options: &GeneratorOptions,
) -> Vec<KeyRange> {
    match benchmark {
        Benchmark::Tpch => tpch_key_ranges(scale_factor),
        Benchmark::Tpcds => tpcds_key_ranges(scale_factor),
        Benchmark::Synthetic(id) => id.generator().key_ranges(scale_factor, options),
    }
}

fn tpch_key_ranges(scale_factor: f64) -> Vec<KeyRange> {
    let rows = |table| tpch::row_count(table, scale_factor) as i64;
    let (parts, suppliers, customers, orders) = (
        rows("part"),
        rows("supplier"),
        rows("customer"),
        rows("orders"),
    );
    let last_order = tpch_order_key(orders);
    vec![
        key("nation", "n_nationkey", 0, 24),
        key("nation", "n_regionkey", 0, 4),
        key("region", "r_regionkey", 0, 4),
        key("part", "p_partkey", 1, parts),
        key("supplier", "s_suppkey", 1, suppliers),
        key("supplier", "s_nationkey", 0, 24),
        key("partsupp", "ps_partkey", 1, parts),
        key("partsupp", "ps_suppkey", 1, suppliers),
        key("customer", "c_custkey", 1, customers),
        key("customer", "c_nationkey", 0, 24),
        key("orders", "o_orderkey", 1, last_order),
        key("lineitem", "l_orderkey", 1, last_order),
        key("lineitem", "l_partkey", 1, parts),
        key("lineitem", "l_suppkey", 1, suppliers),
    ]
}

const DATE_DIM_FIRST_SK: i64 = 2_415_022;

fn tpcds_key_ranges(scale_factor: f64) -> Vec<KeyRange> {
    let rows = |table| tpcds::source_rows(table, scale_factor) as i64;
    let mut ranges: Vec<KeyRange> = [
        ("call_center", "cc_call_center_sk"),
        ("catalog_page", "cp_catalog_page_sk"),
        ("customer", "c_customer_sk"),
        ("customer_address", "ca_address_sk"),
        ("customer_demographics", "cd_demo_sk"),
        ("household_demographics", "hd_demo_sk"),
        ("income_band", "ib_income_band_sk"),
        ("item", "i_item_sk"),
        ("promotion", "p_promo_sk"),
        ("reason", "r_reason_sk"),
        ("ship_mode", "sm_ship_mode_sk"),
        ("store", "s_store_sk"),
        ("warehouse", "w_warehouse_sk"),
        ("web_page", "wp_web_page_sk"),
        ("web_site", "web_site_sk"),
    ]
    .into_iter()
    .map(|(table, column)| key(table, column, 1, rows(table)))
    .collect();
    let dates = rows("date_dim");
    ranges.push(key(
        "date_dim",
        "d_date_sk",
        DATE_DIM_FIRST_SK,
        DATE_DIM_FIRST_SK + dates - 1,
    ));
    ranges.push(key("time_dim", "t_time_sk", 0, rows("time_dim") - 1));
    for (table, column) in [
        ("store_sales", "ss_ticket_number"),
        ("catalog_sales", "cs_order_number"),
        ("web_sales", "ws_order_number"),
    ] {
        ranges.push(key(table, column, 1, rows(table)));
    }
    ranges.sort_by_key(|range| (range.table, range.column));
    ranges
}
