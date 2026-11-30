use std::sync::{Arc, LazyLock, Mutex, Weak};

use arrow::array::{Array, ArrayRef, Int64Array, StringArray};
use arrow::compute::{cast, concat};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;
use tpchgen::generators::OrderGenerator;

use super::rng::{Draw, Stream};
use super::{BLOCK_ROWS, Generator, Table, block_len};
use crate::generate::{self, KeyRange, Slice, TableScale, key};
use crate::{Benchmark, schema, tpch};

const BENCHMARK: &str = "tpch_skew";
const CHUNK_DRIVER_UNITS: u64 = 512;
const PARTS_SCALE: u64 = 200_000;
const SUPPLIERS_SCALE: u64 = 10_000;
const CUSTOMERS_SCALE: u64 = 150_000;
const NATIONS: i64 = 25;

const TABLES: [&str; 8] = [
    "nation", "region", "part", "supplier", "partsupp", "customer", "orders", "lineitem",
];
const SEGMENTS: [&str; 5] = [
    "AUTOMOBILE",
    "BUILDING",
    "FURNITURE",
    "HOUSEHOLD",
    "MACHINERY",
];
const BRANDS: [&str; 25] = [
    "Brand#11", "Brand#12", "Brand#13", "Brand#14", "Brand#15", "Brand#21", "Brand#22", "Brand#23",
    "Brand#24", "Brand#25", "Brand#31", "Brand#32", "Brand#33", "Brand#34", "Brand#35", "Brand#41",
    "Brand#42", "Brand#43", "Brand#44", "Brand#45", "Brand#51", "Brand#52", "Brand#53", "Brand#54",
    "Brand#55",
];
const TYPES: [&str; 20] = [
    "STANDARD ANODIZED TIN",
    "STANDARD ANODIZED NICKEL",
    "STANDARD ANODIZED BRASS",
    "STANDARD ANODIZED STEEL",
    "STANDARD ANODIZED COPPER",
    "SMALL ANODIZED TIN",
    "SMALL ANODIZED NICKEL",
    "SMALL ANODIZED BRASS",
    "MEDIUM POLISHED TIN",
    "MEDIUM POLISHED NICKEL",
    "MEDIUM POLISHED BRASS",
    "LARGE POLISHED TIN",
    "LARGE POLISHED NICKEL",
    "LARGE POLISHED STEEL",
    "ECONOMY BRUSHED BRASS",
    "ECONOMY BRUSHED COPPER",
    "ECONOMY BRUSHED STEEL",
    "PROMO PLATED TIN",
    "PROMO PLATED NICKEL",
    "PROMO PLATED BRASS",
];
const PRIORITIES: [&str; 5] = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"];
const SHIP_MODES: [&str; 7] = ["REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"];

#[derive(Debug)]
struct Zipf {
    count: u64,
    exponent: f64,
    low: f64,
    span: f64,
    first: i64,
}

impl Zipf {
    fn new(skew: f64, first: i64, last: i64) -> Self {
        let count = (last - first + 1).max(1) as u64;
        let exponent = skew * 2.0;
        let bound = count as f64 + 0.5;
        let (low, high) = if exponent == 1.0 {
            (libm::log(0.5), libm::log(bound))
        } else {
            let power = 1.0 - exponent;
            (libm::pow(0.5, power), libm::pow(bound, power))
        };
        Self {
            count,
            exponent,
            low,
            span: high - low,
            first,
        }
    }

    fn sample_rank(&self, draw: &mut Draw) -> u64 {
        loop {
            let point = self.low + draw.unit_f64() * self.span;
            let x = if self.exponent == 1.0 {
                libm::exp(point)
            } else {
                libm::pow(point, 1.0 / (1.0 - self.exponent))
            };
            let rank = ((x + 0.5) as u64).clamp(1, self.count);
            let ratio = x / (1.5 * rank as f64);
            let acceptance = if self.exponent == 1.0 {
                ratio
            } else {
                libm::pow(ratio, self.exponent)
            };
            if draw.unit_f64() < acceptance {
                return rank - 1;
            }
        }
    }

    fn sample(&self, draw: &mut Draw) -> i64 {
        let rank = self.sample_rank(draw);
        let count = self.count as f64;
        let value = ((rank as f64 / count) * count + self.first as f64) as i64;
        value.min(self.first + (self.count - 1) as i64)
    }
}

#[derive(Debug)]
enum Replacement {
    Keys(Zipf),
    Words(Zipf, &'static [&'static str]),
}

#[derive(Debug)]
struct Skew {
    column: &'static str,
    replacement: Replacement,
}

impl Skew {
    fn keys(column: &'static str, skew: f64, first: i64, last: i64) -> Self {
        Self {
            column,
            replacement: Replacement::Keys(Zipf::new(skew, first, last)),
        }
    }

    fn words(column: &'static str, skew: f64, words: &'static [&'static str]) -> Self {
        Self {
            column,
            replacement: Replacement::Words(Zipf::new(skew, 0, words.len() as i64 - 1), words),
        }
    }

    fn column(&self, stream: &Stream, block: u64, rows: usize) -> ArrayRef {
        let mut draw = stream.block(block);
        match &self.replacement {
            Replacement::Keys(zipf) => Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|_| zipf.sample(&mut draw)),
            )),
            Replacement::Words(zipf, words) => Arc::new(StringArray::from_iter_values(
                (0..rows).map(|_| words[zipf.sample(&mut draw) as usize]),
            )),
        }
    }
}

fn domain(base: u64, scale_factor: f64) -> i64 {
    ((base as f64 * scale_factor) as i64).max(1)
}

fn skews(table: &str, scale_factor: f64) -> Vec<Skew> {
    match table {
        "customer" => vec![
            Skew::keys("c_nationkey", 0.5, 0, NATIONS - 1),
            Skew::words("c_mktsegment", 0.4, &SEGMENTS),
        ],
        "part" => vec![
            Skew::words("p_brand", 0.5, &BRANDS),
            Skew::words("p_type", 0.3, &TYPES),
        ],
        "orders" => vec![
            Skew::keys("o_custkey", 0.5, 1, domain(CUSTOMERS_SCALE, scale_factor)),
            Skew::words("o_orderpriority", 0.3, &PRIORITIES),
        ],
        "lineitem" => vec![
            Skew::keys("l_partkey", 0.5, 1, domain(PARTS_SCALE, scale_factor)),
            Skew::keys("l_suppkey", 0.4, 1, domain(SUPPLIERS_SCALE, scale_factor)),
            Skew::words("l_shipmode", 0.4, &SHIP_MODES),
        ],
        _ => Vec::new(),
    }
}

const MAX_LINEITEM_PARTS: u64 = 65_536;
const MAX_PART_DOMAIN: u64 = 1 << 52;

#[derive(Debug)]
enum Layout {
    Uniform { parts: i32, stride: u64, rows: u64 },
    Lineitem { parts: i32, bounds: Vec<u64> },
}

impl Layout {
    fn build(table: &str, scale_factor: f64) -> Self {
        if matches!(table, "nation" | "region") {
            let rows = tpch::row_count(table, scale_factor);
            return Self::Uniform {
                parts: 1,
                stride: rows.max(1),
                rows,
            };
        }
        let (driver, _) = tpch::chunk_driver_rows(table, scale_factor);
        match table {
            "lineitem" => {
                if driver == 0 {
                    return Self::Lineitem {
                        parts: 1,
                        bounds: vec![0, 0],
                    };
                }
                let parts = (driver / CHUNK_DRIVER_UNITS).clamp(1, MAX_LINEITEM_PARTS);
                let per_part = driver / parts;
                let mut bounds = Vec::with_capacity(parts as usize + 1);
                let mut line_count = OrderGenerator::create_line_count_random();
                let mut lines = 0_u64;
                for order in 0..driver {
                    if order % per_part == 0 && (order / per_part) < parts {
                        bounds.push(lines);
                    }
                    lines += line_count.next_value() as u64;
                    line_count.row_finished();
                }
                bounds.push(lines);
                Self::Lineitem {
                    parts: parts as i32,
                    bounds,
                }
            }
            _ => {
                let rows = tpch::row_count(table, scale_factor);
                let parts = (driver / CHUNK_DRIVER_UNITS).clamp(1, i32::MAX as u64);
                let per_part = driver / parts;
                let rows_per_unit = if table == "partsupp" { 4 } else { 1 };
                let stride = per_part * rows_per_unit;
                if stride == 0 {
                    Self::Uniform {
                        parts: 1,
                        stride: rows.max(1),
                        rows,
                    }
                } else {
                    Self::Uniform {
                        parts: parts as i32,
                        stride,
                        rows,
                    }
                }
            }
        }
    }

    fn parts(&self) -> i32 {
        match self {
            Self::Uniform { parts, .. } | Self::Lineitem { parts, .. } => *parts,
        }
    }

    fn rows(&self) -> u64 {
        match self {
            Self::Uniform { rows, .. } => *rows,
            Self::Lineitem { bounds, .. } => *bounds.last().expect("bounds are never empty"),
        }
    }

    fn chunk_of(&self, row: u64) -> usize {
        match self {
            Self::Uniform { parts, stride, .. } => (row / *stride).min(*parts as u64 - 1) as usize,
            Self::Lineitem { bounds, .. } => bounds.partition_point(|bound| *bound <= row) - 1,
        }
    }

    fn chunk_start(&self, chunk: usize) -> u64 {
        match self {
            Self::Uniform { stride, .. } => chunk as u64 * *stride,
            Self::Lineitem { bounds, .. } => bounds[chunk],
        }
    }
}

type CachedLineitemLayout = Option<(u64, Weak<Layout>)>;

static LINEITEM_LAYOUT: LazyLock<Mutex<CachedLineitemLayout>> = LazyLock::new(|| Mutex::new(None));

fn cached_lineitem_layout(scale_factor: f64) -> Option<Arc<Layout>> {
    let key = scale_factor.to_bits();
    let cached = LINEITEM_LAYOUT.lock().unwrap_or_else(|e| e.into_inner());
    cached
        .as_ref()
        .filter(|(stored_key, _)| *stored_key == key)
        .and_then(|(_, weak)| weak.upgrade())
}

fn layout(table: &'static str, scale_factor: f64) -> Arc<Layout> {
    if table != "lineitem" {
        return Arc::new(Layout::build(table, scale_factor));
    }
    if let Some(existing) = cached_lineitem_layout(scale_factor) {
        return existing;
    }
    let built = Arc::new(Layout::build("lineitem", scale_factor));
    let mut cached = LINEITEM_LAYOUT.lock().unwrap_or_else(|e| e.into_inner());
    *cached = Some((scale_factor.to_bits(), Arc::downgrade(&built)));
    built
}

#[derive(Debug)]
struct SkewedTable {
    table: &'static str,
    scale_factor: f64,
    schema: SchemaRef,
    layout: Arc<Layout>,
    skews: Vec<(usize, Stream, Skew)>,
}

impl SkewedTable {
    fn new(table: &'static str, scale_factor: f64, seed: u64) -> Self {
        let schema = schema::tpch(table).expect("every TPC-H table has a schema");
        let skews = skews(table, scale_factor)
            .into_iter()
            .map(|skew| {
                let index = schema
                    .index_of(skew.column)
                    .expect("skewed columns exist in the schema");
                (
                    index,
                    Stream::new(BENCHMARK, table, skew.column, seed),
                    skew,
                )
            })
            .collect();
        Self {
            table,
            scale_factor,
            schema,
            layout: layout(table, scale_factor),
            skews,
        }
    }

    fn base(&self, start: u64, end: u64) -> Vec<Option<ArrayRef>> {
        let fields = self.schema.fields();
        let replaced: Vec<bool> = (0..fields.len())
            .map(|index| self.skews.iter().any(|(position, ..)| *position == index))
            .collect();
        let mut pieces: Vec<Vec<ArrayRef>> = vec![Vec::new(); fields.len()];
        let (first, last) = (self.layout.chunk_of(start), self.layout.chunk_of(end - 1));
        for chunk in first..=last {
            let slice = Slice::Tpch {
                part: chunk as i32 + 1,
                parts: self.layout.parts(),
            };
            let mut row = self.layout.chunk_start(chunk);
            for batch in generate::batches(Benchmark::Tpch, self.table, self.scale_factor, &slice) {
                let batch = batch.expect("TPC-H batches are generated in memory");
                let rows = batch.num_rows() as u64;
                let (from, to) = (row.max(start), (row + rows).min(end));
                if from < to {
                    let part = batch.slice((from - row) as usize, (to - from) as usize);
                    for (index, column) in part.columns().iter().enumerate() {
                        if !replaced[index] {
                            pieces[index].push(conform(column, fields[index].data_type()));
                        }
                    }
                }
                row += rows;
                if row >= end {
                    break;
                }
            }
        }
        pieces
            .into_iter()
            .map(|column| match column.len() {
                0 => None,
                1 => Some(column[0].clone()),
                _ => {
                    let refs: Vec<&dyn Array> = column.iter().map(|array| array.as_ref()).collect();
                    Some(concat(&refs).expect("pieces share the TPC-H column type"))
                }
            })
            .collect()
    }
}

fn conform(column: &ArrayRef, target: &DataType) -> ArrayRef {
    if column.data_type() == target {
        column.clone()
    } else {
        cast(column, target).expect("TPC-H columns cast to the BenchBox types")
    }
}

impl Table for SkewedTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn rows(&self) -> u64 {
        self.layout.rows()
    }

    fn block(&self, index: u64) -> RecordBatch {
        let start = index * BLOCK_ROWS;
        let rows = block_len(self.rows(), index);
        let mut columns = self.base(start, start + rows as u64);
        for (position, stream, skew) in &self.skews {
            columns[*position] = Some(skew.column(stream, index, rows));
        }
        let columns = columns
            .into_iter()
            .map(|column| column.expect("every column is unchanged or replaced"))
            .collect();
        RecordBatch::try_new(self.schema.clone(), columns)
            .expect("skewed columns keep the TPC-H types")
    }
}

fn table_name(table: &str) -> &'static str {
    TABLES
        .iter()
        .copied()
        .find(|name| *name == table)
        .unwrap_or_else(|| unreachable!("table {table:?} was validated by the caller"))
}

fn order_key(index: i64) -> i64 {
    ((index >> 3) << 5) + (index & 7)
}

pub(super) struct TpchSkew;

impl Generator for TpchSkew {
    fn name(&self) -> &'static str {
        BENCHMARK
    }

    fn tables(&self) -> &'static [&'static str] {
        &TABLES
    }

    fn schema(&self, table: &str) -> Option<SchemaRef> {
        schema::tpch(table)
    }

    fn valid_scale(&self, scale_factor: f64) -> bool {
        if !scale_factor.is_finite() || scale_factor <= 0.0 {
            return false;
        }
        let parts = PARTS_SCALE as f64 * scale_factor;
        parts.is_finite() && parts <= MAX_PART_DOMAIN as f64
    }

    fn row_count(&self, table: &str, scale_factor: f64) -> u64 {
        match table_name(table) {
            "lineitem" => cached_lineitem_layout(scale_factor)
                .map_or_else(|| tpch::row_count("lineitem", scale_factor), |l| l.rows()),
            other => tpch::row_count(other, scale_factor),
        }
    }

    fn open(&self, table: &str, scale_factor: f64, seed: u64) -> Arc<dyn Table> {
        Arc::new(SkewedTable::new(table_name(table), scale_factor, seed))
    }

    fn splittable(&self, table: &str) -> bool {
        !matches!(table, "nation" | "region")
    }

    fn key_ranges(&self, scale_factor: f64) -> Vec<KeyRange> {
        let rows = |table| tpch::row_count(table, scale_factor) as i64;
        let (parts, suppliers, customers, orders) = (
            rows("part"),
            rows("supplier"),
            rows("customer"),
            rows("orders"),
        );
        let last_order = order_key(orders);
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

    fn table_scales(&self, scale_factor: f64) -> Vec<TableScale> {
        TABLES
            .iter()
            .map(|table| {
                let rows = self.row_count(table, scale_factor);
                TableScale {
                    table,
                    id_count: rows,
                    source_rows: if *table == "lineitem" {
                        tpch::row_count("orders", scale_factor)
                    } else {
                        rows
                    },
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zipf_matches_exact_probabilities_in_small_domains() {
        const DRAWS: u64 = 2_000_000;
        for skew in [0.3, 0.4, 0.5] {
            for (count, first) in [(1_i64, 0_i64), (2, 0), (5, 1), (20, 0), (50, 7)] {
                let zipf = Zipf::new(skew, first, first + count - 1);
                let mut draw = Stream::new("tpch_skew", "test", "zipf", 42).block(0);
                let mut observed = vec![0_u64; count as usize];
                for _ in 0..DRAWS {
                    observed[zipf.sample_rank(&mut draw) as usize] += 1;
                }
                let weights: Vec<f64> = (1..=count)
                    .map(|rank| 1.0 / libm::pow(rank as f64, skew * 2.0))
                    .collect();
                let total: f64 = weights.iter().sum();
                let (mut chi_square, mut variation) = (0.0, 0.0);
                for (index, weight) in weights.iter().enumerate() {
                    let expected = weight / total;
                    let actual = observed[index] as f64 / DRAWS as f64;
                    chi_square += (actual - expected).powi(2) / expected * DRAWS as f64;
                    variation += (actual - expected).abs() / 2.0;
                }
                let degrees = (count - 1) as f64;
                assert!(
                    chi_square <= degrees + 5.0 * (2.0 * degrees).sqrt() + 10.0,
                    "skew {skew} count {count}: chi-square {chi_square}"
                );
                assert!(
                    variation < 0.004,
                    "skew {skew} count {count}: total variation {variation}"
                );
            }
        }
    }

    #[test]
    fn skewed_supplier_keys_preserve_legacy_rank_projection() {
        let skew = Skew::keys("l_suppkey", 0.4, 1, 10_000);
        let stream = Stream::new("tpch_skew", "lineitem", "l_suppkey", 42);
        let column = skew.column(&stream, 0, 65_536);
        let keys = column
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values();
        assert!(keys.contains(&3) && keys.contains(&5));
        assert!(!keys.contains(&4));
    }

    #[test]
    fn zipf_samples_are_a_pure_function_of_the_stream() {
        let zipf = Zipf::new(0.4, 1, 1_000_000);
        let draw = |seed| {
            let mut draw = Stream::new("tpch_skew", "test", "pure", seed).block(3);
            (0..64).map(|_| zipf.sample(&mut draw)).collect::<Vec<_>>()
        };
        assert_eq!(draw(42), draw(42));
        assert_ne!(draw(42), draw(43));
    }

    #[test]
    fn zipf_handles_single_and_large_domains_without_allocation() {
        let mut draw = Stream::new("tpch_skew", "test", "large", 42).block(0);
        for count in [1, 1_000_000_000_000_i64] {
            for skew in [0.3, 0.4, 0.5] {
                let zipf = Zipf::new(skew, 1, count);
                for _ in 0..1_000 {
                    assert!((1..=count).contains(&zipf.sample(&mut draw)));
                }
            }
        }
    }

    #[test]
    fn layouts_cover_every_row_once() {
        for scale_factor in [0.01, 0.1] {
            for table in TABLES {
                let built = Layout::build(table, scale_factor);
                let parts = built.parts() as usize;
                assert!(parts >= 1);
                for chunk in 1..parts {
                    assert!(built.chunk_start(chunk - 1) < built.chunk_start(chunk));
                }
                assert!(built.chunk_start(parts - 1) < built.rows());
                assert_eq!(
                    built.rows(),
                    tpch::row_count(table, scale_factor),
                    "{table}"
                );
            }
        }
        let orders_huge = Layout::build("orders", 1_000_000.0);
        assert!(matches!(orders_huge, Layout::Uniform { .. }));
        assert_eq!(orders_huge.rows(), tpch::row_count("orders", 1_000_000.0));
    }
}
