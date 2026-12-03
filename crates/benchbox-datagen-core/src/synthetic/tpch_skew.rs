use std::sync::{Arc, LazyLock, Mutex, Weak};

use arrow::array::{Array, ArrayRef, Date32Array, Int64Array, StringArray};
use arrow::compute::{cast, concat};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;
use tpchgen::generators::OrderGenerator;

use super::rng::{Draw, Stream};
use super::{BLOCK_ROWS, Generator, Table, block_len};
use crate::generate::{self, KeyRange, Slice, TableScale, key};
use crate::{Benchmark, Error, GeneratorOptions, schema, tpch};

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
const CONTAINERS: [&str; 25] = [
    "SM CASE",
    "SM BOX",
    "SM BAG",
    "SM JAR",
    "SM PACK",
    "MED CASE",
    "MED BOX",
    "MED BAG",
    "MED JAR",
    "MED PACK",
    "LG CASE",
    "LG BOX",
    "LG BAG",
    "LG JAR",
    "LG PACK",
    "JUMBO CASE",
    "JUMBO BOX",
    "JUMBO BAG",
    "JUMBO JAR",
    "JUMBO PACK",
    "WRAP CASE",
    "WRAP BOX",
    "WRAP BAG",
    "WRAP JAR",
    "WRAP PACK",
];
const RETURN_FLAGS: [&str; 3] = ["N", "R", "A"];
const FIRST_DATE_DAYS: i64 = 8_035;
const DATE_SPAN_DAYS: u64 = 2_556;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkewDistribution {
    Zipfian,
    Normal,
    Exponential,
    Uniform,
}

impl SkewDistribution {
    pub fn name(self) -> &'static str {
        match self {
            Self::Zipfian => "zipfian",
            Self::Normal => "normal",
            Self::Exponential => "exponential",
            Self::Uniform => "uniform",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        [
            Self::Zipfian,
            Self::Normal,
            Self::Exponential,
            Self::Uniform,
        ]
        .into_iter()
        .find(|distribution| distribution.name().eq_ignore_ascii_case(name))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkewPreset {
    None,
    Light,
    Moderate,
    Heavy,
    Extreme,
    Realistic,
}

impl SkewPreset {
    pub fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Light => "light",
            Self::Moderate => "moderate",
            Self::Heavy => "heavy",
            Self::Extreme => "extreme",
            Self::Realistic => "realistic",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        [
            Self::None,
            Self::Light,
            Self::Moderate,
            Self::Heavy,
            Self::Extreme,
            Self::Realistic,
        ]
        .into_iter()
        .find(|preset| preset.name().eq_ignore_ascii_case(name))
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TpchSkewOptions {
    pub skew_factor: f64,
    pub distribution: SkewDistribution,
    pub enable_attribute_skew: bool,
    pub enable_join_skew: bool,
    pub enable_temporal_skew: bool,
    pub customer_nation_skew: f64,
    pub customer_segment_skew: f64,
    pub supplier_nation_skew: f64,
    pub supplier_region_skew: f64,
    pub part_brand_skew: f64,
    pub part_type_skew: f64,
    pub part_container_skew: f64,
    pub order_priority_skew: f64,
    pub order_status_skew: f64,
    pub shipmode_skew: f64,
    pub returnflag_skew: f64,
    pub customer_order_skew: f64,
    pub part_popularity_skew: f64,
    pub supplier_volume_skew: f64,
    pub partsupp_skew: f64,
    pub lineitem_per_order_skew: f64,
    pub order_date_skew: f64,
    pub order_recency_skew: f64,
    pub ship_date_seasonality: f64,
    pub enable_hot_periods: bool,
    pub hot_period_intensity: f64,
    pub concentration_start: f64,
    pub concentration_end: f64,
}

impl Default for TpchSkewOptions {
    fn default() -> Self {
        Self::preset(SkewPreset::Moderate)
    }
}

impl TpchSkewOptions {
    pub fn custom() -> Self {
        Self {
            skew_factor: 0.5,
            distribution: SkewDistribution::Zipfian,
            enable_attribute_skew: true,
            enable_join_skew: true,
            enable_temporal_skew: false,
            customer_nation_skew: 0.0,
            customer_segment_skew: 0.0,
            supplier_nation_skew: 0.0,
            supplier_region_skew: 0.0,
            part_brand_skew: 0.0,
            part_type_skew: 0.0,
            part_container_skew: 0.0,
            order_priority_skew: 0.0,
            order_status_skew: 0.0,
            shipmode_skew: 0.0,
            returnflag_skew: 0.0,
            customer_order_skew: 0.0,
            part_popularity_skew: 0.0,
            supplier_volume_skew: 0.0,
            partsupp_skew: 0.0,
            lineitem_per_order_skew: 0.0,
            order_date_skew: 0.0,
            order_recency_skew: 0.0,
            ship_date_seasonality: 0.0,
            enable_hot_periods: false,
            hot_period_intensity: 0.5,
            concentration_start: 0.7,
            concentration_end: 1.0,
        }
    }

    pub fn preset(preset: SkewPreset) -> Self {
        let base = Self::custom();
        match preset {
            SkewPreset::None => Self {
                skew_factor: 0.0,
                distribution: SkewDistribution::Uniform,
                enable_attribute_skew: false,
                enable_join_skew: false,
                enable_temporal_skew: false,
                ..base
            },
            SkewPreset::Light => Self {
                skew_factor: 0.2,
                customer_nation_skew: 0.2,
                part_brand_skew: 0.2,
                shipmode_skew: 0.15,
                customer_order_skew: 0.2,
                part_popularity_skew: 0.2,
                ..base
            },
            SkewPreset::Moderate => Self {
                skew_factor: 0.5,
                customer_nation_skew: 0.5,
                customer_segment_skew: 0.4,
                part_brand_skew: 0.5,
                part_type_skew: 0.3,
                shipmode_skew: 0.4,
                order_priority_skew: 0.3,
                customer_order_skew: 0.5,
                part_popularity_skew: 0.5,
                supplier_volume_skew: 0.4,
                ..base
            },
            SkewPreset::Heavy => Self {
                skew_factor: 0.8,
                customer_nation_skew: 0.8,
                customer_segment_skew: 0.7,
                supplier_nation_skew: 0.6,
                part_brand_skew: 0.8,
                part_type_skew: 0.6,
                shipmode_skew: 0.7,
                order_priority_skew: 0.5,
                customer_order_skew: 0.8,
                part_popularity_skew: 0.8,
                supplier_volume_skew: 0.7,
                lineitem_per_order_skew: 0.5,
                order_date_skew: 0.6,
                order_recency_skew: 0.5,
                enable_temporal_skew: true,
                ..base
            },
            SkewPreset::Extreme => Self {
                skew_factor: 1.0,
                customer_nation_skew: 1.0,
                customer_segment_skew: 0.9,
                supplier_nation_skew: 0.9,
                supplier_region_skew: 0.8,
                part_brand_skew: 1.0,
                part_type_skew: 0.8,
                part_container_skew: 0.7,
                shipmode_skew: 0.9,
                order_priority_skew: 0.7,
                customer_order_skew: 1.0,
                part_popularity_skew: 1.0,
                supplier_volume_skew: 0.9,
                lineitem_per_order_skew: 0.7,
                order_date_skew: 0.8,
                order_recency_skew: 0.7,
                enable_hot_periods: true,
                hot_period_intensity: 0.8,
                enable_temporal_skew: true,
                ..base
            },
            SkewPreset::Realistic => Self {
                skew_factor: 0.6,
                customer_nation_skew: 0.7,
                customer_segment_skew: 0.5,
                part_brand_skew: 0.8,
                part_type_skew: 0.4,
                shipmode_skew: 0.6,
                customer_order_skew: 0.7,
                part_popularity_skew: 0.8,
                supplier_volume_skew: 0.6,
                order_recency_skew: 0.6,
                enable_hot_periods: true,
                hot_period_intensity: 0.7,
                enable_temporal_skew: true,
                ..base
            },
        }
    }

    pub fn float_option_mut(&mut self, name: &str) -> Option<&mut f64> {
        Some(match name {
            "skew_factor" => &mut self.skew_factor,
            "customer_nation_skew" => &mut self.customer_nation_skew,
            "customer_segment_skew" => &mut self.customer_segment_skew,
            "supplier_nation_skew" => &mut self.supplier_nation_skew,
            "supplier_region_skew" => &mut self.supplier_region_skew,
            "part_brand_skew" => &mut self.part_brand_skew,
            "part_type_skew" => &mut self.part_type_skew,
            "part_container_skew" => &mut self.part_container_skew,
            "order_priority_skew" => &mut self.order_priority_skew,
            "order_status_skew" => &mut self.order_status_skew,
            "shipmode_skew" => &mut self.shipmode_skew,
            "returnflag_skew" => &mut self.returnflag_skew,
            "customer_order_skew" => &mut self.customer_order_skew,
            "part_popularity_skew" => &mut self.part_popularity_skew,
            "supplier_volume_skew" => &mut self.supplier_volume_skew,
            "partsupp_skew" => &mut self.partsupp_skew,
            "lineitem_per_order_skew" => &mut self.lineitem_per_order_skew,
            "order_date_skew" => &mut self.order_date_skew,
            "order_recency_skew" => &mut self.order_recency_skew,
            "ship_date_seasonality" => &mut self.ship_date_seasonality,
            "hot_period_intensity" => &mut self.hot_period_intensity,
            "concentration_start" => &mut self.concentration_start,
            "concentration_end" => &mut self.concentration_end,
            _ => return None,
        })
    }

    pub fn flag_option_mut(&mut self, name: &str) -> Option<&mut bool> {
        Some(match name {
            "enable_attribute_skew" => &mut self.enable_attribute_skew,
            "enable_join_skew" => &mut self.enable_join_skew,
            "enable_temporal_skew" => &mut self.enable_temporal_skew,
            "enable_hot_periods" => &mut self.enable_hot_periods,
            _ => return None,
        })
    }

    fn float_options(&self) -> [(&'static str, f64); 23] {
        [
            ("skew_factor", self.skew_factor),
            ("customer_nation_skew", self.customer_nation_skew),
            ("customer_segment_skew", self.customer_segment_skew),
            ("supplier_nation_skew", self.supplier_nation_skew),
            ("supplier_region_skew", self.supplier_region_skew),
            ("part_brand_skew", self.part_brand_skew),
            ("part_type_skew", self.part_type_skew),
            ("part_container_skew", self.part_container_skew),
            ("order_priority_skew", self.order_priority_skew),
            ("order_status_skew", self.order_status_skew),
            ("shipmode_skew", self.shipmode_skew),
            ("returnflag_skew", self.returnflag_skew),
            ("customer_order_skew", self.customer_order_skew),
            ("part_popularity_skew", self.part_popularity_skew),
            ("supplier_volume_skew", self.supplier_volume_skew),
            ("partsupp_skew", self.partsupp_skew),
            ("lineitem_per_order_skew", self.lineitem_per_order_skew),
            ("order_date_skew", self.order_date_skew),
            ("order_recency_skew", self.order_recency_skew),
            ("ship_date_seasonality", self.ship_date_seasonality),
            ("hot_period_intensity", self.hot_period_intensity),
            ("concentration_start", self.concentration_start),
            ("concentration_end", self.concentration_end),
        ]
    }

    fn validate(&self) -> Result<(), Error> {
        let invalid = |option: &str, message: String| Error::InvalidOption {
            benchmark: BENCHMARK,
            option: option.into(),
            message,
        };
        for (name, value) in self.float_options() {
            if !(0.0..=1.0).contains(&value) {
                return Err(invalid(
                    name,
                    format!("must be between 0 and 1, got {value}"),
                ));
            }
        }
        if self.concentration_start > self.concentration_end {
            return Err(invalid(
                "concentration_start",
                format!(
                    "must not exceed concentration_end ({}), got {}",
                    self.concentration_end, self.concentration_start
                ),
            ));
        }
        Ok(())
    }
}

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
enum Sampler {
    Zipf(Zipf),
    Normal {
        std: f64,
        first: i64,
        count: u64,
    },
    Exponential {
        rate: f64,
        invert: bool,
        first: i64,
        count: u64,
    },
    Uniform {
        first: i64,
        count: u64,
    },
}

impl Sampler {
    fn new(distribution: SkewDistribution, skew: f64, first: i64, last: i64) -> Self {
        let count = (last - first + 1).max(1) as u64;
        match distribution {
            SkewDistribution::Zipfian => Self::Zipf(Zipf::new(skew, first, last)),
            SkewDistribution::Normal => Self::Normal {
                std: (0.5 * (1.0 - skew)).max(0.05),
                first,
                count,
            },
            SkewDistribution::Exponential => Self::Exponential {
                rate: 0.5 + skew * 4.5,
                invert: false,
                first,
                count,
            },
            SkewDistribution::Uniform => Self::Uniform { first, count },
        }
    }

    fn recency(skew: f64, first: i64, count: u64) -> Self {
        Self::Exponential {
            rate: 0.5 + skew * 4.0,
            invert: true,
            first,
            count,
        }
    }

    fn project(unit: f64, first: i64, count: u64) -> i64 {
        let value = libm::floor(unit * count as f64 + first as f64) as i64;
        value.clamp(first, first + count as i64 - 1)
    }

    fn sample(&self, draw: &mut Draw) -> i64 {
        match self {
            Self::Zipf(zipf) => zipf.sample(draw),
            Self::Normal { std, first, count } => {
                let normal = loop {
                    let u = draw.unit_f64() * 2.0 - 1.0;
                    let v = draw.unit_f64() * 2.0 - 1.0;
                    let s = u * u + v * v;
                    if s < 1.0 && s > 0.0 {
                        break u * (-2.0 * libm::log(s) / s).sqrt();
                    }
                };
                Self::project((0.5 + std * normal).clamp(0.0, 1.0), *first, *count)
            }
            Self::Exponential {
                rate,
                invert,
                first,
                count,
            } => {
                let wait = -libm::log(1.0 - draw.unit_f64()) / rate;
                let unit = wait / (wait + 1.0);
                let unit = if *invert { 1.0 - unit } else { unit };
                Self::project(unit, *first, *count)
            }
            Self::Uniform { first, count } => Self::project(draw.unit_f64(), *first, *count),
        }
    }
}

#[derive(Debug)]
enum Domain {
    Keys,
    Words(&'static [&'static str]),
    Days,
}

#[derive(Debug)]
struct Skew {
    column: &'static str,
    domain: Domain,
    sampler: Sampler,
}

impl Skew {
    fn keys(
        column: &'static str,
        distribution: SkewDistribution,
        skew: f64,
        first: i64,
        last: i64,
    ) -> Self {
        Self {
            column,
            domain: Domain::Keys,
            sampler: Sampler::new(distribution, skew, first, last),
        }
    }

    fn words(
        column: &'static str,
        distribution: SkewDistribution,
        skew: f64,
        words: &'static [&'static str],
    ) -> Self {
        Self {
            column,
            domain: Domain::Words(words),
            sampler: Sampler::new(distribution, skew, 0, words.len() as i64 - 1),
        }
    }

    fn days(column: &'static str, skew: f64) -> Self {
        Self {
            column,
            domain: Domain::Days,
            sampler: Sampler::recency(skew, FIRST_DATE_DAYS, DATE_SPAN_DAYS),
        }
    }

    fn column(&self, stream: &Stream, block: u64, rows: usize) -> ArrayRef {
        let mut draw = stream.block(block);
        let values = (0..rows).map(|_| self.sampler.sample(&mut draw));
        match &self.domain {
            Domain::Keys => Arc::new(Int64Array::from_iter_values(values)),
            Domain::Words(words) => Arc::new(StringArray::from_iter_values(
                values.map(|value| words[value as usize]),
            )),
            Domain::Days => Arc::new(Date32Array::from_iter_values(
                values.map(|value| value as i32),
            )),
        }
    }
}

fn domain(base: u64, scale_factor: f64) -> i64 {
    ((base as f64 * scale_factor) as i64).max(1)
}

fn skews(table: &str, scale_factor: f64, options: &TpchSkewOptions) -> Vec<Skew> {
    let distribution = options.distribution;
    let attributes = options.enable_attribute_skew;
    let joins = options.enable_join_skew;
    let temporal = options.enable_temporal_skew;
    let mut skews = Vec::new();
    match table {
        "customer" => {
            if options.customer_nation_skew > 0.0 {
                skews.push(Skew::keys(
                    "c_nationkey",
                    distribution,
                    options.customer_nation_skew,
                    0,
                    NATIONS - 1,
                ));
            }
            if options.customer_segment_skew > 0.0 {
                skews.push(Skew::words(
                    "c_mktsegment",
                    distribution,
                    options.customer_segment_skew,
                    &SEGMENTS,
                ));
            }
        }
        "supplier" => {
            if options.supplier_nation_skew > 0.0 {
                skews.push(Skew::keys(
                    "s_nationkey",
                    distribution,
                    options.supplier_nation_skew,
                    0,
                    NATIONS - 1,
                ));
            }
        }
        "part" => {
            if options.part_brand_skew > 0.0 {
                skews.push(Skew::words(
                    "p_brand",
                    distribution,
                    options.part_brand_skew,
                    &BRANDS,
                ));
            }
            if options.part_type_skew > 0.0 {
                skews.push(Skew::words(
                    "p_type",
                    distribution,
                    options.part_type_skew,
                    &TYPES,
                ));
            }
            if options.part_container_skew > 0.0 {
                skews.push(Skew::words(
                    "p_container",
                    distribution,
                    options.part_container_skew,
                    &CONTAINERS,
                ));
            }
        }
        "orders" => {
            if joins && options.customer_order_skew > 0.0 {
                skews.push(Skew::keys(
                    "o_custkey",
                    distribution,
                    options.customer_order_skew,
                    1,
                    domain(CUSTOMERS_SCALE, scale_factor),
                ));
            }
            if attributes && options.order_priority_skew > 0.0 {
                skews.push(Skew::words(
                    "o_orderpriority",
                    distribution,
                    options.order_priority_skew,
                    &PRIORITIES,
                ));
            }
            if temporal && options.order_date_skew > 0.0 {
                skews.push(Skew::days("o_orderdate", options.order_date_skew));
            }
        }
        "lineitem" => {
            if joins && options.part_popularity_skew > 0.0 {
                skews.push(Skew::keys(
                    "l_partkey",
                    distribution,
                    options.part_popularity_skew,
                    1,
                    domain(PARTS_SCALE, scale_factor),
                ));
            }
            if joins && options.supplier_volume_skew > 0.0 {
                skews.push(Skew::keys(
                    "l_suppkey",
                    distribution,
                    options.supplier_volume_skew,
                    1,
                    domain(SUPPLIERS_SCALE, scale_factor),
                ));
            }
            if attributes && options.shipmode_skew > 0.0 {
                skews.push(Skew::words(
                    "l_shipmode",
                    distribution,
                    options.shipmode_skew,
                    &SHIP_MODES,
                ));
            }
            if attributes && options.returnflag_skew > 0.0 {
                skews.push(Skew::words(
                    "l_returnflag",
                    distribution,
                    options.returnflag_skew,
                    &RETURN_FLAGS,
                ));
            }
            if temporal && options.ship_date_seasonality > 0.0 {
                skews.push(Skew::days("l_shipdate", options.ship_date_seasonality));
            }
        }
        _ => {}
    }
    skews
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
    fn new(table: &'static str, scale_factor: f64, seed: u64, options: &TpchSkewOptions) -> Self {
        let schema = schema::tpch(table).expect("every TPC-H table has a schema");
        let skews = skews(table, scale_factor, options)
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

    fn schema(&self, table: &str, _options: &GeneratorOptions) -> Option<SchemaRef> {
        schema::tpch(table)
    }

    fn check_options(&self, options: &GeneratorOptions) -> Result<(), Error> {
        match options {
            GeneratorOptions::Default => Ok(()),
            GeneratorOptions::TpchSkew(options) => options.validate(),
            other => Err(Error::OptionsMismatch {
                benchmark: Benchmark::Synthetic(super::SyntheticId::of(BENCHMARK)),
                options: other.kind(),
            }),
        }
    }

    fn valid_scale(&self, scale_factor: f64, _options: &GeneratorOptions) -> bool {
        if !scale_factor.is_finite() || scale_factor <= 0.0 {
            return false;
        }
        let parts = PARTS_SCALE as f64 * scale_factor;
        parts.is_finite() && parts <= MAX_PART_DOMAIN as f64
    }

    fn row_count(&self, table: &str, scale_factor: f64, _options: &GeneratorOptions) -> u64 {
        match table_name(table) {
            "lineitem" => cached_lineitem_layout(scale_factor)
                .map_or_else(|| tpch::row_count("lineitem", scale_factor), |l| l.rows()),
            other => tpch::row_count(other, scale_factor),
        }
    }

    fn open(
        &self,
        table: &str,
        scale_factor: f64,
        seed: u64,
        options: &GeneratorOptions,
    ) -> Arc<dyn Table> {
        Arc::new(SkewedTable::new(
            table_name(table),
            scale_factor,
            seed,
            &options.tpch_skew(),
        ))
    }

    fn splittable(&self, table: &str) -> bool {
        !matches!(table, "nation" | "region")
    }

    fn key_ranges(&self, scale_factor: f64, _options: &GeneratorOptions) -> Vec<KeyRange> {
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

    fn table_scales(&self, scale_factor: f64, options: &GeneratorOptions) -> Vec<TableScale> {
        TABLES
            .iter()
            .map(|table| {
                let rows = self.row_count(table, scale_factor, options);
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
        let skew = Skew::keys("l_suppkey", SkewDistribution::Zipfian, 0.4, 1, 10_000);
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
