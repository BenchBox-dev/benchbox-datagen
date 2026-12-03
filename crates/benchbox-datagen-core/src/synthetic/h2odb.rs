use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use arrow::array::{
    ArrayRef, Decimal128Array, Int64Array, StringBuilder, TimestampMicrosecondArray,
};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use super::calendar::days_from_civil;
use super::rng::{Stream, Weighted};
use super::{Generator, Table, block_len};
use crate::GeneratorOptions;
use crate::generate::KeyRange;
use crate::schema::{self, Column, DecimalTrimmed, Int, Text, Timestamp};

const BENCHMARK: &str = "h2odb";
const TRIPS_PER_SCALE: u64 = 10_000_000;
const MAX_TRIPS: u64 = 1 << 53;
const FIRST_DATE: (i64, i64, i64) = (2015, 1, 1);
const LAST_DATE: (i64, i64, i64) = (2019, 12, 31);
const MIN_LONGITUDE: i64 = -74_259_100;
const MAX_LONGITUDE: i64 = -73_700_400;
const MIN_LATITUDE: i64 = 40_477_400;
const MAX_LATITUDE: i64 = 40_917_600;
const COORDINATE_SCALE: i128 = 100_000_000;
const MIN_DISTANCE_CENTS: i64 = 10;
const MAX_DISTANCE_CENTS: i64 = 5_000;
const MIN_DURATION_MINUTES: i64 = 5;
const MAX_DURATION_MINUTES: i64 = 120;
const MIN_LOCATION: i64 = 1;
const MAX_LOCATION: i64 = 263;
const MTA_TAX_CENTS: i64 = 50;
const IMPROVEMENT_SURCHARGE_CENTS: i64 = 30;
const BASE_FARE_CENTS: i64 = 250;
const MICROS_PER_SECOND: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;

const HOUR_WEIGHTS: [u32; 24] = [
    2, 1, 1, 1, 2, 3, 5, 7, 8, 9, 9, 8, 8, 8, 8, 9, 10, 11, 10, 9, 8, 6, 4, 3,
];
const PASSENGER_WEIGHTS: [u32; 6] = [70, 15, 8, 4, 2, 1];
const FLAG_WEIGHTS: [u32; 2] = [5, 95];
const FLAGS: [&str; 2] = ["Y", "N"];
const EXTRAS_CENTS: [i64; 3] = [0, 50, 100];
const TOLL_WEIGHTS: [u32; 3] = [90, 7, 3];
const TOLLS_CENTS: [i64; 3] = [0, 554, 850];
const CONGESTION_WEIGHTS: [u32; 2] = [70, 30];
const CONGESTION_CENTS: [i64; 2] = [0, 250];

const COLUMNS: [(&str, &[Column]); 1] = [(
    "trips",
    &[
        ("vendor_id", Int, true),
        ("pickup_datetime", Timestamp, true),
        ("dropoff_datetime", Timestamp, true),
        ("passenger_count", Int, true),
        ("trip_distance", DecimalTrimmed(8, 2), true),
        ("pickup_longitude", DecimalTrimmed(18, 14), true),
        ("pickup_latitude", DecimalTrimmed(18, 14), true),
        ("rate_code_id", Int, true),
        ("store_and_fwd_flag", Text, true),
        ("dropoff_longitude", DecimalTrimmed(18, 14), true),
        ("dropoff_latitude", DecimalTrimmed(18, 14), true),
        ("payment_type", Int, true),
        ("fare_amount", DecimalTrimmed(8, 2), true),
        ("extra", DecimalTrimmed(8, 2), true),
        ("mta_tax", DecimalTrimmed(8, 2), true),
        ("tip_amount", DecimalTrimmed(8, 2), true),
        ("tolls_amount", DecimalTrimmed(8, 2), true),
        ("improvement_surcharge", DecimalTrimmed(8, 2), true),
        ("total_amount", DecimalTrimmed(8, 2), true),
        ("pickup_location_id", Int, true),
        ("dropoff_location_id", Int, true),
        ("congestion_surcharge", DecimalTrimmed(8, 2), true),
    ],
)];

static SCHEMAS: LazyLock<HashMap<&'static str, SchemaRef>> =
    LazyLock::new(|| schema::build(&COLUMNS));

pub(super) struct H2odb;

impl Generator for H2odb {
    fn name(&self) -> &'static str {
        BENCHMARK
    }

    fn tables(&self) -> &'static [&'static str] {
        &["trips"]
    }

    fn schema(&self, table: &str, _options: &GeneratorOptions) -> Option<SchemaRef> {
        SCHEMAS.get(table).cloned()
    }

    fn row_count(&self, _table: &str, scale_factor: f64, _options: &GeneratorOptions) -> u64 {
        trips(scale_factor)
    }

    fn open(
        &self,
        _table: &str,
        scale_factor: f64,
        seed: u64,
        _options: &GeneratorOptions,
    ) -> Arc<dyn Table> {
        Arc::new(Trips::new(trips(scale_factor), seed))
    }

    fn valid_scale(&self, scale_factor: f64, _options: &GeneratorOptions) -> bool {
        if !scale_factor.is_finite() || scale_factor <= 0.0 {
            return false;
        }
        let rows = TRIPS_PER_SCALE as f64 * scale_factor;
        rows.is_finite() && rows <= MAX_TRIPS as f64
    }

    fn bounded_output(&self, _table: &str) -> bool {
        true
    }

    fn key_ranges(&self, _scale_factor: f64, _options: &GeneratorOptions) -> Vec<KeyRange> {
        Vec::new()
    }
}

fn trips(scale_factor: f64) -> u64 {
    ((TRIPS_PER_SCALE as f64 * scale_factor) as u64).max(1)
}

fn decimal(values: Vec<i128>, precision: u8, scale: i8) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(precision, scale)
            .expect("generated decimals fit their precision"),
    )
}

fn cents(values: Vec<i64>) -> ArrayRef {
    decimal(values.into_iter().map(i128::from).collect(), 8, 2)
}

fn coordinates(values: Vec<i64>) -> ArrayRef {
    decimal(
        values
            .into_iter()
            .map(|micro| i128::from(micro) * COORDINATE_SCALE)
            .collect(),
        18,
        14,
    )
}

#[derive(Debug)]
struct Trips {
    rows: u64,
    stream: Stream,
    hours: Weighted,
    passengers: Weighted,
    flags: Weighted,
    tolls: Weighted,
    congestion: Weighted,
    first_day: i64,
    days: i64,
}

impl Trips {
    fn new(rows: u64, seed: u64) -> Self {
        let first_day = days_from_civil(FIRST_DATE.0, FIRST_DATE.1, FIRST_DATE.2);
        let last_day = days_from_civil(LAST_DATE.0, LAST_DATE.1, LAST_DATE.2);
        Self {
            rows,
            stream: Stream::new(BENCHMARK, "trips", "fields", seed),
            hours: Weighted::new(&HOUR_WEIGHTS),
            passengers: Weighted::new(&PASSENGER_WEIGHTS),
            flags: Weighted::new(&FLAG_WEIGHTS),
            tolls: Weighted::new(&TOLL_WEIGHTS),
            congestion: Weighted::new(&CONGESTION_WEIGHTS),
            first_day,
            days: last_day - first_day + 1,
        }
    }
}

fn round_ties_even(value: f64) -> i64 {
    value.round_ties_even() as i64
}

impl Table for Trips {
    fn schema(&self) -> SchemaRef {
        SCHEMAS["trips"].clone()
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    fn block(&self, index: u64) -> RecordBatch {
        let rows = block_len(self.rows, index);
        let mut draw = self.stream.block(index);
        let mut vendor = Vec::with_capacity(rows);
        let mut pickup = Vec::with_capacity(rows);
        let mut dropoff = Vec::with_capacity(rows);
        let mut passengers = Vec::with_capacity(rows);
        let mut distance = Vec::with_capacity(rows);
        let mut pickup_lon = Vec::with_capacity(rows);
        let mut pickup_lat = Vec::with_capacity(rows);
        let mut rate = Vec::with_capacity(rows);
        let mut flags = StringBuilder::with_capacity(rows, rows);
        let mut dropoff_lon = Vec::with_capacity(rows);
        let mut dropoff_lat = Vec::with_capacity(rows);
        let mut payment = Vec::with_capacity(rows);
        let mut fare = Vec::with_capacity(rows);
        let mut extra = Vec::with_capacity(rows);
        let mut tax = Vec::with_capacity(rows);
        let mut tip = Vec::with_capacity(rows);
        let mut tolls = Vec::with_capacity(rows);
        let mut surcharge = Vec::with_capacity(rows);
        let mut total = Vec::with_capacity(rows);
        let mut pickup_location = Vec::with_capacity(rows);
        let mut dropoff_location = Vec::with_capacity(rows);
        let mut congestion = Vec::with_capacity(rows);
        for _ in 0..rows {
            let day = self.first_day + draw.below(self.days as u64) as i64;
            let hour = self.hours.sample(&mut draw) as i64;
            let minute = draw.range(0, 59);
            let second = draw.range(0, 59);
            let pickup_seconds = day * SECONDS_PER_DAY + hour * 3_600 + minute * 60 + second;
            let duration = draw.range(MIN_DURATION_MINUTES, MAX_DURATION_MINUTES);
            vendor.push(draw.range(1, 2));
            passengers.push(self.passengers.sample(&mut draw) as i64 + 1);
            let lon_a = draw.range(MIN_LONGITUDE, MAX_LONGITUDE);
            let lat_a = draw.range(MIN_LATITUDE, MAX_LATITUDE);
            let lon_b = draw.range(MIN_LONGITUDE, MAX_LONGITUDE);
            let lat_b = draw.range(MIN_LATITUDE, MAX_LATITUDE);
            let (d_lat, d_lon) = ((lat_b - lat_a) as f64, (lon_b - lon_a) as f64);
            let miles_cents =
                round_ties_even((d_lat * d_lat + d_lon * d_lon).sqrt() * 69.0 / 10_000.0)
                    .clamp(MIN_DISTANCE_CENTS, MAX_DISTANCE_CENTS);
            rate.push(draw.range(1, 6));
            flags.append_value(FLAGS[self.flags.sample(&mut draw)]);
            let pickup_id = draw.range(MIN_LOCATION, MAX_LOCATION);
            let dropoff_id = draw.range(MIN_LOCATION, MAX_LOCATION);
            let payment_type = draw.range(1, 4);
            let fare_cents = BASE_FARE_CENTS + round_ties_even(miles_cents as f64 * 2.5);
            let extra_cents = *draw.pick(&EXTRAS_CENTS);
            let tip_cents = if payment_type == 1 {
                round_ties_even(fare_cents as f64 * draw.uniform_f64(0.10, 0.25))
            } else {
                0
            };
            let toll_cents = TOLLS_CENTS[self.tolls.sample(&mut draw)];
            let congestion_cents = CONGESTION_CENTS[self.congestion.sample(&mut draw)];
            pickup.push(pickup_seconds * MICROS_PER_SECOND);
            dropoff.push((pickup_seconds + duration * 60) * MICROS_PER_SECOND);
            distance.push(miles_cents);
            pickup_lon.push(lon_a);
            pickup_lat.push(lat_a);
            dropoff_lon.push(lon_b);
            dropoff_lat.push(lat_b);
            payment.push(payment_type);
            fare.push(fare_cents);
            extra.push(extra_cents);
            tax.push(MTA_TAX_CENTS);
            tip.push(tip_cents);
            tolls.push(toll_cents);
            surcharge.push(IMPROVEMENT_SURCHARGE_CENTS);
            total.push(
                fare_cents
                    + extra_cents
                    + MTA_TAX_CENTS
                    + tip_cents
                    + toll_cents
                    + IMPROVEMENT_SURCHARGE_CENTS
                    + congestion_cents,
            );
            pickup_location.push(pickup_id);
            dropoff_location.push(dropoff_id);
            congestion.push(congestion_cents);
        }
        let ints = |values: Vec<i64>| -> ArrayRef { Arc::new(Int64Array::from(values)) };
        let stamps =
            |values: Vec<i64>| -> ArrayRef { Arc::new(TimestampMicrosecondArray::from(values)) };
        RecordBatch::try_new(
            self.schema(),
            vec![
                ints(vendor),
                stamps(pickup),
                stamps(dropoff),
                ints(passengers),
                cents(distance),
                coordinates(pickup_lon),
                coordinates(pickup_lat),
                ints(rate),
                Arc::new(flags.finish()),
                coordinates(dropoff_lon),
                coordinates(dropoff_lat),
                ints(payment),
                cents(fare),
                cents(extra),
                cents(tax),
                cents(tip),
                cents(tolls),
                cents(surcharge),
                cents(total),
                ints(pickup_location),
                ints(dropoff_location),
                cents(congestion),
            ],
        )
        .expect("generated columns match the schema")
    }
}
