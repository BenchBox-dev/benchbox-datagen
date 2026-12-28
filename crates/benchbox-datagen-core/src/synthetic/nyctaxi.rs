use std::collections::HashMap;
use std::fmt::Write;
use std::sync::{Arc, LazyLock};

use arrow::array::{
    ArrayRef, Decimal128Array, Float64Array, Int64Array, StringBuilder, TimestampMicrosecondArray,
};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use super::calendar::days_from_civil;
use super::delimited::TextFormat;
use super::rng::{Draw, Stream, Weighted};
use super::{BLOCK_ROWS, Generator, Table, block_len};
use crate::GeneratorOptions;
use crate::generate::{KeyRange, key};
use crate::schema::{self, Column, Fixed, Int, Kind, Text, Timestamp};

const BENCHMARK: &str = "nyctaxi";
const MONEY_PRECISION: u8 = 10;
const MONEY: Kind = Kind::Decimal128(MONEY_PRECISION, 2);
const YEAR: i64 = 2019;
const SAMPLE_DIVISOR: f64 = 10.0;
const ZONES_CSV: &str = include_str!("nyctaxi_data/taxi_zones.csv");
const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
const SECONDS_PER_DAY: i64 = 86_400;
const MAX_ZONE: i64 = 262;

const ALL_MONTHS: [i64; 12] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
const HVFHV_MONTHS: [i64; 11] = [2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
const YELLOW_HOURS: [i64; 13] = [8, 9, 17, 18, 12, 13, 14, 15, 16, 19, 20, 21, 22];
const GREEN_HOURS: [i64; 11] = [7, 8, 9, 17, 18, 19, 12, 13, 14, 15, 16];
const HVFHV_HOURS: [i64; 12] = [8, 9, 10, 17, 18, 19, 20, 21, 22, 23, 0, 1];
const FHV_HOURS: [i64; 9] = [8, 9, 10, 17, 18, 19, 20, 21, 22];
const POPULAR_ZONES: [i64; 12] = [132, 138, 161, 162, 163, 164, 186, 230, 234, 236, 237, 239];
const OUTER_BOROUGH_ZONES: [i64; 30] = [
    7, 8, 17, 21, 22, 25, 26, 33, 35, 36, 37, 39, 40, 49, 61, 62, 65, 69, 74, 76, 85, 103, 109,
    128, 129, 133, 143, 181, 189, 197,
];
const VENDORS: [i64; 2] = [1, 2];
const YELLOW_PASSENGERS: [i64; 6] = [1, 1, 1, 2, 2, 3];
const GREEN_PASSENGERS: [i64; 5] = [1, 1, 1, 2, 2];
const PAYMENTS: [i64; 4] = [1, 1, 1, 2];
const TRIP_TYPES: [i64; 3] = [1, 1, 2];
const LICENSES: [&str; 4] = ["HV0003", "HV0005", "HV0002", "HV0004"];
const LICENSE_WEIGHTS: [u32; 4] = [55, 30, 10, 5];

const TRIPS_COLUMNS: [Column; 20] = [
    ("trip_id", Int, true),
    ("vendor_id", Int, true),
    ("pickup_datetime", Timestamp, true),
    ("dropoff_datetime", Timestamp, true),
    ("passenger_count", Fixed(0), true),
    ("trip_distance", Fixed(2), true),
    ("pickup_location_id", Int, true),
    ("dropoff_location_id", Int, true),
    ("rate_code_id", Fixed(0), true),
    ("store_and_fwd_flag", Text, true),
    ("payment_type", Int, true),
    ("fare_amount", MONEY, true),
    ("extra", MONEY, true),
    ("mta_tax", MONEY, true),
    ("tip_amount", MONEY, true),
    ("tolls_amount", MONEY, true),
    ("improvement_surcharge", MONEY, true),
    ("congestion_surcharge", MONEY, true),
    ("airport_fee", MONEY, true),
    ("total_amount", MONEY, true),
];

const GREEN_COLUMNS: [Column; 21] = [
    ("trip_id", Int, true),
    ("vendor_id", Int, true),
    ("pickup_datetime", Timestamp, true),
    ("dropoff_datetime", Timestamp, true),
    ("store_and_fwd_flag", Text, true),
    ("rate_code_id", Fixed(0), true),
    ("pickup_location_id", Int, true),
    ("dropoff_location_id", Int, true),
    ("passenger_count", Fixed(0), true),
    ("trip_distance", Fixed(2), true),
    ("fare_amount", MONEY, true),
    ("extra", MONEY, true),
    ("mta_tax", MONEY, true),
    ("tip_amount", MONEY, true),
    ("tolls_amount", MONEY, true),
    ("ehail_fee", MONEY, true),
    ("improvement_surcharge", MONEY, true),
    ("total_amount", MONEY, true),
    ("payment_type", Int, true),
    ("trip_type", Int, true),
    ("congestion_surcharge", MONEY, true),
];

const HVFHV_COLUMNS: [Column; 25] = [
    ("trip_id", Int, true),
    ("hvfhs_license_num", Text, true),
    ("dispatching_base_num", Text, true),
    ("originating_base_num", Text, true),
    ("request_datetime", Timestamp, true),
    ("on_scene_datetime", Timestamp, true),
    ("pickup_datetime", Timestamp, true),
    ("dropoff_datetime", Timestamp, true),
    ("pickup_location_id", Int, true),
    ("dropoff_location_id", Int, true),
    ("trip_miles", Fixed(2), true),
    ("trip_time", Int, true),
    ("base_passenger_fare", MONEY, true),
    ("tolls", MONEY, true),
    ("bcf", MONEY, true),
    ("sales_tax", MONEY, true),
    ("congestion_surcharge", MONEY, true),
    ("airport_fee", MONEY, true),
    ("tips", MONEY, true),
    ("driver_pay", MONEY, true),
    ("shared_request_flag", Text, true),
    ("shared_match_flag", Text, true),
    ("access_a_ride_flag", Text, true),
    ("wav_request_flag", Text, true),
    ("wav_match_flag", Text, true),
];

const FHV_COLUMNS: [Column; 8] = [
    ("trip_id", Int, true),
    ("dispatching_base_num", Text, true),
    ("affiliated_base_number", Text, true),
    ("pickup_datetime", Timestamp, true),
    ("dropoff_datetime", Timestamp, true),
    ("pickup_location_id", Int, true),
    ("dropoff_location_id", Int, true),
    ("sr_flag", Text, true),
];

const ZONES_COLUMNS: [Column; 4] = [
    ("location_id", Int, true),
    ("borough", Text, true),
    ("zone", Text, true),
    ("service_zone", Text, true),
];

const COLUMNS: [(&str, &[Column]); 5] = [
    ("taxi_zones", &ZONES_COLUMNS),
    ("trips", &TRIPS_COLUMNS),
    ("green_trips", &GREEN_COLUMNS),
    ("hvfhv_trips", &HVFHV_COLUMNS),
    ("fhv_trips", &FHV_COLUMNS),
];

static SCHEMAS: LazyLock<HashMap<&'static str, SchemaRef>> =
    LazyLock::new(|| schema::build(&COLUMNS));

static ZONES: LazyLock<Vec<(i64, &'static str, &'static str, &'static str)>> =
    LazyLock::new(|| {
        ZONES_CSV
            .lines()
            .skip(1)
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                let mut fields = line.split(',');
                let mut next = || fields.next().expect("zone rows have four fields");
                (next().parse().expect("zone id"), next(), next(), next())
            })
            .collect()
    });

#[derive(Debug, Clone, Copy)]
struct Profile {
    monthly: u64,
    minimum: u64,
    months: &'static [i64],
}

const YELLOW: Profile = Profile {
    monthly: 10_000,
    minimum: 100,
    months: &ALL_MONTHS,
};
const GREEN: Profile = Profile {
    monthly: 2_000,
    minimum: 50,
    months: &ALL_MONTHS,
};
const HVFHV: Profile = Profile {
    monthly: 25_000,
    minimum: 100,
    months: &HVFHV_MONTHS,
};
const FHV: Profile = Profile {
    monthly: 1_000,
    minimum: 25,
    months: &ALL_MONTHS,
};

fn profile(table: &str) -> Profile {
    match table {
        "trips" => YELLOW,
        "green_trips" => GREEN,
        "hvfhv_trips" => HVFHV,
        "fhv_trips" => FHV,
        other => unreachable!("table {other:?} was validated by the caller"),
    }
}

fn trip_count(profile: Profile, scale_factor: f64) -> u64 {
    let sample_rate = (scale_factor / SAMPLE_DIVISOR).min(1.0);
    let monthly = profile
        .minimum
        .max((profile.monthly as f64 * sample_rate * 100.0) as u64);
    monthly * profile.months.len() as u64
}

fn row_count(table: &str, scale_factor: f64) -> u64 {
    match table {
        "taxi_zones" => ZONES.len() as u64,
        other => trip_count(profile(other), scale_factor),
    }
}

fn nyctaxi_schema(table: &str) -> SchemaRef {
    SCHEMAS
        .get(table)
        .cloned()
        .expect("every NYC taxi table has a schema")
}

pub(super) struct Nyctaxi;

impl Generator for Nyctaxi {
    fn name(&self) -> &'static str {
        BENCHMARK
    }

    fn tables(&self) -> &'static [&'static str] {
        &[
            "taxi_zones",
            "trips",
            "green_trips",
            "hvfhv_trips",
            "fhv_trips",
        ]
    }

    fn schema(&self, table: &str, _options: &GeneratorOptions) -> Option<SchemaRef> {
        SCHEMAS.get(table).cloned()
    }

    fn row_count(&self, table: &str, scale_factor: f64, _options: &GeneratorOptions) -> u64 {
        row_count(table, scale_factor)
    }

    fn open(
        &self,
        table: &str,
        scale_factor: f64,
        seed: u64,
        _options: &GeneratorOptions,
    ) -> Arc<dyn Table> {
        let rows = row_count(table, scale_factor);
        let fields = Stream::new(BENCHMARK, table, "fields", seed);
        match table {
            "taxi_zones" => Arc::new(Zones),
            "trips" => Arc::new(Metered {
                rows,
                fields,
                yellow: true,
            }),
            "green_trips" => Arc::new(Metered {
                rows,
                fields,
                yellow: false,
            }),
            "hvfhv_trips" => Arc::new(Hvfhv {
                rows,
                fields,
                licenses: Weighted::new(&LICENSE_WEIGHTS),
            }),
            "fhv_trips" => Arc::new(Fhv { rows, fields }),
            other => unreachable!("table {other:?} was validated by the caller"),
        }
    }

    fn key_ranges(&self, scale_factor: f64, _options: &GeneratorOptions) -> Vec<KeyRange> {
        let mut ranges = vec![key("taxi_zones", "location_id", 1, ZONES.len() as i64)];
        for table in ["trips", "green_trips", "hvfhv_trips", "fhv_trips"] {
            ranges.push(key(
                table,
                "trip_id",
                0,
                row_count(table, scale_factor) as i64 - 1,
            ));
        }
        ranges
    }

    fn bounded_output(&self, table: &str) -> bool {
        table != "taxi_zones"
    }

    fn row_group_parquet(&self, table: &str) -> bool {
        self.bounded_output(table)
    }

    fn text_format(&self, _table: &str) -> TextFormat {
        TextFormat::csv(b',', true)
    }
}

fn int(values: Vec<i64>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
}

fn float(values: Vec<f64>) -> ArrayRef {
    Arc::new(Float64Array::from(values))
}

fn times(values: Vec<i64>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from(values))
}

fn text(mut builder: StringBuilder) -> ArrayRef {
    Arc::new(builder.finish())
}

fn constant_text(value: &str, rows: usize) -> ArrayRef {
    let mut builder = StringBuilder::with_capacity(rows, rows * value.len());
    for _ in 0..rows {
        builder.append_value(value);
    }
    text(builder)
}

fn constant(value: f64, rows: usize) -> ArrayRef {
    float(vec![value; rows])
}

fn batch(schema: SchemaRef, columns: Vec<ArrayRef>) -> RecordBatch {
    RecordBatch::try_new(schema, columns).expect("generated columns match the schema")
}

fn hundredths(value: f64) -> f64 {
    (value * 100.0).round() / 100.0
}

/// An amount in whole cents: the two decimal places the delimited text prints.
fn cents(value: f64) -> i128 {
    (value * 100.0).round() as i128
}

fn money(cents: Vec<i128>) -> ArrayRef {
    let array = Decimal128Array::from(cents)
        .with_precision_and_scale(MONEY_PRECISION, 2)
        .expect("decimal(10,2) is a valid type");
    array
        .validate_decimal_precision(MONEY_PRECISION)
        .expect("generated money fits decimal(10,2)");
    Arc::new(array)
}

fn exponential(draw: &mut Draw, scale: f64) -> f64 {
    -scale * libm::log(1.0 - draw.unit_f64())
}

fn pickup_micros(draw: &mut Draw, hours: &[i64], months: &[i64]) -> i64 {
    let hour = *draw.pick(hours);
    let minute = draw.below(60) as i64;
    let day = draw.range(1, 28);
    let month = *draw.pick(months);
    let seconds = days_from_civil(YEAR, month, day) * SECONDS_PER_DAY + hour * 3_600 + minute * 60;
    seconds * MICROS_PER_SECOND
}

fn base_number(draw: &mut Draw, out: &mut String) {
    out.clear();
    write!(out, "B{}", draw.range(100_000, 999_998)).expect("string write");
}

fn zone(draw: &mut Draw) -> i64 {
    draw.range(1, MAX_ZONE)
}

fn flag(draw: &mut Draw, above: f64) -> &'static str {
    if draw.unit_f64() > above { "Y" } else { "N" }
}

#[derive(Debug)]
struct Zones;

impl Table for Zones {
    fn schema(&self) -> SchemaRef {
        nyctaxi_schema("taxi_zones")
    }

    fn rows(&self) -> u64 {
        ZONES.len() as u64
    }

    fn block(&self, _index: u64) -> RecordBatch {
        let mut ids = Vec::with_capacity(ZONES.len());
        let mut builders: [StringBuilder; 3] = std::array::from_fn(|_| StringBuilder::new());
        for (id, borough, zone, service) in ZONES.iter() {
            ids.push(*id);
            builders[0].append_value(borough);
            builders[1].append_value(zone);
            builders[2].append_value(service);
        }
        let mut columns = vec![int(ids)];
        columns.extend(builders.into_iter().map(text));
        batch(self.schema(), columns)
    }
}

#[derive(Debug)]
struct Metered {
    rows: u64,
    fields: Stream,
    yellow: bool,
}

impl Table for Metered {
    fn schema(&self) -> SchemaRef {
        nyctaxi_schema(if self.yellow { "trips" } else { "green_trips" })
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    fn block(&self, index: u64) -> RecordBatch {
        let rows = block_len(self.rows, index);
        let first = index * BLOCK_ROWS;
        let mut draw = self.fields.block(index);
        let yellow = self.yellow;
        let (hours, zones, passengers): (&[i64], &[i64], &[i64]) = if yellow {
            (&YELLOW_HOURS, &POPULAR_ZONES, &YELLOW_PASSENGERS)
        } else {
            (&GREEN_HOURS, &OUTER_BOROUGH_ZONES, &GREEN_PASSENGERS)
        };
        let (offset, duration_scale, distance_scale) = if yellow {
            (10.0, 15.0, 3.0)
        } else {
            (8.0, 12.0, 2.5)
        };
        let (extra_scale, tip_threshold, toll_scale, total_factor) = if yellow {
            (2.0, 0.3, 5.0, 1.2)
        } else {
            (1.0, 0.35, 4.0, 1.18)
        };
        let mut ids = Vec::with_capacity(rows);
        let mut vendor = Vec::with_capacity(rows);
        let mut pickup = Vec::with_capacity(rows);
        let mut dropoff = Vec::with_capacity(rows);
        let mut passenger = Vec::with_capacity(rows);
        let mut distance = Vec::with_capacity(rows);
        let mut pickup_zone = Vec::with_capacity(rows);
        let mut dropoff_zone = Vec::with_capacity(rows);
        let mut payment = Vec::with_capacity(rows);
        let mut trip_type = Vec::with_capacity(rows);
        let mut fare = Vec::with_capacity(rows);
        let mut extra = Vec::with_capacity(rows);
        let mut tip = Vec::with_capacity(rows);
        let mut tolls = Vec::with_capacity(rows);
        let mut congestion = Vec::with_capacity(rows);
        let mut total = Vec::with_capacity(rows);
        for row in first..first + rows as u64 {
            let start = pickup_micros(&mut draw, hours, &ALL_MONTHS);
            let minutes = (offset + exponential(&mut draw, duration_scale)) as i64;
            let miles = exponential(&mut draw, distance_scale).max(0.1);
            let metered = 2.5 + miles * 2.5 + minutes as f64 * 0.35;
            ids.push(row as i64);
            vendor.push(*draw.pick(&VENDORS));
            pickup.push(start);
            dropoff.push(start + minutes * MICROS_PER_MINUTE);
            passenger.push(*draw.pick(passengers) as f64);
            distance.push(hundredths(miles));
            pickup_zone.push(*draw.pick(zones));
            dropoff_zone.push(*draw.pick(zones));
            extra.push(cents(draw.unit_f64() * extra_scale));
            tip.push(if draw.unit_f64() > tip_threshold {
                cents(metered * 0.15)
            } else {
                0
            });
            tolls.push(if draw.unit_f64() > 0.9 {
                cents(draw.unit_f64() * toll_scale)
            } else {
                0
            });
            fare.push(cents(metered));
            total.push(cents(metered * total_factor));
            payment.push(*draw.pick(&PAYMENTS));
            if !yellow {
                trip_type.push(*draw.pick(&TRIP_TYPES));
            }
            congestion.push(if draw.unit_f64() > 0.5 { 250 } else { 0 });
        }
        let flags = constant_text("N", rows);
        let schema = self.schema();
        if yellow {
            batch(
                schema,
                vec![
                    int(ids),
                    int(vendor),
                    times(pickup),
                    times(dropoff),
                    float(passenger),
                    float(distance),
                    int(pickup_zone),
                    int(dropoff_zone),
                    constant(1.0, rows),
                    flags,
                    int(payment),
                    money(fare),
                    money(extra),
                    money(vec![50; rows]),
                    money(tip),
                    money(tolls),
                    money(vec![30; rows]),
                    money(congestion),
                    money(vec![0; rows]),
                    money(total),
                ],
            )
        } else {
            batch(
                schema,
                vec![
                    int(ids),
                    int(vendor),
                    times(pickup),
                    times(dropoff),
                    flags,
                    constant(1.0, rows),
                    int(pickup_zone),
                    int(dropoff_zone),
                    float(passenger),
                    float(distance),
                    money(fare),
                    money(extra),
                    money(vec![50; rows]),
                    money(tip),
                    money(tolls),
                    money(vec![0; rows]),
                    money(vec![30; rows]),
                    money(total),
                    int(payment),
                    int(trip_type),
                    money(congestion),
                ],
            )
        }
    }
}

#[derive(Debug)]
struct Hvfhv {
    rows: u64,
    fields: Stream,
    licenses: Weighted,
}

impl Table for Hvfhv {
    fn schema(&self) -> SchemaRef {
        nyctaxi_schema("hvfhv_trips")
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    fn block(&self, index: u64) -> RecordBatch {
        let rows = block_len(self.rows, index);
        let first = index * BLOCK_ROWS;
        let mut draw = self.fields.block(index);
        let mut ids = Vec::with_capacity(rows);
        let mut license = StringBuilder::with_capacity(rows, rows * 6);
        let mut base = StringBuilder::with_capacity(rows, rows * 7);
        let mut request = Vec::with_capacity(rows);
        let mut pickup = Vec::with_capacity(rows);
        let mut dropoff = Vec::with_capacity(rows);
        let mut pickup_zone = Vec::with_capacity(rows);
        let mut dropoff_zone = Vec::with_capacity(rows);
        let mut miles = Vec::with_capacity(rows);
        let mut trip_time = Vec::with_capacity(rows);
        let mut fare = Vec::with_capacity(rows);
        let mut tolls = Vec::with_capacity(rows);
        let mut bcf = Vec::with_capacity(rows);
        let mut tax = Vec::with_capacity(rows);
        let mut congestion = Vec::with_capacity(rows);
        let mut tips = Vec::with_capacity(rows);
        let mut pay = Vec::with_capacity(rows);
        let mut shared_request = StringBuilder::with_capacity(rows, rows);
        let mut shared_match = StringBuilder::with_capacity(rows, rows);
        let mut wav_request = StringBuilder::with_capacity(rows, rows);
        let mut wav_match = StringBuilder::with_capacity(rows, rows);
        let mut scratch = String::new();
        for row in first..first + rows as u64 {
            let start = pickup_micros(&mut draw, &HVFHV_HOURS, &HVFHV_MONTHS);
            let wait = (2.0 + exponential(&mut draw, 5.0)) as i64;
            let minutes = (8.0 + exponential(&mut draw, 18.0)) as i64;
            let distance = exponential(&mut draw, 4.5).max(0.1);
            let mut base_fare = 2.5 + distance * 1.8 + minutes as f64 * 0.3;
            if draw.unit_f64() > 0.85 {
                base_fare *= 1.5 + draw.unit_f64();
            }
            license.append_value(LICENSES[self.licenses.sample(&mut draw)]);
            base_number(&mut draw, &mut scratch);
            base.append_value(&scratch);
            let shared = draw.unit_f64() > 0.75;
            ids.push(row as i64);
            request.push(start - wait * MICROS_PER_MINUTE);
            pickup.push(start);
            dropoff.push(start + minutes * MICROS_PER_MINUTE);
            pickup_zone.push(zone(&mut draw));
            dropoff_zone.push(zone(&mut draw));
            miles.push(hundredths(distance));
            trip_time.push(minutes * 60);
            fare.push(cents(base_fare));
            tolls.push(if draw.unit_f64() > 0.9 {
                cents(draw.unit_f64() * 4.0)
            } else {
                0
            });
            bcf.push(cents(base_fare * 0.025));
            tax.push(cents(base_fare * 0.089));
            congestion.push(if draw.unit_f64() > 0.5 { 275 } else { 0 });
            tips.push(if draw.unit_f64() > 0.55 {
                cents(base_fare * 0.2)
            } else {
                0
            });
            pay.push(cents(base_fare * 0.6));
            shared_request.append_value(if shared { "Y" } else { "N" });
            shared_match.append_value(if shared && draw.unit_f64() > 0.5 {
                "Y"
            } else {
                "N"
            });
            wav_request.append_value(flag(&mut draw, 0.95));
            wav_match.append_value(flag(&mut draw, 0.97));
        }
        let on_scene = pickup.clone();
        let originating = base.finish_cloned();
        batch(
            self.schema(),
            vec![
                int(ids),
                text(license),
                text(base),
                Arc::new(originating),
                times(request),
                times(on_scene),
                times(pickup),
                times(dropoff),
                int(pickup_zone),
                int(dropoff_zone),
                float(miles),
                int(trip_time),
                money(fare),
                money(tolls),
                money(bcf),
                money(tax),
                money(congestion),
                money(vec![0; rows]),
                money(tips),
                money(pay),
                text(shared_request),
                text(shared_match),
                constant_text("N", rows),
                text(wav_request),
                text(wav_match),
            ],
        )
    }
}

#[derive(Debug)]
struct Fhv {
    rows: u64,
    fields: Stream,
}

impl Table for Fhv {
    fn schema(&self) -> SchemaRef {
        nyctaxi_schema("fhv_trips")
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    fn block(&self, index: u64) -> RecordBatch {
        let rows = block_len(self.rows, index);
        let first = index * BLOCK_ROWS;
        let mut draw = self.fields.block(index);
        let mut ids = Vec::with_capacity(rows);
        let mut base = StringBuilder::with_capacity(rows, rows * 7);
        let mut pickup = Vec::with_capacity(rows);
        let mut dropoff = Vec::with_capacity(rows);
        let mut pickup_zone = Vec::with_capacity(rows);
        let mut dropoff_zone = Vec::with_capacity(rows);
        let mut shared = StringBuilder::with_capacity(rows, rows);
        let mut scratch = String::new();
        for row in first..first + rows as u64 {
            let start = pickup_micros(&mut draw, &FHV_HOURS, &ALL_MONTHS);
            let minutes = (12.0 + exponential(&mut draw, 18.0)) as i64;
            base_number(&mut draw, &mut scratch);
            base.append_value(&scratch);
            ids.push(row as i64);
            pickup.push(start);
            dropoff.push(start + minutes * MICROS_PER_MINUTE);
            pickup_zone.push(zone(&mut draw));
            dropoff_zone.push(zone(&mut draw));
            shared.append_value(flag(&mut draw, 0.95));
        }
        let affiliated = base.finish_cloned();
        batch(
            self.schema(),
            vec![
                int(ids),
                text(base),
                Arc::new(affiliated),
                times(pickup),
                times(dropoff),
                int(pickup_zone),
                int(dropoff_zone),
                text(shared),
            ],
        )
    }
}
