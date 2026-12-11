use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use arrow::array::{ArrayRef, Date32Array, Float64Array, Int64Array, StringBuilder};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use super::calendar::{days_from_civil, days_in_month, weekday_from_monday};
use super::delimited::TextFormat;
use super::rng::{Draw, Stream, mix};
use super::{BLOCK_ROWS, Generator, Table, block_len};
use crate::GeneratorOptions;
use crate::generate::{KeyRange, key};
use crate::schema::{self, Column, Date, Fixed, Float64, Int, Text};

const BENCHMARK: &str = "flightdata";
const FIRST_YEAR: i64 = 1987;
const LAST_YEAR: i64 = 2024;
const LAST_MONTH: i64 = 12;
const MONTHS_PER_SCALE: f64 = 41.0;
const MAX_MONTHS: f64 = ((LAST_YEAR - FIRST_YEAR + 1) * 12) as f64;
const WEEKEND_FACTOR: f64 = 0.85;
const AIRLINES_CSV: &str = include_str!("flightdata_data/airlines.csv");
const AIRPORTS_CSV: &str = include_str!("flightdata_data/airports.csv");

const CARRIERS: [&str; 10] = ["AA", "DL", "UA", "WN", "B6", "AS", "NK", "F9", "HA", "OO"];
const AIRPORTS: [&str; 30] = [
    "ATL", "LAX", "ORD", "DFW", "DEN", "JFK", "SFO", "SEA", "LAS", "MCO", "EWR", "PHX", "IAH",
    "MIA", "BOS", "MSP", "DTW", "FLL", "PHL", "LGA", "BWI", "SLC", "CLT", "IAD", "DCA", "MDW",
    "TPA", "PDX", "SAN", "AUS",
];
const ROUTES: [(usize, usize, i64); 15] = [
    (0, 1, 1946),
    (0, 2, 587),
    (0, 3, 731),
    (1, 6, 337),
    (1, 7, 954),
    (1, 8, 236),
    (2, 5, 740),
    (2, 3, 802),
    (3, 1, 1235),
    (5, 1, 2475),
    (5, 13, 1090),
    (6, 7, 679),
    (4, 1, 862),
    (4, 2, 888),
    (11, 1, 370),
];
const DEP_MINUTES: [i64; 4] = [0, 15, 30, 45];
const CANCELLATION_CODES: [&str; 6] = ["A", "A", "B", "B", "C", "D"];

const FLIGHTS_COLUMNS: [Column; 28] = [
    ("flight_id", Int, true),
    ("flight_date", Date, true),
    ("year", Int, true),
    ("month", Int, true),
    ("day_of_month", Int, true),
    ("day_of_week", Int, true),
    ("reporting_airline", Text, true),
    ("flight_number", Int, true),
    ("origin", Text, true),
    ("dest", Text, true),
    ("crs_dep_time", Int, true),
    ("dep_time", Fixed(0), true),
    ("dep_delay", Fixed(1), true),
    ("crs_arr_time", Int, true),
    ("arr_time", Fixed(0), true),
    ("arr_delay", Fixed(1), true),
    ("cancelled", Int, true),
    ("cancellation_code", Text, true),
    ("diverted", Int, true),
    ("crs_elapsed_time", Fixed(0), true),
    ("actual_elapsed_time", Fixed(1), true),
    ("air_time", Fixed(1), true),
    ("distance", Fixed(0), true),
    ("carrier_delay", Fixed(1), true),
    ("weather_delay", Fixed(1), true),
    ("nas_delay", Fixed(1), true),
    ("security_delay", Fixed(1), true),
    ("late_aircraft_delay", Fixed(1), true),
];

const AIRLINES_COLUMNS: [Column; 2] = [("code", Text, true), ("name", Text, true)];

const AIRPORTS_COLUMNS: [Column; 6] = [
    ("code", Text, true),
    ("name", Text, true),
    ("city", Text, true),
    ("state", Text, true),
    ("latitude", Float64, true),
    ("longitude", Float64, true),
];

const COLUMNS: [(&str, &[Column]); 3] = [
    ("airlines", &AIRLINES_COLUMNS),
    ("airports", &AIRPORTS_COLUMNS),
    ("flights", &FLIGHTS_COLUMNS),
];

static SCHEMAS: LazyLock<HashMap<&'static str, SchemaRef>> =
    LazyLock::new(|| schema::build(&COLUMNS));

type Airline = (&'static str, &'static str);
type Airport = (
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    f64,
    f64,
);

static AIRLINES: LazyLock<Vec<Airline>> = LazyLock::new(|| {
    reference_rows(AIRLINES_CSV)
        .map(|row| (row[0], row[1]))
        .collect()
});

static AIRPORTS_TABLE: LazyLock<Vec<Airport>> = LazyLock::new(|| {
    reference_rows(AIRPORTS_CSV)
        .map(|row| {
            (
                row[0],
                row[1],
                row[2],
                row[3],
                row[4].parse().expect("latitude"),
                row[5].parse().expect("longitude"),
            )
        })
        .collect()
});

fn reference_rows(csv: &'static str) -> impl Iterator<Item = Vec<&'static str>> {
    csv.lines()
        .skip(1)
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.split(',').collect())
}

fn unavailable(year: i64, month: i64) -> bool {
    (year == 1987 && month <= 9) || (1990..=1999).contains(&year)
}

fn month_count(scale_factor: f64) -> usize {
    (scale_factor * MONTHS_PER_SCALE)
        .round_ties_even()
        .clamp(1.0, MAX_MONTHS) as usize
}

fn months(scale_factor: f64) -> Vec<(i64, i64)> {
    let wanted = month_count(scale_factor);
    let mut found = Vec::with_capacity(wanted);
    let (mut year, mut month) = (LAST_YEAR, LAST_MONTH);
    while found.len() < wanted && year >= FIRST_YEAR {
        if !unavailable(year, month) {
            found.push((year, month));
        }
        month -= 1;
        if month == 0 {
            month = 12;
            year -= 1;
        }
    }
    found
}

fn daily_flights(year: i64, month: i64) -> u64 {
    let (low, high) = match year {
        2020 => (5_000_u64, 12_000_u64),
        2021 => (12_000, 18_000),
        _ => (18_000, 25_000),
    };
    low + mix((year * 12 + month) as u64) % (high - low + 1)
}

#[derive(Debug)]
struct Day {
    year: i64,
    month: i64,
    day: i64,
    days: i64,
    weekday: i64,
    flights: u64,
}

fn calendar(scale_factor: f64) -> Vec<Day> {
    let mut days = Vec::new();
    for (year, month) in months(scale_factor) {
        let daily = daily_flights(year, month);
        for day in 1..=days_in_month(year, month) {
            let epoch_day = days_from_civil(year, month, day);
            let weekday = weekday_from_monday(epoch_day) + 1;
            let factor = if weekday >= 6 { WEEKEND_FACTOR } else { 1.0 };
            days.push(Day {
                year,
                month,
                day,
                days: epoch_day,
                weekday,
                flights: (daily as f64 * factor) as u64,
            });
        }
    }
    days
}

fn row_count(table: &str, scale_factor: f64) -> u64 {
    match table {
        "airlines" => AIRLINES.len() as u64,
        "airports" => AIRPORTS_TABLE.len() as u64,
        "flights" => calendar(scale_factor).iter().map(|day| day.flights).sum(),
        other => unreachable!("table {other:?} was validated by the caller"),
    }
}

fn flight_schema(table: &str) -> SchemaRef {
    SCHEMAS
        .get(table)
        .cloned()
        .expect("every flightdata table has a schema")
}

pub(super) struct Flightdata;

impl Generator for Flightdata {
    fn name(&self) -> &'static str {
        BENCHMARK
    }

    fn tables(&self) -> &'static [&'static str] {
        &["airlines", "airports", "flights"]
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
        match table {
            "airlines" => Arc::new(Airlines),
            "airports" => Arc::new(Airports),
            "flights" => {
                let days = calendar(scale_factor);
                let mut ends = Vec::with_capacity(days.len());
                let mut total = 0;
                for day in &days {
                    total += day.flights;
                    ends.push(total);
                }
                Arc::new(Flights {
                    rows: total,
                    days,
                    ends,
                    fields: Stream::new(BENCHMARK, "flights", "fields", seed),
                })
            }
            other => unreachable!("table {other:?} was validated by the caller"),
        }
    }

    fn key_ranges(&self, scale_factor: f64, _options: &GeneratorOptions) -> Vec<KeyRange> {
        vec![key(
            "flights",
            "flight_id",
            1,
            row_count("flights", scale_factor) as i64,
        )]
    }

    fn bounded_output(&self, table: &str) -> bool {
        table == "flights"
    }

    fn row_group_parquet(&self, table: &str) -> bool {
        self.bounded_output(table)
    }

    fn text_format(&self, _table: &str) -> TextFormat {
        TextFormat::csv(b',', true)
    }
}

fn text(mut builder: StringBuilder) -> ArrayRef {
    Arc::new(builder.finish())
}

fn int(values: Vec<i64>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
}

fn float(values: Vec<Option<f64>>) -> ArrayRef {
    Arc::new(Float64Array::from(values))
}

fn batch(schema: SchemaRef, columns: Vec<ArrayRef>) -> RecordBatch {
    RecordBatch::try_new(schema, columns).expect("generated columns match the schema")
}

fn tenths(value: f64) -> f64 {
    (value * 10.0).round_ties_even() / 10.0
}

fn clock(minutes: f64) -> f64 {
    let total = minutes.round_ties_even() as i64;
    (total.div_euclid(60).rem_euclid(24) * 100 + total.rem_euclid(60)) as f64
}

fn route_distance(origin: usize, dest: usize) -> Option<i64> {
    ROUTES
        .iter()
        .find(|(from, to, _)| *from == origin && *to == dest)
        .or_else(|| {
            ROUTES
                .iter()
                .find(|(from, to, _)| *from == dest && *to == origin)
        })
        .map(|(_, _, miles)| *miles)
}

#[derive(Debug)]
struct Airlines;

impl Table for Airlines {
    fn schema(&self) -> SchemaRef {
        flight_schema("airlines")
    }

    fn rows(&self) -> u64 {
        AIRLINES.len() as u64
    }

    fn block(&self, _index: u64) -> RecordBatch {
        let mut builders: [StringBuilder; 2] = std::array::from_fn(|_| StringBuilder::new());
        for (code, name) in AIRLINES.iter() {
            builders[0].append_value(code);
            builders[1].append_value(name);
        }
        batch(self.schema(), builders.into_iter().map(text).collect())
    }
}

#[derive(Debug)]
struct Airports;

impl Table for Airports {
    fn schema(&self) -> SchemaRef {
        flight_schema("airports")
    }

    fn rows(&self) -> u64 {
        AIRPORTS_TABLE.len() as u64
    }

    fn block(&self, _index: u64) -> RecordBatch {
        let mut builders: [StringBuilder; 4] = std::array::from_fn(|_| StringBuilder::new());
        let (mut latitude, mut longitude) = (Vec::new(), Vec::new());
        for (code, name, city, state, lat, lon) in AIRPORTS_TABLE.iter() {
            builders[0].append_value(code);
            builders[1].append_value(name);
            builders[2].append_value(city);
            builders[3].append_value(state);
            latitude.push(Some(*lat));
            longitude.push(Some(*lon));
        }
        let mut columns: Vec<ArrayRef> = builders.into_iter().map(text).collect();
        columns.push(float(latitude));
        columns.push(float(longitude));
        batch(self.schema(), columns)
    }
}

#[derive(Debug)]
struct Flights {
    rows: u64,
    days: Vec<Day>,
    ends: Vec<u64>,
    fields: Stream,
}

impl Table for Flights {
    fn schema(&self) -> SchemaRef {
        flight_schema("flights")
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    fn block(&self, index: u64) -> RecordBatch {
        let rows = block_len(self.rows, index);
        let first = index * BLOCK_ROWS;
        let mut draw = self.fields.block(index);
        let mut ids = Vec::with_capacity(rows);
        let mut dates = Vec::with_capacity(rows);
        let mut years = Vec::with_capacity(rows);
        let mut month_of = Vec::with_capacity(rows);
        let mut day_of = Vec::with_capacity(rows);
        let mut weekdays = Vec::with_capacity(rows);
        let mut carriers = StringBuilder::with_capacity(rows, rows * 2);
        let mut numbers = Vec::with_capacity(rows);
        let mut origins = StringBuilder::with_capacity(rows, rows * 3);
        let mut dests = StringBuilder::with_capacity(rows, rows * 3);
        let mut crs_dep = Vec::with_capacity(rows);
        let mut dep_time = Vec::with_capacity(rows);
        let mut dep_delay = Vec::with_capacity(rows);
        let mut crs_arr = Vec::with_capacity(rows);
        let mut arr_time = Vec::with_capacity(rows);
        let mut arr_delay = Vec::with_capacity(rows);
        let mut cancelled = Vec::with_capacity(rows);
        let mut codes = StringBuilder::with_capacity(rows, rows);
        let mut diverted = Vec::with_capacity(rows);
        let mut crs_elapsed = Vec::with_capacity(rows);
        let mut elapsed = Vec::with_capacity(rows);
        let mut air = Vec::with_capacity(rows);
        let mut distance = Vec::with_capacity(rows);
        let mut causes: [Vec<Option<f64>>; 5] = std::array::from_fn(|_| Vec::with_capacity(rows));
        let mut at = self.ends.partition_point(|end| *end <= first);
        for row in first..first + rows as u64 {
            while self.ends[at] <= row {
                at += 1;
            }
            let day = &self.days[at];
            let carrier = draw.below(CARRIERS.len() as u64) as usize;
            let origin = draw.below(AIRPORTS.len() as u64) as usize;
            let mut dest = draw.below(AIRPORTS.len() as u64 - 1) as usize;
            if dest >= origin {
                dest += 1;
            }
            let fallback = draw.range(200, 2_500);
            let miles = route_distance(origin, dest).unwrap_or(fallback);
            let dep_hour = draw.range(5, 22);
            let dep_minute = *draw.pick(&DEP_MINUTES);
            let scheduled = dep_hour * 100 + dep_minute;
            let crs_minutes = 60.max((60.0 + miles as f64 / 500.0 * 45.0) as i64);
            let arr_total = dep_hour * 60 + dep_minute + crs_minutes;
            let scheduled_arrival = (arr_total / 60 % 24) * 100 + arr_total % 60;
            let cancel_probability = if matches!(day.month, 1 | 2 | 12) {
                0.03
            } else {
                0.015
            };
            let is_cancelled = draw.unit_f64() < cancel_probability;
            let number = draw.range(1, 9_999);

            ids.push(row as i64 + 1);
            dates.push(day.days as i32);
            years.push(day.year);
            month_of.push(day.month);
            day_of.push(day.day);
            weekdays.push(day.weekday);
            carriers.append_value(CARRIERS[carrier]);
            numbers.push(number);
            origins.append_value(AIRPORTS[origin]);
            dests.append_value(AIRPORTS[dest]);
            crs_dep.push(scheduled);
            crs_arr.push(scheduled_arrival);
            crs_elapsed.push(Some(crs_minutes as f64));
            distance.push(Some(miles as f64));

            if is_cancelled {
                codes.append_value(*draw.pick(&CANCELLATION_CODES));
                cancelled.push(1);
                diverted.push(0);
                for column in [&mut dep_time, &mut dep_delay, &mut arr_time, &mut arr_delay] {
                    column.push(None);
                }
                elapsed.push(None);
                air.push(None);
                for cause in &mut causes {
                    cause.push(None);
                }
                continue;
            }
            codes.append_null();
            cancelled.push(0);
            let delay = if draw.unit_f64() < 0.22 {
                exponential(&mut draw, 25.0).min(300.0)
            } else {
                draw.uniform_f64(-10.0, 15.0)
            };
            let delay = tenths(delay);
            let departure = (dep_hour * 60 + dep_minute) as f64 + delay;
            let recovery = draw.uniform_f64(0.0, (delay.abs() * 0.3).min(15.0));
            let arrival_delay = tenths(delay - recovery);
            let arrival = arr_total as f64 + arrival_delay;
            let actual = crs_minutes as f64 + arrival_delay - delay;
            diverted.push(i64::from(draw.unit_f64() < 0.003));
            dep_time.push(Some(clock(departure)));
            dep_delay.push(Some(delay));
            arr_time.push(Some(clock(arrival)));
            arr_delay.push(Some(arrival_delay));
            elapsed.push(Some(tenths(actual)));
            air.push(Some(tenths(actual * 0.85)));
            if arrival_delay > 15.0 {
                let mut remaining = arrival_delay;
                let carrier_delay = tenths(remaining * draw.uniform_f64(0.0, 0.5));
                remaining -= carrier_delay;
                let weather = tenths(remaining * draw.uniform_f64(0.0, 0.4));
                remaining -= weather;
                let nas = tenths(remaining * draw.uniform_f64(0.0, 0.4));
                remaining -= nas;
                let security = tenths(remaining * draw.uniform_f64(0.0, 0.05));
                let late = tenths(arrival_delay - carrier_delay - weather - nas - security);
                for (cause, value) in
                    causes
                        .iter_mut()
                        .zip([carrier_delay, weather, nas, security, late])
                {
                    cause.push(Some(value));
                }
            } else {
                for cause in &mut causes {
                    cause.push(None);
                }
            }
        }
        let [carrier_delay, weather, nas, security, late] = causes;
        batch(
            self.schema(),
            vec![
                int(ids),
                Arc::new(Date32Array::from(dates)),
                int(years),
                int(month_of),
                int(day_of),
                int(weekdays),
                text(carriers),
                int(numbers),
                text(origins),
                text(dests),
                int(crs_dep),
                float(dep_time),
                float(dep_delay),
                int(crs_arr),
                float(arr_time),
                float(arr_delay),
                int(cancelled),
                text(codes),
                int(diverted),
                float(crs_elapsed),
                float(elapsed),
                float(air),
                float(distance),
                float(carrier_delay),
                float(weather),
                float(nas),
                float(security),
                float(late),
            ],
        )
    }
}

fn exponential(draw: &mut Draw, mean: f64) -> f64 {
    -mean * libm::log(1.0 - draw.unit_f64())
}
