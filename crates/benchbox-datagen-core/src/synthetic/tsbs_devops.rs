use std::collections::HashMap;
use std::f64::consts::FRAC_1_SQRT_2;
use std::fmt::Write;
use std::sync::{Arc, LazyLock, Mutex, OnceLock};

use arrow::array::{ArrayRef, Float64Array, Int64Array, StringBuilder, TimestampMicrosecondArray};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use super::calendar::days_from_civil;
use super::delimited::TextFormat;
use super::rng::{Draw, Stream};
use super::{BLOCK_ROWS, Generator, Table, block_len};
use crate::generate::KeyRange;
use crate::schema::{self, Column, Fixed, Int, Text, Timestamp};
use crate::{Error, GeneratorOptions};

const BENCHMARK: &str = "tsbs_devops";
const HOSTS_PER_SCALE: f64 = 100.0;
const MIN_HOSTS: u64 = 10;
const DEFAULT_DURATION_DAYS: u64 = 2;
const DEFAULT_INTERVAL_SECONDS: u64 = 10;
const MAX_DURATION_DAYS: u64 = 36_500;
const SECONDS_PER_DAY: u64 = 24 * 60 * 60;
const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = SECONDS_PER_DAY as i64 * MICROS_PER_SECOND;
const START_MICROS: i64 = 1_704_067_200_000_000;
const FIRST_MICROS: i64 = -719_162 * MICROS_PER_DAY;
const END_MICROS: i64 = 2_932_897 * MICROS_PER_DAY;
const GC_PERIOD: u64 = 360;
const GIB: i64 = 1 << 30;
const CHECKPOINT_STEPS: u64 = BLOCK_ROWS;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TsbsDevopsOptions {
    pub num_hosts: Option<u64>,
    pub duration_days: u64,
    pub interval_seconds: u64,
    pub start_micros: i64,
}

impl Default for TsbsDevopsOptions {
    fn default() -> Self {
        Self {
            num_hosts: None,
            duration_days: DEFAULT_DURATION_DAYS,
            interval_seconds: DEFAULT_INTERVAL_SECONDS,
            start_micros: START_MICROS,
        }
    }
}

impl TsbsDevopsOptions {
    #[allow(clippy::too_many_arguments)]
    pub fn civil_micros(
        year: i64,
        month: i64,
        day: i64,
        hour: i64,
        minute: i64,
        second: i64,
        microsecond: i64,
    ) -> i64 {
        days_from_civil(year, month, day) * MICROS_PER_DAY
            + ((hour * 60 + minute) * 60 + second) * MICROS_PER_SECOND
            + microsecond
    }

    fn invalid(option: &str, message: String) -> Error {
        Error::InvalidOption {
            benchmark: BENCHMARK,
            option: option.into(),
            message,
        }
    }

    fn validate(&self) -> Result<(), Error> {
        if self.num_hosts == Some(0) {
            return Err(Self::invalid(
                "num_hosts",
                "must be at least 1, got 0".into(),
            ));
        }
        if !(1..=MAX_DURATION_DAYS).contains(&self.duration_days) {
            return Err(Self::invalid(
                "duration_days",
                format!(
                    "must be between 1 and {MAX_DURATION_DAYS}, got {}",
                    self.duration_days
                ),
            ));
        }
        if self.interval_seconds == 0
            || self.interval_seconds > self.duration_days * SECONDS_PER_DAY
        {
            return Err(Self::invalid(
                "interval_seconds",
                format!(
                    "must be between 1 and the duration in seconds ({}), got {}",
                    self.duration_days * SECONDS_PER_DAY,
                    self.interval_seconds
                ),
            ));
        }
        let span =
            ((self.shape().timestamps - 1) * self.interval_seconds) as i64 * MICROS_PER_SECOND;
        if self.start_micros < FIRST_MICROS || self.start_micros + span >= END_MICROS {
            return Err(Self::invalid(
                "start_time",
                "the first and last timestamps must fall within years 1 to 9999".into(),
            ));
        }
        if let Some(hosts) = self.num_hosts {
            let timestamps = self.shape().timestamps;
            if u128::from(hosts) * 2 * u128::from(timestamps) > u128::from(u64::MAX - BLOCK_ROWS) {
                return Err(Self::invalid(
                    "num_hosts",
                    format!("{hosts} hosts with {timestamps} timestamps each exceed the row limit"),
                ));
            }
        }
        Ok(())
    }

    fn shape(&self) -> Shape {
        Shape {
            timestamps: self.duration_days * SECONDS_PER_DAY / self.interval_seconds,
            interval_seconds: self.interval_seconds,
            start_micros: self.start_micros,
        }
    }

    fn hosts(&self, scale_factor: f64) -> u64 {
        self.num_hosts
            .unwrap_or_else(|| ((HOSTS_PER_SCALE * scale_factor) as u64).max(MIN_HOSTS))
    }
}

#[derive(Debug, Clone, Copy)]
struct Shape {
    timestamps: u64,
    interval_seconds: u64,
    start_micros: i64,
}

impl Shape {
    fn timestamp(&self, step: u64) -> i64 {
        self.start_micros + (step * self.interval_seconds) as i64 * MICROS_PER_SECOND
    }

    fn diurnal_factor(&self, step: u64) -> f64 {
        let seconds = self
            .timestamp(step)
            .div_euclid(MICROS_PER_SECOND)
            .rem_euclid(SECONDS_PER_DAY as i64);
        let hour = (seconds / 3_600) as usize;
        if (6..=18).contains(&hour) {
            1.0 + 0.5 * SINES[hour - 6]
        } else {
            0.7
        }
    }

    fn series_spans(&self, first: u64, rows: usize) -> impl Iterator<Item = (u64, u64, u64)> {
        let end = first + rows as u64;
        let timestamps = self.timestamps;
        let mut row = first;
        std::iter::from_fn(move || {
            if row >= end {
                return None;
            }
            let series = row / timestamps;
            let start = series * timestamps;
            let stop = (start + timestamps).min(end);
            let span = (series, row - start, stop - start);
            row = stop;
            Some(span)
        })
    }
}

const REGIONS: [&str; 4] = ["us-east-1", "us-west-2", "eu-west-1", "ap-southeast-1"];
const DATACENTERS: [&str; 3] = ["dc1", "dc2", "dc3"];
const RACKS: [&str; 4] = ["rack-a", "rack-b", "rack-c", "rack-d"];
const OS_TYPES: [&str; 4] = ["linux", "linux", "linux", "windows"];
const ARCHITECTURES: [&str; 3] = ["x86_64", "x86_64", "arm64"];
const TEAMS: [&str; 5] = ["platform", "backend", "frontend", "data", "infra"];
const SERVICES: [&str; 6] = ["api", "web", "worker", "cache", "db", "queue"];
const ENVIRONMENTS: [&str; 4] = ["prod", "prod", "staging", "dev"];
const MEMORY_GIB: [i64; 4] = [8, 16, 32, 64];
const DEVICES: [&str; 2] = ["sda", "sdb"];
const INTERFACES: [&str; 2] = ["eth0", "lo"];
const SINES: [f64; 13] = [
    0.0,
    0.258_819_045_102_520_74,
    0.499_999_999_999_999_94,
    FRAC_1_SQRT_2,
    0.866_025_403_784_438_6,
    0.965_925_826_289_068_3,
    1.0,
    0.965_925_826_289_068_3,
    0.866_025_403_784_438_7,
    FRAC_1_SQRT_2,
    0.499_999_999_999_999_94,
    0.258_819_045_102_521,
    1.224_646_799_147_353_2e-16,
];

const COLUMNS: [(&str, &[Column]); 5] = [
    (
        "tags",
        &[
            ("hostname", Text, true),
            ("region", Text, true),
            ("datacenter", Text, true),
            ("rack", Text, true),
            ("os", Text, true),
            ("arch", Text, true),
            ("team", Text, true),
            ("service", Text, true),
            ("service_version", Text, true),
            ("service_environment", Text, true),
        ],
    ),
    (
        "cpu",
        &[
            ("time", Timestamp, true),
            ("hostname", Text, true),
            ("usage_user", Fixed(2), true),
            ("usage_system", Fixed(2), true),
            ("usage_idle", Fixed(2), true),
            ("usage_nice", Fixed(2), true),
            ("usage_iowait", Fixed(2), true),
            ("usage_irq", Fixed(2), true),
            ("usage_softirq", Fixed(2), true),
            ("usage_steal", Fixed(2), true),
            ("usage_guest", Fixed(2), true),
            ("usage_guest_nice", Fixed(2), true),
        ],
    ),
    (
        "mem",
        &[
            ("time", Timestamp, true),
            ("hostname", Text, true),
            ("total", Int, true),
            ("available", Int, true),
            ("used", Int, true),
            ("free", Int, true),
            ("cached", Int, true),
            ("buffered", Int, true),
            ("used_percent", Fixed(2), true),
            ("available_percent", Fixed(2), true),
        ],
    ),
    (
        "disk",
        &[
            ("time", Timestamp, true),
            ("hostname", Text, true),
            ("device", Text, true),
            ("reads_completed", Int, true),
            ("reads_merged", Int, true),
            ("sectors_read", Int, true),
            ("read_time_ms", Int, true),
            ("writes_completed", Int, true),
            ("writes_merged", Int, true),
            ("sectors_written", Int, true),
            ("write_time_ms", Int, true),
            ("io_in_progress", Int, true),
            ("io_time_ms", Int, true),
            ("weighted_io_time_ms", Int, true),
        ],
    ),
    (
        "net",
        &[
            ("time", Timestamp, true),
            ("hostname", Text, true),
            ("interface", Text, true),
            ("bytes_recv", Int, true),
            ("bytes_sent", Int, true),
            ("packets_recv", Int, true),
            ("packets_sent", Int, true),
            ("err_in", Int, true),
            ("err_out", Int, true),
            ("drop_in", Int, true),
            ("drop_out", Int, true),
        ],
    ),
];

static SCHEMAS: LazyLock<HashMap<&'static str, SchemaRef>> =
    LazyLock::new(|| schema::build(&COLUMNS));

fn tsbs_schema(table: &str) -> SchemaRef {
    SCHEMAS
        .get(table)
        .cloned()
        .expect("every TSBS DevOps table has a schema")
}

pub(super) struct TsbsDevops;

impl Generator for TsbsDevops {
    fn name(&self) -> &'static str {
        "tsbs_devops"
    }

    fn tables(&self) -> &'static [&'static str] {
        &["tags", "cpu", "mem", "disk", "net"]
    }

    fn schema(&self, table: &str, _options: &GeneratorOptions) -> Option<SchemaRef> {
        SCHEMAS.get(table).cloned()
    }

    fn check_options(&self, options: &GeneratorOptions) -> Result<(), Error> {
        match options {
            GeneratorOptions::Default => Ok(()),
            GeneratorOptions::TsbsDevops(options) => options.validate(),
            other => Err(Error::OptionsMismatch {
                benchmark: crate::Benchmark::Synthetic(super::SyntheticId::of(BENCHMARK)),
                options: other.kind(),
            }),
        }
    }

    fn row_count(&self, table: &str, scale_factor: f64, options: &GeneratorOptions) -> u64 {
        row_count(table, scale_factor, options.tsbs_devops())
    }

    fn open(
        &self,
        table: &str,
        scale_factor: f64,
        seed: u64,
        options: &GeneratorOptions,
    ) -> Arc<dyn Table> {
        let options = options.tsbs_devops();
        let rows = row_count(table, scale_factor, options);
        let shape = options.shape();
        match table {
            "tags" => Arc::new(Tags {
                rows,
                fields: Stream::new(BENCHMARK, "tags", "fields", seed),
            }),
            "cpu" => Arc::new(Cpu {
                rows,
                shape,
                hosts: Stream::new(BENCHMARK, "cpu", "hosts", seed),
                fields: Stream::new(BENCHMARK, "cpu", "fields", seed),
            }),
            "mem" => Arc::new(Mem {
                rows,
                shape,
                hosts: Stream::new(BENCHMARK, "mem", "hosts", seed),
                fields: Stream::new(BENCHMARK, "mem", "fields", seed),
            }),
            "disk" => Arc::new(Disk {
                rows,
                shape,
                series: Stream::new(BENCHMARK, "disk", "series", seed),
                checkpoints: Checkpoints::default(),
            }),
            "net" => Arc::new(Net {
                rows,
                shape,
                series: Stream::new(BENCHMARK, "net", "series", seed),
                checkpoints: Checkpoints::default(),
            }),
            other => unreachable!("table {other:?} was validated by the caller"),
        }
    }

    fn key_ranges(&self, _scale_factor: f64, _options: &GeneratorOptions) -> Vec<KeyRange> {
        Vec::new()
    }

    fn valid_scale(&self, scale_factor: f64, options: &GeneratorOptions) -> bool {
        let options = options.tsbs_devops();
        u128::from(options.hosts(scale_factor)) * 2 * u128::from(options.shape().timestamps)
            <= u128::from(u64::MAX - BLOCK_ROWS)
    }

    fn text_format(&self, _table: &str) -> TextFormat {
        TextFormat::csv(b',', true)
    }
}

fn row_count(table: &str, scale_factor: f64, options: TsbsDevopsOptions) -> u64 {
    let hosts = options.hosts(scale_factor);
    let timestamps = options.shape().timestamps;
    match table {
        "tags" => hosts,
        "cpu" | "mem" => hosts * timestamps,
        "disk" | "net" => hosts * 2 * timestamps,
        other => unreachable!("table {other:?} was validated by the caller"),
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

fn batch(schema: SchemaRef, columns: Vec<ArrayRef>) -> RecordBatch {
    RecordBatch::try_new(schema, columns).expect("generated columns match the schema")
}

fn hundredths(value: f64) -> f64 {
    (value * 100.0).round() / 100.0
}

fn hostname(host: u64, out: &mut String) {
    out.clear();
    write!(out, "host_{host}").expect("string write");
}

#[derive(Debug)]
struct Tags {
    rows: u64,
    fields: Stream,
}

impl Table for Tags {
    fn schema(&self) -> SchemaRef {
        tsbs_schema("tags")
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    fn block(&self, index: u64) -> RecordBatch {
        let rows = block_len(self.rows, index);
        let first = index * BLOCK_ROWS;
        let mut draw = self.fields.block(index);
        let mut builders: [StringBuilder; 10] = std::array::from_fn(|_| StringBuilder::new());
        let mut scratch = String::new();
        for host in first..first + rows as u64 {
            hostname(host, &mut scratch);
            builders[0].append_value(&scratch);
            builders[1].append_value(REGIONS[host as usize % REGIONS.len()]);
            builders[2].append_value(DATACENTERS[host as usize % DATACENTERS.len()]);
            builders[3].append_value(RACKS[host as usize % RACKS.len()]);
            builders[4].append_value(draw.pick(&OS_TYPES));
            builders[5].append_value(draw.pick(&ARCHITECTURES));
            builders[6].append_value(draw.pick(&TEAMS));
            builders[7].append_value(draw.pick(&SERVICES));
            scratch.clear();
            write!(scratch, "1.{}.{}", draw.range(0, 9), draw.range(0, 99)).expect("string write");
            builders[8].append_value(&scratch);
            builders[9].append_value(draw.pick(&ENVIRONMENTS));
        }
        batch(self.schema(), builders.into_iter().map(text).collect())
    }
}

#[derive(Debug)]
struct Cpu {
    rows: u64,
    shape: Shape,
    hosts: Stream,
    fields: Stream,
}

impl Table for Cpu {
    fn schema(&self) -> SchemaRef {
        tsbs_schema("cpu")
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    fn block(&self, index: u64) -> RecordBatch {
        let rows = block_len(self.rows, index);
        let first = index * BLOCK_ROWS;
        let mut draw = self.fields.block(index);
        let mut stamps = Vec::with_capacity(rows);
        let mut names = StringBuilder::with_capacity(rows, rows * 8);
        let mut values: [Vec<f64>; 10] = std::array::from_fn(|_| Vec::with_capacity(rows));
        let mut scratch = String::new();
        let mut current = u64::MAX;
        let (mut base_user, mut base_system) = (0.0, 0.0);
        for row in first..first + rows as u64 {
            let (host, step) = (row / self.shape.timestamps, row % self.shape.timestamps);
            if host != current {
                current = host;
                let mut constants = self.hosts.block(host);
                base_user = 10.0 + constants.unit_f64() * 20.0;
                base_system = 5.0 + constants.unit_f64() * 10.0;
                hostname(host, &mut scratch);
            }
            let factor = self.shape.diurnal_factor(step);
            let noise = draw.unit_f64() * 10.0;
            let user = (base_user * factor + noise).clamp(0.0, 100.0);
            let system = (base_system * factor + noise * 0.5).clamp(0.0, 100.0);
            let idle = (100.0 - user - system).max(0.0);
            let rest = [
                draw.unit_f64() * 2.0,
                draw.unit_f64() * 5.0,
                draw.unit_f64() * 0.5,
                draw.unit_f64() * 0.5,
                draw.unit_f64() * 0.1,
                draw.unit_f64() * 0.5,
                draw.unit_f64() * 0.1,
            ];
            stamps.push(self.shape.timestamp(step));
            names.append_value(&scratch);
            for (column, value) in values
                .iter_mut()
                .zip([user, system, idle].into_iter().chain(rest))
            {
                column.push(hundredths(value));
            }
        }
        let mut columns = vec![times(stamps), text(names)];
        columns.extend(values.into_iter().map(float));
        batch(self.schema(), columns)
    }
}

#[derive(Debug)]
struct Mem {
    rows: u64,
    shape: Shape,
    hosts: Stream,
    fields: Stream,
}

impl Table for Mem {
    fn schema(&self) -> SchemaRef {
        tsbs_schema("mem")
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    fn block(&self, index: u64) -> RecordBatch {
        let rows = block_len(self.rows, index);
        let first = index * BLOCK_ROWS;
        let mut draw = self.fields.block(index);
        let mut stamps = Vec::with_capacity(rows);
        let mut names = StringBuilder::with_capacity(rows, rows * 8);
        let mut ints: [Vec<i64>; 6] = std::array::from_fn(|_| Vec::with_capacity(rows));
        let mut percents: [Vec<f64>; 2] = std::array::from_fn(|_| Vec::with_capacity(rows));
        let mut scratch = String::new();
        let mut current = u64::MAX;
        let (mut total, mut base_used_percent) = (0_i64, 0.0);
        for row in first..first + rows as u64 {
            let (host, step) = (row / self.shape.timestamps, row % self.shape.timestamps);
            if host != current {
                current = host;
                let mut constants = self.hosts.block(host);
                total = *constants.pick(&MEMORY_GIB) * GIB;
                base_used_percent = 40.0 + constants.unit_f64() * 30.0;
                hostname(host, &mut scratch);
            }
            let trend = (step as f64 / self.shape.timestamps as f64) * 10.0;
            let gc_drop = if step % GC_PERIOD == 0 { -15.0 } else { 0.0 };
            let used_percent =
                (base_used_percent + trend + gc_drop + draw.unit_f64() * 5.0).clamp(10.0, 95.0);
            let used = (total as f64 * used_percent / 100.0) as i64;
            let free = total - used;
            let cached = (used as f64 * 0.3 * draw.unit_f64()) as i64;
            let buffered = (used as f64 * 0.1 * draw.unit_f64()) as i64;
            let available = free + cached + buffered;
            stamps.push(self.shape.timestamp(step));
            names.append_value(&scratch);
            for (column, value) in ints
                .iter_mut()
                .zip([total, available, used, free, cached, buffered])
            {
                column.push(value);
            }
            percents[0].push(hundredths(used_percent));
            percents[1].push(hundredths(available as f64 * 100.0 / total as f64));
        }
        let mut columns = vec![times(stamps), text(names)];
        columns.extend(ints.into_iter().map(int));
        columns.extend(percents.into_iter().map(float));
        batch(self.schema(), columns)
    }
}

#[derive(Debug)]
struct Checkpoints<S> {
    series: Mutex<HashMap<u64, Arc<OnceLock<Vec<S>>>>>,
}

impl<S> Default for Checkpoints<S> {
    fn default() -> Self {
        Self {
            series: Mutex::new(HashMap::new()),
        }
    }
}

impl<S: Clone> Checkpoints<S> {
    fn resume(
        &self,
        series: u64,
        low: u64,
        timestamps: u64,
        fresh: impl Fn() -> S,
        advance: impl Fn(&mut S),
    ) -> (S, u64) {
        let block = low / CHECKPOINT_STEPS;
        if block == 0 {
            return (fresh(), 0);
        }
        let slot = Arc::clone(
            self.series
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .entry(series)
                .or_default(),
        );
        let points = slot.get_or_init(|| {
            let mut state = fresh();
            let mut points = Vec::with_capacity(((timestamps - 1) / CHECKPOINT_STEPS) as usize);
            for _ in 1..=(timestamps - 1) / CHECKPOINT_STEPS {
                for _ in 0..CHECKPOINT_STEPS {
                    advance(&mut state);
                }
                points.push(state.clone());
            }
            points
        });
        (points[block as usize - 1].clone(), block * CHECKPOINT_STEPS)
    }
}

#[derive(Debug, Clone)]
struct DiskState {
    draw: Draw,
    reads_total: i64,
    writes_total: i64,
    read_time_total: i64,
    write_time_total: i64,
}

struct DiskStep {
    reads: i64,
    writes: i64,
    in_progress: i64,
}

impl DiskState {
    fn new(draw: Draw) -> Self {
        Self {
            draw,
            reads_total: 0,
            writes_total: 0,
            read_time_total: 0,
            write_time_total: 0,
        }
    }

    fn step(&mut self) -> DiskStep {
        let draw = &mut self.draw;
        let multiplier = if draw.unit_f64() < 0.05 { 10 } else { 1 };
        let reads = draw.range(10, 99) * multiplier;
        let writes = draw.range(5, 49) * multiplier;
        let read_time = (reads as f64 * (0.5 + draw.unit_f64() * 2.0)) as i64;
        let write_time = (writes as f64 * (1.0 + draw.unit_f64() * 5.0)) as i64;
        self.reads_total += reads;
        self.writes_total += writes;
        self.read_time_total += read_time;
        self.write_time_total += write_time;
        DiskStep {
            reads,
            writes,
            in_progress: draw.range(0, 4),
        }
    }
}

#[derive(Debug)]
struct Disk {
    rows: u64,
    shape: Shape,
    series: Stream,
    checkpoints: Checkpoints<DiskState>,
}

impl Table for Disk {
    fn schema(&self) -> SchemaRef {
        tsbs_schema("disk")
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    fn block(&self, index: u64) -> RecordBatch {
        let rows = block_len(self.rows, index);
        let mut stamps = Vec::with_capacity(rows);
        let mut names = StringBuilder::with_capacity(rows, rows * 8);
        let mut devices = StringBuilder::with_capacity(rows, rows * 3);
        let mut ints: [Vec<i64>; 11] = std::array::from_fn(|_| Vec::with_capacity(rows));
        let mut scratch = String::new();
        for (series, low, high) in self.shape.series_spans(index * BLOCK_ROWS, rows) {
            hostname(series / 2, &mut scratch);
            let device = DEVICES[series as usize % 2];
            let (mut state, first) = self.checkpoints.resume(
                series,
                low,
                self.shape.timestamps,
                || DiskState::new(self.series.block(series)),
                |state| {
                    state.step();
                },
            );
            for step in first..high {
                let DiskStep {
                    reads,
                    writes,
                    in_progress,
                } = state.step();
                if step < low {
                    continue;
                }
                let io_time = state.read_time_total + state.write_time_total;
                stamps.push(self.shape.timestamp(step));
                names.append_value(&scratch);
                devices.append_value(device);
                let values = [
                    state.reads_total,
                    (reads as f64 * 0.1) as i64,
                    state.reads_total * 8,
                    state.read_time_total,
                    state.writes_total,
                    (writes as f64 * 0.1) as i64,
                    state.writes_total * 8,
                    state.write_time_total,
                    in_progress,
                    io_time,
                    (io_time as f64 * 1.1) as i64,
                ];
                for (column, value) in ints.iter_mut().zip(values) {
                    column.push(value);
                }
            }
        }
        let mut columns = vec![times(stamps), text(names), text(devices)];
        columns.extend(ints.into_iter().map(int));
        batch(self.schema(), columns)
    }
}

#[derive(Debug, Clone)]
struct NetState {
    draw: Draw,
    multiplier: f64,
    recv_total: i64,
    sent_total: i64,
    packets_recv_total: i64,
    packets_sent_total: i64,
}

struct NetStep {
    err_in: i64,
    err_out: i64,
    drop_in: i64,
    drop_out: i64,
}

impl NetState {
    fn new(draw: Draw, multiplier: f64) -> Self {
        Self {
            draw,
            multiplier,
            recv_total: 0,
            sent_total: 0,
            packets_recv_total: 0,
            packets_sent_total: 0,
        }
    }

    fn step(&mut self) -> NetStep {
        let draw = &mut self.draw;
        let recv = (draw.range(1_000, 99_999) as f64 * self.multiplier) as i64;
        let sent = (draw.range(500, 49_999) as f64 * self.multiplier) as i64;
        self.recv_total += recv;
        self.sent_total += sent;
        self.packets_recv_total += recv / 1_500;
        self.packets_sent_total += sent / 1_500;
        NetStep {
            err_in: i64::from(draw.unit_f64() < 0.001),
            err_out: i64::from(draw.unit_f64() < 0.001),
            drop_in: i64::from(draw.unit_f64() < 0.002),
            drop_out: i64::from(draw.unit_f64() < 0.002),
        }
    }
}

#[derive(Debug)]
struct Net {
    rows: u64,
    shape: Shape,
    series: Stream,
    checkpoints: Checkpoints<NetState>,
}

impl Table for Net {
    fn schema(&self) -> SchemaRef {
        tsbs_schema("net")
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    fn block(&self, index: u64) -> RecordBatch {
        let rows = block_len(self.rows, index);
        let mut stamps = Vec::with_capacity(rows);
        let mut names = StringBuilder::with_capacity(rows, rows * 8);
        let mut interfaces = StringBuilder::with_capacity(rows, rows * 4);
        let mut ints: [Vec<i64>; 8] = std::array::from_fn(|_| Vec::with_capacity(rows));
        let mut scratch = String::new();
        for (series, low, high) in self.shape.series_spans(index * BLOCK_ROWS, rows) {
            hostname(series / 2, &mut scratch);
            let interface = INTERFACES[series as usize % 2];
            let multiplier = if interface == "lo" { 0.1 } else { 1.0 };
            let (mut state, first) = self.checkpoints.resume(
                series,
                low,
                self.shape.timestamps,
                || NetState::new(self.series.block(series), multiplier),
                |state| {
                    state.step();
                },
            );
            for step in first..high {
                let NetStep {
                    err_in,
                    err_out,
                    drop_in,
                    drop_out,
                } = state.step();
                if step < low {
                    continue;
                }
                stamps.push(self.shape.timestamp(step));
                names.append_value(&scratch);
                interfaces.append_value(interface);
                let values = [
                    state.recv_total,
                    state.sent_total,
                    state.packets_recv_total,
                    state.packets_sent_total,
                    err_in,
                    err_out,
                    drop_in,
                    drop_out,
                ];
                for (column, value) in ints.iter_mut().zip(values) {
                    column.push(value);
                }
            }
        }
        let mut columns = vec![times(stamps), text(names), text(interfaces)];
        columns.extend(ints.into_iter().map(int));
        batch(self.schema(), columns)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEFAULT_TIMESTAMPS: u64 =
        DEFAULT_DURATION_DAYS * SECONDS_PER_DAY / DEFAULT_INTERVAL_SECONDS;

    fn column(batch: &RecordBatch, name: &str) -> Vec<i64> {
        let array = batch.column_by_name(name).expect("column exists");
        array
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int column")
            .values()
            .to_vec()
    }

    fn whole(generator: &TsbsDevops, table: &str, scale_factor: f64) -> RecordBatch {
        let source = generator.open(table, scale_factor, 42, &GeneratorOptions::Default);
        let blocks: Vec<_> = (0..source.rows().div_ceil(BLOCK_ROWS))
            .map(|index| source.block(index))
            .collect();
        arrow::compute::concat_batches(&source.schema(), &blocks).expect("blocks concatenate")
    }

    #[test]
    fn row_counts_are_closed_form_in_the_scale_factor() {
        let counts = |scale_factor| {
            ["tags", "cpu", "mem", "disk", "net"]
                .map(|table| row_count(table, scale_factor, TsbsDevopsOptions::default()))
        };
        assert_eq!(counts(0.01), [10, 172_800, 172_800, 345_600, 345_600]);
        assert_eq!(counts(0.1), counts(0.01));
        assert_eq!(
            counts(1.0),
            [100, 1_728_000, 1_728_000, 3_456_000, 3_456_000]
        );
        assert_eq!(counts(2.5)[0], 250);
        assert_eq!(counts(10.0)[3], 34_560_000);
    }

    fn long_options() -> GeneratorOptions {
        GeneratorOptions::TsbsDevops(TsbsDevopsOptions {
            num_hosts: Some(1),
            duration_days: 3,
            interval_seconds: 1,
            ..TsbsDevopsOptions::default()
        })
    }

    #[test]
    fn blocks_far_into_a_long_series_equal_the_sequential_blocks_and_a_full_replay() {
        let timestamps = 3 * SECONDS_PER_DAY;
        assert!(timestamps > 3 * BLOCK_ROWS);
        let generator = TsbsDevops;
        let options = long_options();
        for table in ["disk", "net"] {
            let sequence = generator.open(table, 1.0, 42, &options);
            let blocks = sequence.rows().div_ceil(BLOCK_ROWS);
            assert!(blocks > 6);
            let sequential: Vec<_> = (0..blocks).map(|index| sequence.block(index)).collect();
            for index in [blocks - 1, 3, 5, 2] {
                let alone = generator.open(table, 1.0, 42, &options).block(index);
                assert_eq!(alone, sequential[index as usize], "{table} block {index}");
            }
            let series = Stream::new(BENCHMARK, table, "series", 42);
            for index in [2_u64, 5, blocks - 1] {
                let row = index * BLOCK_ROWS;
                let (host_series, step) = (row / timestamps, row % timestamps);
                let counter = column(
                    &sequential[index as usize],
                    match table {
                        "disk" => "reads_completed",
                        _ => "bytes_recv",
                    },
                )[0];
                let expected = if table == "disk" {
                    let mut state = DiskState::new(series.block(host_series));
                    for _ in 0..=step {
                        state.step();
                    }
                    state.reads_total
                } else {
                    let multiplier = if host_series % 2 == 1 { 0.1 } else { 1.0 };
                    let mut state = NetState::new(series.block(host_series), multiplier);
                    for _ in 0..=step {
                        state.step();
                    }
                    state.recv_total
                };
                assert_eq!(counter, expected, "{table} block {index}");
            }
        }
    }

    #[test]
    fn cumulative_counters_continue_across_block_boundaries() {
        let generator = TsbsDevops;
        for (table, columns) in [
            (
                "disk",
                &["reads_completed", "writes_completed", "io_time_ms"][..],
            ),
            ("net", &["bytes_recv", "bytes_sent", "packets_recv"][..]),
        ] {
            let data = whole(&generator, table, 0.01);
            for name in columns {
                let values = column(&data, name);
                for (row, pair) in values.windows(2).enumerate() {
                    let next = row as u64 + 1;
                    if next.is_multiple_of(DEFAULT_TIMESTAMPS) {
                        assert!(
                            pair[1] < pair[0],
                            "{table}.{name} resets at series {}",
                            next / DEFAULT_TIMESTAMPS
                        );
                    } else {
                        assert!(pair[1] >= pair[0], "{table}.{name} decreases at row {next}");
                    }
                }
            }
        }
    }

    #[test]
    fn cpu_and_mem_values_stay_inside_their_documented_bounds() {
        let generator = TsbsDevops;
        let mem = whole(&generator, "mem", 0.01);
        let total = column(&mem, "total");
        let used = column(&mem, "used");
        let free = column(&mem, "free");
        let available = column(&mem, "available");
        for row in 0..total.len() {
            assert_eq!(used[row] + free[row], total[row]);
            assert!(available[row] >= free[row]);
            assert!(used[row] * 100 <= total[row] * 95);
            assert!(used[row] * 100 >= total[row] * 10 - 100);
        }
        let cpu = whole(&generator, "cpu", 0.01);
        for name in ["usage_user", "usage_system", "usage_idle"] {
            let values = cpu
                .column_by_name(name)
                .expect("column exists")
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("float column")
                .values()
                .to_vec();
            assert!(
                values.iter().all(|value| (0.0..=100.0).contains(value)),
                "{name}"
            );
        }
    }

    #[test]
    fn metric_doubles_hold_exactly_the_two_decimals_the_text_form_prints() {
        let generator = TsbsDevops;
        for table in ["cpu", "mem"] {
            let data = whole(&generator, table, 0.01);
            for (index, field) in data.schema().fields().iter().enumerate() {
                if field.data_type() != &arrow::datatypes::DataType::Float64 {
                    continue;
                }
                let values = data
                    .column(index)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .expect("float column");
                for value in values.values() {
                    let printed = format!("{value:.2}");
                    assert_eq!(
                        printed.parse::<f64>().unwrap(),
                        *value,
                        "{table}.{}",
                        field.name()
                    );
                }
            }
        }
    }
}
