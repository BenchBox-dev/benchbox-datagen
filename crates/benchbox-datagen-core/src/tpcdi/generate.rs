//! Evaluation of PDGF generator trees: a table description is prepared once for a scale
//! factor, then any row can be generated on its own.
//!
//! Every field value is a pure function of (table, field, row): the field's generator is
//! reseeded for each row from the seed hierarchy, and nested generators keep drawing from
//! that one stream in the order the parent runs them. A field that references another
//! field (`OtherFieldValue`, `DetailFromDate`) regenerates the referenced value with that
//! field's own seed, which is what PDGF does and why the result matches the column the
//! reference points at.

use std::collections::HashMap;

use super::java::{Civil, DatePattern};
use super::model::{Gen, Props, TableDef};
use super::permutation::Permutation;
use super::rng::{PROJECT_SEED, PdgfDefaultRandom, field_seed, row_seed, table_seed, update_seed};

/// Half a year, PDGF's shift for fiscal calendars.
const HALF_A_YEAR_MILLIS: i64 = 15_811_200_000;
const BROKER_JOB_ID: i64 = 314;
const JOB_IDS: [i64; 10] = [BROKER_JOB_ID, 647, 47, 364, 48, 393, 266, 534, 658, 262];

/// A generated value as PDGF's `FieldValueDTO` carries it.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Value {
    Null,
    Text(String),
    Long(i64),
    Bool(bool),
    /// An instant (milliseconds since the epoch) with its formatted text.
    Date {
        millis: i64,
        text: String,
    },
}

impl Value {
    /// Appends the value as `CSVRowOutput` writes it (nothing for null).
    pub(super) fn write_to(&self, out: &mut Vec<u8>) {
        match self {
            Value::Null => {}
            Value::Text(text) | Value::Date { text, .. } => out.extend_from_slice(text.as_bytes()),
            Value::Long(value) => {
                out.extend_from_slice(itoa::Buffer::new().format(*value).as_bytes())
            }
            Value::Bool(value) => out.extend_from_slice(if *value { b"true" } else { b"false" }),
        }
    }

    fn to_text(&self) -> Option<String> {
        match self {
            Value::Null => None,
            Value::Text(text) | Value::Date { text, .. } => Some(text.clone()),
            Value::Long(value) => Some(value.to_string()),
            Value::Bool(value) => Some(value.to_string()),
        }
    }
}

#[derive(Debug)]
enum DateDetail {
    Holiday,
    LastDayInWeek,
    LastDayInMonth,
    WeekDay,
    MarketHour,
    OfficeHour,
    Format {
        pattern: String,
        has_quarter: bool,
        has_day_of_week: bool,
        has_season: bool,
    },
}

#[derive(Debug)]
enum Node {
    Id {
        min: i64,
    },
    Long {
        min: i64,
        max: i64,
    },
    Dict {
        lines: Vec<&'static str>,
        disable_rng: bool,
    },
    Null {
        probability: f64,
        inner: Box<Node>,
    },
    RandomAString {
        min: i32,
        max: i32,
        characters: Vec<char>,
    },
    PrePostfix {
        prefix: Option<&'static str>,
        postfix: Option<&'static str>,
        inner: Box<Node>,
    },
    SimpleFormatNumber {
        format: Vec<char>,
        inner: Box<Node>,
    },
    DateTime {
        start: i64,
        step: i64,
        pattern: DatePattern,
    },
    DetailFromDate {
        field: usize,
        detail: DateDetail,
        fiscal: bool,
    },
    Static(Option<&'static str>),
    OtherField(usize),
    Switch {
        on: Box<Node>,
        cases: HashMap<&'static str, Node>,
        default: Option<Box<Node>>,
    },
    HrJobId {
        brokers: i64,
        others: i64,
        permutation: Permutation,
    },
}

#[derive(Debug)]
struct Field {
    name: &'static str,
    seed: i64,
    node: Node,
}

/// A table prepared for one scale factor.
#[derive(Debug)]
pub(super) struct PreparedTable {
    pub(super) name: &'static str,
    pub(super) rows: i64,
    fields: Vec<Field>,
}

impl PreparedTable {
    pub(super) fn new(def: &'static TableDef, props: &Props) -> Result<Self, String> {
        let rows = (def.size)(props).floor() as i64;
        let table = table_seed(PROJECT_SEED, def.id);
        let mut fields = Vec::with_capacity(def.fields.len());
        for (id, field) in def.fields.iter().enumerate() {
            let node = build(&field.generator, props, rows, table)
                .map_err(|e| format!("{}.{}: {e}", def.name, field.name))?;
            fields.push(Field {
                name: field.name,
                seed: field_seed(table, id as i64),
                node,
            });
        }
        Ok(Self {
            name: def.name,
            rows,
            fields,
        })
    }

    pub(super) fn field_count(&self) -> usize {
        self.fields.len()
    }

    pub(super) fn field_name(&self, field: usize) -> &'static str {
        self.fields[field].name
    }

    /// Generates every field of `row`, in field order, into `values`.
    pub(super) fn row(&self, row: i64, values: &mut Vec<Value>) -> Result<(), String> {
        values.clear();
        for field in 0..self.fields.len() {
            let value = self.value(field, row)?;
            values.push(value);
        }
        Ok(())
    }

    fn value(&self, field: usize, row: i64) -> Result<Value, String> {
        let f = &self.fields[field];
        let mut rng = PdgfDefaultRandom::new(row_seed(update_seed(f.seed, 0), row));
        self.eval(&f.node, &mut rng, row)
    }

    fn eval(&self, node: &Node, rng: &mut PdgfDefaultRandom, row: i64) -> Result<Value, String> {
        Ok(match node {
            Node::Id { min } => Value::Long(min.wrapping_add(row)),
            Node::Long { min, max } => Value::Long(sample_long(*min, *max, rng)),
            Node::Dict { lines, disable_rng } => {
                let count = lines.len() as i64;
                let index = if *disable_rng {
                    row % count
                } else {
                    sample_long(0, count - 1, rng)
                };
                Value::Text(lines[index as usize].to_owned())
            }
            Node::Null { probability, inner } => {
                let is_null = *probability > 0.0 && rng.next_double() <= *probability;
                if is_null {
                    Value::Null
                } else {
                    self.eval(inner, rng, row)?
                }
            }
            Node::RandomAString {
                min,
                max,
                characters,
            } => {
                let length = sample_int(*min, *max, rng) as usize;
                Value::Text(random_string(rng, characters, *max as usize, length))
            }
            Node::PrePostfix {
                prefix,
                postfix,
                inner,
            } => {
                let inner = self.eval(inner, rng, row)?;
                let mut text = prefix.unwrap_or_default().to_owned();
                text.push_str(&inner.to_text().unwrap_or_else(|| "null".to_owned()));
                text.push_str(postfix.unwrap_or_default());
                Value::Text(text)
            }
            Node::SimpleFormatNumber { format, inner } => {
                let number = match self.eval(inner, rng, row)? {
                    Value::Long(n) => n,
                    Value::Date { millis, .. } => millis,
                    _ => 0,
                };
                Value::Text(format_digits(format, number))
            }
            Node::DateTime {
                start,
                step,
                pattern,
            } => {
                let millis = start + row * step;
                let mut text = String::new();
                pattern.format(millis, &mut text);
                Value::Date { millis, text }
            }
            Node::DetailFromDate {
                field,
                detail,
                fiscal,
            } => {
                let source = self.value(*field, row)?;
                let Value::Date { millis, .. } = source else {
                    return Err("DetailFromDate reference did not contain a number".to_owned());
                };
                let millis = if *fiscal {
                    millis + HALF_A_YEAR_MILLIS
                } else {
                    millis
                };
                detail_value(detail, millis)?
            }
            Node::Static(value) => value.map_or(Value::Null, |v| Value::Text(v.to_owned())),
            Node::OtherField(field) => self.value(*field, row)?,
            Node::Switch { on, cases, default } => {
                let on = self.eval(on, rng, row)?;
                let key = on.to_text();
                let chosen = key.as_deref().and_then(|k| cases.get(k));
                match (chosen, default) {
                    (Some(node), _) => self.eval(node, rng, row)?,
                    (None, Some(node)) => self.eval(node, rng, row)?,
                    (None, None) => return Err(format!("unhandled switch case {key:?}")),
                }
            }
            Node::HrJobId {
                brokers,
                others,
                permutation,
            } => {
                let virtual_id = permutation.permutation(row);
                if virtual_id < *brokers {
                    Value::Long(BROKER_JOB_ID)
                } else {
                    Value::Long(JOB_IDS[((virtual_id - brokers) / others) as usize + 1])
                }
            }
        })
    }
}

fn build(
    generator: &'static Gen,
    props: &Props,
    rows: i64,
    table_seed: i64,
) -> Result<Node, String> {
    let int = |n: super::model::Num| n(props).floor();
    Ok(match generator {
        Gen::Id { min } => Node::Id { min: *min },
        Gen::Long { min, max } => Node::Long {
            min: int(*min) as i64,
            max: int(*max) as i64,
        },
        Gen::DictList { dict, disable_rng } => {
            let lines = dict.lines()?;
            if lines.is_empty() {
                return Err(format!("dictionary {dict:?} is empty"));
            }
            Node::Dict {
                lines,
                disable_rng: *disable_rng,
            }
        }
        Gen::Null { probability, inner } => Node::Null {
            probability: probability(props),
            inner: Box::new(build(inner, props, rows, table_seed)?),
        },
        Gen::RandomAString {
            min,
            max,
            characters,
        } => {
            let max = int(*max) as i32;
            if max < 0 || characters.is_empty() {
                return Err("RandomAString needs a non-negative max and characters".to_owned());
            }
            Node::RandomAString {
                min: int(*min) as i32,
                max,
                characters: characters.chars().collect(),
            }
        }
        Gen::PrePostfix {
            prefix,
            postfix,
            inner,
        } => Node::PrePostfix {
            prefix: *prefix,
            postfix: *postfix,
            inner: Box::new(build(inner, props, rows, table_seed)?),
        },
        Gen::SimpleFormatNumber { format, inner } => Node::SimpleFormatNumber {
            format: format.chars().collect(),
            inner: Box::new(build(inner, props, rows, table_seed)?),
        },
        Gen::DateTime {
            start,
            end,
            format,
            fixed_step,
            disable_rng,
        } => {
            if !fixed_step || !disable_rng {
                return Err("DateTime is ported only with a fixed step and disabled rng".to_owned());
            }
            let (start, end) = (start(props) as i64, end(props) as i64);
            if rows <= 0 || end < start {
                return Err("DateTime needs a positive table size and end >= start".to_owned());
            }
            Node::DateTime {
                start,
                step: (end - start) / rows,
                pattern: DatePattern::parse(format)?,
            }
        }
        Gen::DetailFromDate {
            field,
            format,
            fiscal,
        } => Node::DetailFromDate {
            field: *field,
            detail: date_detail(format)?,
            fiscal: *fiscal,
        },
        Gen::StaticValue { value } => Node::Static(*value),
        Gen::OtherFieldValue { field } => Node::OtherField(*field),
        Gen::Switch { on, cases, default } => {
            let mut map = HashMap::new();
            for (key, case) in *cases {
                map.insert(*key, build(case, props, rows, table_seed)?);
            }
            Node::Switch {
                on: Box::new(build(on, props, rows, table_seed)?),
                cases: map,
                default: default
                    .map(|d| build(d, props, rows, table_seed).map(Box::new))
                    .transpose()?,
            }
        }
        Gen::HrJobId { broker_scale } => {
            let brokers = (rows as f64 * broker_scale(props)).floor() as i64;
            let others = (rows - brokers) / (JOB_IDS.len() as i64 - 1) + 1;
            let mut rng = PdgfDefaultRandom::new(table_seed);
            Node::HrJobId {
                brokers,
                others,
                permutation: Permutation::new(rows, &mut rng)?,
            }
        }
    })
}

/// `DetailFromDateGenerator.initialize`: the first marker found in the pattern selects the
/// mode, in this order; a pattern with none is a plain format whose `QUARTER_OF_YEAR`,
/// `DAY_OF_WEEK_NUM` and `SELLING_SEASON` markers are replaced per row.
fn date_detail(format: &str) -> Result<DateDetail, String> {
    let simple = [
        ("IS_HOLIDAY", DateDetail::Holiday),
        ("IS_LAST_DAY_IN_WEEK", DateDetail::LastDayInWeek),
        ("IS_LAST_DAY_IN_MONTH", DateDetail::LastDayInMonth),
        ("IS_WEEK_DAY", DateDetail::WeekDay),
        ("IS_MARKET_HOUR", DateDetail::MarketHour),
        ("IS_OFFICE_HOUR", DateDetail::OfficeHour),
    ];
    for (marker, detail) in simple {
        if format.contains(marker) {
            return Ok(detail);
        }
    }
    for marker in [
        "MONTH_SEQUENCE",
        "WEEK_SEQUENCE",
        "QUARTER_SEQUENCE",
        "SECONDS_SEQUENCE",
    ] {
        if format.contains(marker) {
            return Err(format!("DetailFromDate {marker} is not ported yet"));
        }
    }
    // Reject unsupported pattern letters now rather than on the first row.
    let placeholder = format
        .replace("QUARTER_OF_YEAR", "1")
        .replace("DAY_OF_WEEK_NUM", "1")
        .replace("SELLING_SEASON", "x");
    DatePattern::parse(&placeholder)?;
    Ok(DateDetail::Format {
        pattern: format.to_owned(),
        has_quarter: format.contains("QUARTER_OF_YEAR"),
        has_day_of_week: format.contains("DAY_OF_WEEK_NUM"),
        has_season: format.contains("SELLING_SEASON"),
    })
}

fn detail_value(detail: &DateDetail, millis: i64) -> Result<Value, String> {
    let civil = Civil::from_millis(millis);
    // PDGF's day of week: Monday = 1 ... Sunday = 7.
    let day_of_week = if civil.weekday == 0 { 7 } else { civil.weekday };
    Ok(match detail {
        DateDetail::Holiday => {
            let key = civil.month * 100 + civil.day;
            Value::Bool(matches!(
                key,
                1225 | 101 | 201 | 301 | 401 | 501 | 601 | 701 | 801 | 901
            ))
        }
        DateDetail::LastDayInWeek => Value::Bool(day_of_week == 7),
        DateDetail::LastDayInMonth => Value::Bool(civil.is_next_day_first_of_month()),
        DateDetail::WeekDay => Value::Bool(day_of_week < 6),
        DateDetail::MarketHour => {
            let hhmmss = civil.hour * 10_000 + civil.minute * 100 + civil.second;
            Value::Bool((93_000..=160_000).contains(&hhmmss))
        }
        DateDetail::OfficeHour => {
            let hhmmss = civil.hour * 10_000 + civil.minute * 100 + civil.second;
            Value::Bool((80_000..=170_000).contains(&hhmmss))
        }
        DateDetail::Format {
            pattern,
            has_quarter,
            has_day_of_week,
            has_season,
        } => {
            let mut pattern = pattern.clone();
            if *has_quarter {
                pattern =
                    pattern.replace("QUARTER_OF_YEAR", &((civil.month - 1) / 3 + 1).to_string());
            }
            if *has_day_of_week {
                pattern = pattern.replace("DAY_OF_WEEK_NUM", &day_of_week.to_string());
            }
            if *has_season {
                let season = match civil.month - 1 {
                    ..=2 => "Winter",
                    3..=4 => "Spring",
                    5..=7 => "Summer",
                    8..=9 => "Fall",
                    _ => "Christmas",
                };
                pattern = pattern.replace("SELLING_SEASON", season);
            }
            let mut text = String::new();
            DatePattern::parse(&pattern)?.format(millis, &mut text);
            Value::Date { millis, text }
        }
    })
}

/// `Generator.getRandomSample(long, long)`: one `nextDouble`, interpolated and truncated.
/// The final `+ r` makes the range inclusive of `max`.
fn sample_long(min: i64, max: i64, rng: &mut PdgfDefaultRandom) -> i64 {
    let r = rng.next_double();
    (r * max as f64 + (1.0 - r) * min as f64 + r) as i64
}

/// `Generator.getRandomSample(int, int)`.
fn sample_int(min: i32, max: i32, rng: &mut PdgfDefaultRandom) -> i32 {
    let r = rng.next_double();
    (r * f64::from(max) + (1.0 - r) * f64::from(min) + r) as i32
}

/// `RandomAString.getRandString`: characters are taken seven bits at a time from whole
/// longs, covering the *buffer* (`max` characters), not just the requested length, so the
/// number of draws depends on `max` alone; the string is the buffer's first `length`
/// characters. A partial last long supplies its bytes starting at byte 1 of the low int.
fn random_string(
    rng: &mut PdgfDefaultRandom,
    characters: &[char],
    max: usize,
    length: usize,
) -> String {
    let len = characters.len();
    let pick = |byte: u32| characters[(byte & 0x7F) as usize % len];
    let mut buffer: Vec<char> = Vec::with_capacity(max);
    for _ in 0..max / 8 {
        let value = rng.next_long() as u64;
        let (lo, hi) = (value as u32, (value >> 32) as u32);
        buffer.extend(
            [
                lo,
                lo >> 8,
                lo >> 16,
                lo >> 24,
                hi,
                hi >> 8,
                hi >> 16,
                hi >> 24,
            ]
            .map(pick),
        );
    }
    let remaining = max % 8;
    if remaining > 0 {
        let value = rng.next_long() as u64;
        let (lo, hi) = (value as u32, (value >> 32) as u32);
        let ordered = [lo >> 8, lo >> 16, lo >> 24, hi, hi >> 8, hi >> 16, hi >> 24];
        buffer.extend(ordered[7 - remaining..].iter().copied().map(pick));
    }
    buffer.truncate(length);
    buffer.into_iter().collect()
}

/// `SimpleFormatNumberGenerator.format`: each `%d` in `format` is replaced by one decimal
/// digit of `number`, the last `%d` taking the units digit; a number with more digits than
/// placeholders loses its leading digits.
fn format_digits(format: &[char], number: i64) -> String {
    let digits = format
        .windows(2)
        .filter(|w| w[0] == '%' && w[1] == 'd')
        .count();
    let mut remaining = number;
    let mut values = vec!['0'; digits];
    for slot in values.iter_mut().rev() {
        *slot = char::from(b'0' + (remaining % 10) as u8);
        remaining /= 10;
    }
    let mut out = String::with_capacity(format.len());
    let mut next = 0;
    let mut i = 0;
    while i < format.len() {
        if format[i] == '%' && format.get(i + 1) == Some(&'d') {
            out.push(values[next]);
            next += 1;
            i += 2;
        } else {
            out.push(format[i]);
            i += 1;
        }
    }
    out
}
