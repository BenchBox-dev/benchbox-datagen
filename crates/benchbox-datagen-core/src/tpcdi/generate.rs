//! Evaluation of PDGF generator trees: tables are prepared once for a scale factor, then
//! any row can be generated on its own.
//!
//! Every field value is a pure function of (table, field, id, the update that last changed
//! the field): the field's generator is reseeded for each row from the seed hierarchy, and
//! nested generators keep drawing from that one stream in the order the parent runs them.
//! A field that references another field of the row (`OtherFieldValue`, `DetailFromDate`,
//! `sameChoiceAs`) regenerates the referenced value with that field's own seed, which is
//! what PDGF does and why the result matches the column the reference points at.
//! References to other tables regenerate the referenced row's field the same way.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use super::custmgmt::AccountMap;
use super::finwire::merged_rows;
use super::java::{
    Civil, DatePattern, MILLIS_PER_DAY, days_from_civil, decimal_text, pow10, scaled_long_half_even,
};
use super::model::{CaseMode, Choose, Gen, Props, RefDef, TableDef, TimeFrame};
use super::permutation::Permutation;
use super::rng::{
    PROJECT_SEED, PdgfDefaultRandom, field_seed, next_long_for_seed, row_seed, table_seed,
    update_seed,
};
use super::update::{Action, CaAction, Upd, UpdateBlackBox, UpdateParams};
use super::watch::WatchPairs;

/// Half a year, PDGF's shift for fiscal calendars.
const HALF_A_YEAR_MILLIS: i64 = 15_811_200_000;
const BROKER_JOB_ID: i64 = 314;
/// PDGF's `Constants.DAYS_PER_CENTURY`.
const DAYS_PER_CENTURY: i64 = 36_525;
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
    /// A decimal or padded number: its plain value (what other generators compute with) and
    /// the text written to the file.
    Number {
        plain: f64,
        text: String,
    },
}

impl Value {
    /// Appends the value as `CSVRowOutput` writes it (nothing for null).
    pub(super) fn write_to(&self, out: &mut Vec<u8>) {
        match self {
            Value::Null => {}
            Value::Text(text) | Value::Date { text, .. } | Value::Number { text, .. } => {
                out.extend_from_slice(text.as_bytes())
            }
            Value::Long(value) => {
                out.extend_from_slice(itoa::Buffer::new().format(*value).as_bytes())
            }
            Value::Bool(value) => out.extend_from_slice(if *value { b"true" } else { b"false" }),
        }
    }

    /// The instant of a date, as the audit reads a date's plain value.
    pub(super) fn millis(&self) -> Option<i64> {
        match self {
            Value::Date { millis, .. } => Some(*millis),
            _ => None,
        }
    }

    pub(super) fn to_text(&self) -> Option<String> {
        match self {
            Value::Null => None,
            Value::Text(text) | Value::Date { text, .. } | Value::Number { text, .. } => {
                Some(text.clone())
            }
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
struct RefNode {
    /// Index of the referenced table in the world.
    table: usize,
    field: usize,
    choose: Choose,
    from: TimeFrame,
    update_id_offset: i32,
    same_choice_as: Option<(usize, &'static str)>,
    inner: Option<Box<Node>>,
    id: Option<&'static str>,
    marks_match: bool,
    /// The field this generator lives in (its time frame follows that field's update).
    parent_field: usize,
    /// `globalUnique`: one permutation per update of the referenced table.
    unique: Vec<Permutation>,
    /// `relativeTimeFrame`: referenced updates per update of this table.
    ratio: f64,
    /// The securities update that lines up with each update of this table (the TPC-DI
    /// `Trade-FinWireSecMapping` and `DailyMarket-FinWireSecMapping` time frames).
    security_updates: Vec<i32>,
    /// `relativeUnique_withoutDeletedInNextUpdate`: per securities update, the shuffle of the
    /// ids that survive into the next update.
    shuffles: Vec<Permutation>,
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
        same_choice_as: Option<(usize, &'static str)>,
        id: Option<&'static str>,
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
    /// A date generator in an update table with one slice of the range per update.
    DateTimeUpdate {
        start: i64,
        per_update: i64,
        pattern: DatePattern,
    },
    /// A date generator without a fixed step in an update table: each update's range is
    /// shared out among the rows it holds by a random spread.
    DateTimeSpread {
        start: i64,
        per_update: i64,
        field_seed: i64,
        pattern: DatePattern,
        /// The historical updates' count, start and share of range each.
        historical: Option<(i32, i64, i64)>,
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
    Sequential(Vec<Node>),
    Probability {
        sums: Vec<f64>,
        subs: Vec<Node>,
        same_choice_as: Option<(usize, &'static str)>,
        id: Option<&'static str>,
    },
    TradeType {
        /// The probability of each kind (limit buy, limit sell, market buy, market sell).
        each: Vec<f64>,
        subs: Vec<Node>,
        buy: f64,
        sell: f64,
        id: Option<&'static str>,
    },
    ActionDeleteIsAlsoUpdate(Box<Node>),
    GlobalRow,
    GlobalRowOfInsert,
    GlobalRowDsn(i64),
    AddRandomSeconds {
        field: usize,
        pattern: DatePattern,
        min: i64,
        max: i64,
    },
    UpperLower {
        mode: CaseMode,
        inner: Option<Box<Node>>,
    },
    Reference(Box<RefNode>),
    ProspectAgencyId {
        field: usize,
    },
    UpdateAction([&'static str; 3]),
    CustMgmtAction([&'static str; 6]),
    CdcSequence,
    CustomerId,
    WatchCustomer,
    WatchSymbol {
        table: usize,
        field: usize,
    },
    Birthday {
        /// The batch date reference: table, field, and the update id offset that separates
        /// the historical load from the incremental batches.
        table: usize,
        field: usize,
        error_rate: f64,
        offset: i32,
        pattern: DatePattern,
    },
    CustomerEmail {
        providers: Vec<&'static str>,
        l_name: usize,
        f_name: usize,
        m_name: usize,
    },
    RandomBroker {
        table: usize,
        field: usize,
        brokers: i64,
        permutation: Permutation,
    },
    Padding {
        size: usize,
        character: char,
        pad_to_left: bool,
        inner: Box<Node>,
    },
    Double {
        min: f64,
        max: f64,
        places: Option<u32>,
    },
    Compute {
        operator: char,
        left: Box<Node>,
        right: Box<Node>,
        places: Option<u32>,
    },
    ConvertNumber {
        size: usize,
        characters: Vec<char>,
        inner: Box<Node>,
    },
    PermutationReference(Box<PermutationRef>),
    FinwirePts(Box<PtsNode>),
    FoundingDate {
        /// The row's `PTS` field.
        field: usize,
        start: i64,
        pattern: DatePattern,
    },
}

/// A `PermutationReferenceGenerator`: per update of the referencing table, a permutation of
/// the ids the referenced table has then.
#[derive(Debug)]
struct PermutationRef {
    table: usize,
    field: usize,
    /// The field this generator lives in; its update selects the permutation.
    parent_field: usize,
    permutations: Vec<Permutation>,
}

/// A `FinwirePTSGenerator`: each quarter's rows are spread over the quarter's time range.
#[derive(Debug)]
struct PtsNode {
    pattern: DatePattern,
    update_id_offset: i32,
    /// Per update of the merged table: the start of its quarter and the offset of each row.
    quarters: Vec<(i64, Vec<i64>)>,
}

#[derive(Debug)]
struct Field {
    name: &'static str,
    size: usize,
    seed: i64,
    node: Node,
}

/// A table prepared for one scale factor.
#[derive(Debug)]
pub(super) struct PreparedTable {
    pub(super) name: &'static str,
    pub(super) rows: i64,
    fields: Vec<Field>,
    ubb: Option<UpdateBlackBox>,
}

/// What a generator knows about the row it is generating.
struct Gc<'a> {
    id: i64,
    /// The update the row's state comes from (0 for tables without updates).
    update_id: i32,
    cur_row: i64,
    upd: Option<&'a Upd>,
}

/// The choice a reference generator made, kept for `sameChoiceAs` readers.
#[derive(Clone, Copy)]
struct Choice {
    id: i64,
    update: i32,
}

/// The few values a row keeps by generator id: scanning a short list beats hashing.
struct ById<T>(Vec<(&'static str, T)>);

impl<T> ById<T> {
    fn get(&self, id: &str) -> Option<&T> {
        self.0.iter().find(|(key, _)| *key == id).map(|(_, v)| v)
    }

    fn insert(&mut self, id: &'static str, value: T) {
        match self.0.iter_mut().find(|(key, _)| *key == id) {
            Some(slot) => slot.1 = value,
            None => self.0.push((id, value)),
        }
    }
}

/// Per-row scratch: field values already generated and reference choices made.
struct RowCtx {
    values: Vec<Option<Value>>,
    choices: ById<Choice>,
    /// Whether the row's `ProspectReferenceGenerator` matched a customer.
    matched: bool,
    /// The null decision of each `Null` generator that has an id, for `sameChoiceAs`.
    null_choices: ById<bool>,
    /// The choice of each probability generator that has an id, for `sameChoiceAs`.
    probability_choices: ById<usize>,
    current_field: usize,
}

impl RowCtx {
    fn new(fields: usize) -> Self {
        Self {
            values: vec![None; fields],
            choices: ById(Vec::new()),
            matched: false,
            null_choices: ById(Vec::new()),
            probability_choices: ById(Vec::new()),
            current_field: 0,
        }
    }
}

/// What the audit counters read from a generated row.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct RowInfo {
    pub(super) matched: bool,
}

/// All prepared tables of a run; references between tables resolve through it.
#[derive(Debug)]
pub(super) struct World {
    tables: Vec<PreparedTable>,
    accounts: Option<AccountMap>,
    watch: Option<WatchPairs>,
}

struct BuildCtx<'a> {
    props: &'a Props,
    defs: &'a [&'static TableDef],
    ubbs: &'a [Option<UpdateBlackBox>],
    sizes: &'a [i64],
    rows: i64,
    table_seed: i64,
    field: usize,
    /// The table being built.
    own: usize,
    /// Which tables other tables reference, filled in as the generators are built.
    referenced: &'a RefCell<Vec<bool>>,
}

impl World {
    pub(super) fn new(defs: &[&'static TableDef], props: &Props) -> Result<Self, String> {
        let mut ubbs = Vec::with_capacity(defs.len());
        let mut sizes = Vec::with_capacity(defs.len());
        for def in defs {
            let rows = (def.size)(props).floor() as i64;
            sizes.push(rows);
            let seed = table_seed(PROJECT_SEED, def.id);
            ubbs.push(match &def.update {
                None => None,
                Some(u) => Some(
                    UpdateBlackBox::new(UpdateParams {
                        hist_rows: rows,
                        min_update_size: (u.min_update_size)(props).floor() as i64,
                        new_percentage: (u.new_percentage)(props),
                        change_percentage: (u.change_percentage)(props),
                        delete_percentage: (u.delete_percentage)(props),
                        last_update_id: (u.update_last_id)(props).floor() as i32,
                        table_seed: seed,
                        field_update_percentages: def
                            .fields
                            .iter()
                            .map(|f| (f.update_percentage)(props))
                            .collect(),
                    })
                    .map_err(|e| format!("{}: {e}", def.name))?,
                ),
            });
        }
        if let Some(market) = defs.iter().position(|d| d.name == "DailyMarket") {
            let rows = {
                let securities = defs
                    .iter()
                    .position(|d| d.name == "FINWIRE-sec")
                    .and_then(|i| ubbs[i].as_ref())
                    .ok_or("DailyMarket needs FINWIRE-sec")?;
                let last = ubbs[market]
                    .as_ref()
                    .ok_or("DailyMarket has no updates")?
                    .last_update_id();
                let updates = super::market::securities_updates(
                    props.fw_sec_begin_date as i64,
                    props.dm_begin_date as i64,
                    last,
                );
                super::market::daily_market_rows(securities, &updates)?
            };
            let own = ubbs[market].take().ok_or("DailyMarket has no updates")?;
            ubbs[market] = Some(
                own.with_rows(rows)
                    .map_err(|e| format!("DailyMarket: {e}"))?,
            );
        }
        let referenced = RefCell::new(vec![false; defs.len()]);
        let mut tables = Vec::with_capacity(defs.len());
        for (index, def) in defs.iter().enumerate() {
            let table = table_seed(PROJECT_SEED, def.id);
            let mut fields = Vec::with_capacity(def.fields.len());
            for (id, field) in def.fields.iter().enumerate() {
                let field_seed = field_seed(table, id as i64);
                let cx = BuildCtx {
                    props,
                    defs,
                    ubbs: &ubbs,
                    sizes: &sizes,
                    rows: sizes[index],
                    table_seed: table,
                    field: id,
                    own: index,
                    referenced: &referenced,
                };
                // The field's generator is child 0 of the field, so its initialisation-time
                // stream is seeded one level down from the field's own.
                let node = build(&field.generator, &cx, row_seed_child(field_seed, 0), index)
                    .map_err(|e| format!("{}.{}: {e}", def.name, field.name))?;
                fields.push(Field {
                    name: field.name,
                    size: field.size,
                    seed: field_seed,
                    node,
                });
            }
            tables.push((def.name, sizes[index], fields));
        }
        for (ubb, is_target) in ubbs.iter_mut().zip(referenced.into_inner()) {
            if let (Some(ubb), true) = (ubb, is_target) {
                ubb.cache_walks();
            }
        }
        let accounts = match (
            defs.iter().position(|d| d.name == "Customer"),
            defs.iter().position(|d| d.name == "Account"),
        ) {
            (Some(customer), Some(account)) => Some(AccountMap::new(
                customer,
                account,
                ubbs[customer].as_ref().ok_or("Customer has no updates")?,
                ubbs[account].as_ref().ok_or("Account has no updates")?,
            )?),
            _ => None,
        };
        let find = |name: &str| defs.iter().position(|d| d.name == name);
        let watch = match (find("WatchHistory"), find("Customer"), find("FINWIRE-sec")) {
            (Some(own), Some(customers), Some(securities)) => {
                let ubb = |i: usize| ubbs[i].as_ref().ok_or("a watch table has no updates");
                Some(WatchPairs::new(
                    props,
                    ubb(customers)?,
                    ubb(securities)?,
                    ubb(own)?,
                    defs[own].id,
                )?)
            }
            _ => None,
        };
        let tables = tables
            .into_iter()
            .zip(ubbs)
            .map(|((name, rows, fields), ubb)| PreparedTable {
                name,
                rows,
                fields,
                ubb,
            })
            .collect();
        Ok(Self {
            tables,
            accounts,
            watch,
        })
    }

    /// The customer an account belongs to.
    pub(super) fn customer_of_account(&self, account: i64) -> Result<i64, String> {
        let map = self.accounts.as_ref().ok_or("no accounts were prepared")?;
        map.customer_of(self, account)
    }

    pub(super) fn accounts(&self) -> Option<&AccountMap> {
        self.accounts.as_ref()
    }

    pub(super) fn table(&self, name: &str) -> Option<&PreparedTable> {
        self.tables.iter().find(|t| t.name == name)
    }

    pub(super) fn table_index(&self, name: &str) -> Option<usize> {
        self.tables.iter().position(|t| t.name == name)
    }

    pub(super) fn table_at(&self, index: usize) -> &PreparedTable {
        &self.tables[index]
    }
}

/// The seed of a child element's stream: `hash(parent seed + child index)`.
fn row_seed_child(parent: i64, child: i64) -> i64 {
    next_long_for_seed(child, parent)
}

impl PreparedTable {
    pub(super) fn field_count(&self) -> usize {
        self.fields.len()
    }

    /// The `size` of a field: fixed-width output pads to it.
    pub(super) fn field_size(&self, field: usize) -> usize {
        self.fields[field].size
    }

    pub(super) fn update_blackbox(&self) -> Option<&UpdateBlackBox> {
        self.ubb.as_ref()
    }

    /// Generates every field of `row` of a table without updates.
    pub(super) fn row(
        &self,
        world: &World,
        row: i64,
        values: &mut Vec<Value>,
    ) -> Result<(), String> {
        let gc = Gc {
            id: row,
            update_id: 0,
            cur_row: row,
            upd: None,
        };
        self.fill(world, &gc, values).map(|_| ())
    }

    /// Generates the row for `id` as an update table shows it after `update`:
    /// the state is `upd`, whose per-field update ids select each field's seed.
    pub(super) fn update_row(
        &self,
        world: &World,
        upd: &Upd,
        cur_row: i64,
        values: &mut Vec<Value>,
    ) -> Result<RowInfo, String> {
        let gc = Gc {
            id: upd.id,
            update_id: upd.update_id,
            cur_row,
            upd: Some(upd),
        };
        self.fill(world, &gc, values)
    }

    /// The customer and security of the watch a `WatchHistory` row is about.
    fn watch_pair(&self, world: &World, gc: &Gc<'_>) -> Result<(i64, i64), String> {
        let upd = gc.upd.ok_or("a watch needs an update row")?;
        let own = self.ubb.as_ref().ok_or("WatchHistory has no updates")?;
        world
            .watch
            .as_ref()
            .ok_or("no watches were prepared")?
            .pair(own, gc.id, gc.update_id, upd.action)
    }

    /// `GlobalRowGenerator`: the row's position over all updates of the table.
    fn global_row(&self, gc: &Gc<'_>) -> Result<i64, String> {
        if gc.update_id <= 0 {
            return Ok(gc.cur_row);
        }
        let ubb = self
            .ubb
            .as_ref()
            .ok_or("a global row needs an update table")?;
        Ok(gc.cur_row + ubb.max_row_id(gc.update_id - 1) + 1)
    }

    fn fill(&self, world: &World, gc: &Gc<'_>, values: &mut Vec<Value>) -> Result<RowInfo, String> {
        let mut ctx = RowCtx::new(self.fields.len());
        values.clear();
        for f in 0..self.fields.len() {
            let value = self.eval_field(world, f, gc, &mut ctx)?;
            values.push(value);
        }
        Ok(RowInfo {
            matched: ctx.matched,
        })
    }

    fn eval_field(
        &self,
        world: &World,
        f: usize,
        gc: &Gc<'_>,
        ctx: &mut RowCtx,
    ) -> Result<Value, String> {
        if let Some(value) = &ctx.values[f] {
            return Ok(value.clone());
        }
        let update = gc
            .upd
            .and_then(|u| u.field_update_ids.as_ref())
            .map_or(0, |ids| ids[f]);
        let value = self.eval_field_at(world, f, update, gc, ctx)?;
        ctx.values[f] = Some(value.clone());
        Ok(value)
    }

    /// Runs field `f`'s generator seeded for (`update`, `gc.id`).
    fn eval_field_at(
        &self,
        world: &World,
        f: usize,
        update: i32,
        gc: &Gc<'_>,
        ctx: &mut RowCtx,
    ) -> Result<Value, String> {
        let field = &self.fields[f];
        let mut rng =
            PdgfDefaultRandom::new(row_seed(update_seed(field.seed, i64::from(update)), gc.id));
        let outer = std::mem::replace(&mut ctx.current_field, f);
        let mut cur = Value::Null;
        let result = self.eval(world, &field.node, &mut rng, gc, ctx, &mut cur);
        ctx.current_field = outer;
        result.map(|()| cur)
    }

    /// The value of field `f` of row `upd` of this (update) table, as a reference sees it.
    fn referenced_value(&self, world: &World, f: usize, upd: &Upd) -> Result<Value, String> {
        let ubb = self.ubb.as_ref().ok_or("referenced table has no updates")?;
        let update = ubb.field_update_id(upd, f)?;
        let gc = Gc {
            id: upd.id,
            update_id: upd.update_id,
            cur_row: ubb.row_in_update(upd.id, upd.update_id).unwrap_or(-1),
            upd: Some(upd),
        };
        let mut ctx = RowCtx::new(self.fields.len());
        self.eval_field_at(world, f, update, &gc, &mut ctx)
    }

    /// The value of field `f` of row `id` of a table without updates, as a reference sees it.
    fn plain_value(&self, world: &World, f: usize, id: i64) -> Result<Value, String> {
        let gc = Gc {
            id,
            update_id: 0,
            cur_row: id,
            upd: None,
        };
        let mut ctx = RowCtx::new(self.fields.len());
        self.eval_field_at(world, f, 0, &gc, &mut ctx)
    }

    /// The values of the `fields` of the row `upd` describes, evaluated one after the other
    /// the way a scheduler that lists fields from several tables does.
    pub(super) fn update_fields(
        &self,
        world: &World,
        upd: &Upd,
        cur_row: i64,
        fields: &[usize],
    ) -> Result<Vec<Value>, String> {
        let gc = Gc {
            id: upd.id,
            update_id: upd.update_id,
            cur_row,
            upd: Some(upd),
        };
        let mut ctx = RowCtx::new(self.fields.len());
        fields
            .iter()
            .map(|&f| self.eval_field(world, f, &gc, &mut ctx))
            .collect()
    }

    pub(super) fn field_index(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|f| f.name == name)
    }

    fn eval(
        &self,
        world: &World,
        node: &Node,
        rng: &mut PdgfDefaultRandom,
        gc: &Gc<'_>,
        ctx: &mut RowCtx,
        cur: &mut Value,
    ) -> Result<(), String> {
        match node {
            Node::Id { min } => *cur = Value::Long(min.wrapping_add(gc.id)),
            Node::Long { min, max } => *cur = Value::Long(sample_long(*min, *max, rng)),
            Node::Dict { lines, disable_rng } => {
                let count = lines.len() as i64;
                let index = if *disable_rng {
                    gc.id % count
                } else {
                    sample_long(0, count - 1, rng)
                };
                *cur = Value::Text(lines[index as usize].to_owned());
            }
            Node::Null {
                probability,
                same_choice_as,
                id,
                inner,
            } => {
                let is_null = match same_choice_as {
                    Some((field, generator)) => {
                        self.eval_field(world, *field, gc, ctx)?;
                        ctx.null_choices.get(generator).copied().unwrap_or(false)
                    }
                    None => *probability > 0.0 && rng.next_double() <= *probability,
                };
                if let Some(id) = id {
                    ctx.null_choices.insert(id, is_null);
                }
                if is_null {
                    *cur = Value::Null;
                } else {
                    self.eval(world, inner, rng, gc, ctx, cur)?;
                }
            }
            Node::RandomAString {
                min,
                max,
                characters,
            } => {
                let length = sample_int(*min, *max, rng) as usize;
                *cur = Value::Text(random_string(rng, characters, *max as usize, length));
            }
            Node::PrePostfix {
                prefix,
                postfix,
                inner,
            } => {
                self.eval(world, inner, rng, gc, ctx, cur)?;
                let mut text = prefix.unwrap_or_default().to_owned();
                text.push_str(&cur.to_text().unwrap_or_else(|| "null".to_owned()));
                text.push_str(postfix.unwrap_or_default());
                *cur = Value::Text(text);
            }
            Node::SimpleFormatNumber { format, inner } => {
                self.eval(world, inner, rng, gc, ctx, cur)?;
                let number = match cur {
                    Value::Long(n) => *n,
                    Value::Date { millis, .. } => *millis,
                    _ => 0,
                };
                *cur = Value::Text(format_digits(format, number));
            }
            Node::DateTime {
                start,
                step,
                pattern,
            } => {
                let millis = start + gc.cur_row * step;
                let mut text = String::new();
                pattern.format(millis, &mut text);
                *cur = Value::Date { millis, text };
            }
            Node::DateTimeUpdate {
                start,
                per_update,
                pattern,
            } => {
                let ubb = self
                    .ubb
                    .as_ref()
                    .ok_or("DateTime in an update table needs updates")?;
                let rows = ubb.rows_in_update(gc.update_id);
                let millis =
                    start + i64::from(gc.update_id) * per_update + gc.cur_row * (per_update / rows);
                let mut text = String::new();
                pattern.format(millis, &mut text);
                *cur = Value::Date { millis, text };
            }
            Node::DateTimeSpread {
                start,
                per_update,
                field_seed,
                pattern,
                historical,
            } => {
                let upd = gc.upd.ok_or("a spread date needs an update row")?;
                let count = upd.rows_this_update;
                let update = gc.update_id;
                let (base, range) = match *historical {
                    Some((updates, from, share)) if update < updates => {
                        (from + i64::from(update) * share, share)
                    }
                    Some((updates, ..)) => (
                        start + i64::from(update - updates) * per_update,
                        *per_update,
                    ),
                    None => (start + i64::from(update) * per_update, *per_update),
                };
                let spread = cached_spread(
                    count,
                    range,
                    PdgfDefaultRandom::new(update_seed(*field_seed, i64::from(update))),
                )?;
                let offset = *spread
                    .get(usize::try_from(gc.cur_row).map_err(|_| "spread row is negative")?)
                    .ok_or("spread row is beyond the update")?;
                let millis = base + offset;
                let mut text = String::new();
                pattern.format(millis, &mut text);
                *cur = Value::Date { millis, text };
            }
            Node::DetailFromDate {
                field,
                detail,
                fiscal,
            } => {
                let source = self.eval_field(world, *field, gc, ctx)?;
                let Value::Date { millis, .. } = source else {
                    return Err("DetailFromDate reference did not contain a number".to_owned());
                };
                let millis = if *fiscal {
                    millis + HALF_A_YEAR_MILLIS
                } else {
                    millis
                };
                *cur = detail_value(detail, millis)?;
            }
            Node::Static(value) => *cur = value.map_or(Value::Null, |v| Value::Text(v.to_owned())),
            Node::OtherField(field) => *cur = self.eval_field(world, *field, gc, ctx)?,
            Node::Switch { on, cases, default } => {
                self.eval(world, on, rng, gc, ctx, cur)?;
                let key = cur.to_text();
                let chosen = key.as_deref().and_then(|k| cases.get(k));
                match (chosen, default) {
                    (Some(node), _) => self.eval(world, node, rng, gc, ctx, cur)?,
                    (None, Some(node)) => self.eval(world, node, rng, gc, ctx, cur)?,
                    (None, None) => return Err(format!("unhandled switch case {key:?}")),
                }
            }
            Node::HrJobId {
                brokers,
                others,
                permutation,
            } => {
                let virtual_id = permutation.permutation(gc.id);
                *cur = Value::Long(if virtual_id < *brokers {
                    BROKER_JOB_ID
                } else {
                    JOB_IDS[((virtual_id - brokers) / others) as usize + 1]
                });
            }
            Node::Sequential(subs) => {
                for sub in subs {
                    self.eval(world, sub, rng, gc, ctx, cur)?;
                }
            }
            Node::Probability {
                sums,
                subs,
                same_choice_as,
                id,
            } => {
                let choice = match same_choice_as {
                    Some((field, generator)) => {
                        self.eval_field(world, *field, gc, ctx)?;
                        *ctx.probability_choices
                            .get(generator)
                            .ok_or("sameChoiceAs read a generator that made no choice")?
                    }
                    None => {
                        let draw = rng.next_double();
                        sums.iter()
                            .position(|&sum| draw < sum)
                            .ok_or("probability draw matched no choice")?
                    }
                };
                if let Some(id) = id {
                    ctx.probability_choices.insert(id, choice);
                }
                let sub = subs
                    .get(choice)
                    .ok_or("sameChoiceAs choice is out of range")?;
                self.eval(world, sub, rng, gc, ctx, cur)?;
            }
            Node::TradeType {
                each,
                subs,
                buy,
                sell,
                id,
            } => {
                let draw = rng.next_double();
                let upd = gc.upd.ok_or("a trade type needs an update row")?;
                // Buys come with new ids, sells with deleted ones; each draws one kind.
                let choice = match upd.action {
                    Action::New => {
                        if draw * buy < each[0] {
                            0
                        } else {
                            2
                        }
                    }
                    Action::Delete => {
                        if draw * sell < each[1] {
                            1
                        } else {
                            3
                        }
                    }
                    Action::Change => return Err("a trade is never changed".to_owned()),
                };
                self.eval(world, &subs[choice], rng, gc, ctx, cur)?;
                if let Some(id) = id {
                    ctx.probability_choices.insert(id, choice);
                }
            }
            Node::ActionDeleteIsAlsoUpdate(inner) => {
                if gc.upd.ok_or("needs an update row")?.action == Action::Delete {
                    let seed = rng.next_long();
                    rng.set_seed(seed);
                }
                self.eval(world, inner, rng, gc, ctx, cur)?;
            }
            Node::GlobalRow => *cur = Value::Long(self.global_row(gc)?),
            Node::GlobalRowOfInsert => {
                let upd = gc.upd.ok_or("needs an update row")?;
                *cur = Value::Long(if upd.action == Action::New {
                    self.global_row(gc)?
                } else {
                    self.ubb
                        .as_ref()
                        .ok_or("needs an update table")?
                        .alternating_insert_row(gc.id)?
                });
            }
            Node::GlobalRowDsn(add) => {
                *cur = decimal_value((self.global_row(gc)? * 4 + add) as f64, Some(0));
            }
            Node::AddRandomSeconds {
                field,
                pattern,
                min,
                max,
            } => {
                let Value::Date { millis, .. } = self.eval_field(world, *field, gc, ctx)? else {
                    return Err("AddRandomSeconds reference did not contain a number".to_owned());
                };
                let millis = millis + sample_long(*min, *max, rng);
                let mut text = String::new();
                pattern.format(millis, &mut text);
                *cur = Value::Date { millis, text };
            }
            Node::UpperLower { mode, inner } => {
                if let Some(inner) = inner {
                    self.eval(world, inner, rng, gc, ctx, cur)?;
                }
                // A null counts as the empty string, which is left alone.
                if let Some(text) = cur.to_text().filter(|t| !t.is_empty()) {
                    *cur = Value::Text(match mode {
                        CaseMode::Upper => text.to_uppercase(),
                        CaseMode::Lower => text.to_lowercase(),
                        CaseMode::FirstUpper => {
                            let lower = text.to_lowercase();
                            let mut chars = lower.chars();
                            let first = chars.next().map(|c| c.to_uppercase().collect::<String>());
                            first.unwrap_or_default() + chars.as_str()
                        }
                    });
                }
            }
            Node::Reference(r) => *cur = self.eval_reference(world, r, rng, gc, ctx)?,
            Node::ProspectAgencyId { field } => {
                let source = self.eval_field(world, *field, gc, ctx)?;
                let name = source.to_text().unwrap_or_default();
                let prefix: String = name.chars().take(3).collect();
                *cur = Value::Text(format!("{prefix}{}", gc.id));
            }
            Node::UpdateAction(labels) => {
                let upd = gc.upd.ok_or("UpdateAction needs an update row")?;
                *cur = Value::Text(labels[action_index(upd.action)].to_owned());
            }
            Node::CustMgmtAction(labels) => {
                let upd = gc.upd.ok_or("the action label needs an update row")?;
                let index = upd
                    .ca_action
                    .map_or_else(|| action_index(upd.action), CaAction::label_index);
                *cur = Value::Text(labels[index].to_owned());
            }
            Node::CdcSequence => {
                let upd_ubb = self
                    .ubb
                    .as_ref()
                    .ok_or("CDCSequence needs an update table")?;
                *cur = Value::Long(if gc.update_id <= 0 {
                    gc.cur_row
                } else {
                    gc.cur_row + upd_ubb.max_row_id(gc.update_id - 1) + 1
                });
            }
            Node::CustomerId => *cur = Value::Long(world.customer_of_account(gc.id)?),
            Node::WatchCustomer => *cur = Value::Long(self.watch_pair(world, gc)?.0),
            Node::WatchSymbol { table, field } => {
                let (_, security) = self.watch_pair(world, gc)?;
                let target = &world.tables[*table];
                let ubb = target.ubb.as_ref().ok_or("securities have no updates")?;
                let upd = ubb.update_of(security, ubb.new_in_update(security)?)?;
                *cur = target.referenced_value(world, *field, &upd)?;
            }
            Node::Birthday {
                table,
                field,
                error_rate,
                offset,
                pattern,
            } => {
                let up = gc.update_id;
                let batch = if up <= *offset { 0 } else { up - offset };
                let target = world.table_at(*table);
                let ubb = target.ubb.as_ref().ok_or("BatchDate has no updates")?;
                let upd = ubb.update_of(i64::from(batch), batch)?;
                let Value::Date {
                    millis: batch_date, ..
                } = target.referenced_value(world, *field, &upd)?
                else {
                    return Err("the batch date is not a date".to_owned());
                };
                let probability = rng.next_double();
                let first_case = 1.0 - error_rate * 2.0;
                let rand_days = i64::from(rng.next_int_bounded(DAYS_PER_CENTURY as i32)) + 1;
                let date = if probability <= first_case {
                    batch_date - (DAYS_PER_CENTURY - rand_days) * MILLIS_PER_DAY
                } else if probability <= first_case + error_rate {
                    batch_date + rand_days * MILLIS_PER_DAY
                } else {
                    batch_date - (2 * DAYS_PER_CENTURY - rand_days) * MILLIS_PER_DAY
                };
                let mut text = String::new();
                pattern.format(date, &mut text);
                *cur = Value::Date { millis: date, text };
            }
            Node::CustomerEmail {
                providers,
                l_name,
                f_name,
                m_name,
            } => {
                let text = |value: Value| value.to_text().unwrap_or_default();
                let mut address = text(self.eval_field(world, *f_name, gc, ctx)?);
                address.push('.');
                let middle = text(self.eval_field(world, *m_name, gc, ctx)?);
                address.push_str(&middle);
                if !middle.is_empty() {
                    address.push('.');
                }
                address.push_str(&text(self.eval_field(world, *l_name, gc, ctx)?));
                address.push('@');
                let pick = sample_long(0, providers.len() as i64 - 1, rng);
                address.push_str(providers[pick as usize]);
                *cur = Value::Text(address);
            }
            Node::RandomBroker {
                table,
                field,
                brokers,
                permutation,
            } => {
                let target = world.table_at(*table);
                *cur = loop {
                    let id = permutation.inverse((rng.next_double() * *brokers as f64) as i64);
                    if matches!(target.plain_value(world, *field, id)?, Value::Long(_)) {
                        break Value::Long(id);
                    }
                };
            }
            Node::Padding {
                size,
                character,
                pad_to_left,
                inner,
            } => {
                self.eval(world, inner, rng, gc, ctx, cur)?;
                let text = cur.to_text().ok_or("Padding needs a value to pad")?;
                let length = text.chars().count();
                let padded = match length.cmp(size) {
                    std::cmp::Ordering::Equal => text,
                    std::cmp::Ordering::Greater => text.chars().take(*size).collect(),
                    std::cmp::Ordering::Less => {
                        let fill: String = std::iter::repeat_n(*character, size - length).collect();
                        if *pad_to_left {
                            fill + &text
                        } else {
                            text + &fill
                        }
                    }
                };
                // Only the text changes; the number the child produced stays readable.
                *cur = match std::mem::replace(cur, Value::Null) {
                    Value::Long(n) => Value::Number {
                        plain: n as f64,
                        text: padded,
                    },
                    Value::Number { plain, .. } => Value::Number {
                        plain,
                        text: padded,
                    },
                    Value::Date { millis, .. } => Value::Date {
                        millis,
                        text: padded,
                    },
                    _ => Value::Text(padded),
                };
            }
            Node::Double { min, max, places } => {
                let value = min + rng.next_double() * (max - min);
                *cur = decimal_value(value, *places);
            }
            Node::Compute {
                operator,
                left,
                right,
                places,
            } => {
                self.eval(world, left, rng, gc, ctx, cur)?;
                let Some(a) = plain_number(cur) else {
                    *cur = Value::Text("NAN".to_owned());
                    return Ok(());
                };
                self.eval(world, right, rng, gc, ctx, cur)?;
                let Some(b) = plain_number(cur) else {
                    *cur = Value::Text("NAN".to_owned());
                    return Ok(());
                };
                let result = match operator {
                    '+' => a + b,
                    '-' => a - b,
                    '*' => a * b,
                    '/' => a / b,
                    _ => a % b,
                };
                *cur = decimal_value(result, *places);
            }
            Node::ConvertNumber {
                size,
                characters,
                inner,
            } => {
                self.eval(world, inner, rng, gc, ctx, cur)?;
                let number = plain_number(cur).ok_or("ConvertNumber needs a number")? as i64;
                *cur = Value::Text(number_to_characters(number, *size, characters));
            }
            Node::PermutationReference(p) => {
                let upd = gc
                    .upd
                    .ok_or("a permutation reference needs an update row")?;
                let update = upd
                    .field_update_ids
                    .as_ref()
                    .map_or(gc.update_id, |ids| ids[p.parent_field]);
                let target = &world.tables[p.table];
                let ubb = target
                    .ubb
                    .as_ref()
                    .ok_or("permutation reference into a table without updates")?;
                let permutation = usize::try_from(update)
                    .ok()
                    .and_then(|u| p.permutations.get(u))
                    .ok_or_else(|| format!("no permutation for update {update}"))?;
                if gc.cur_row >= ubb.existing_count(update) {
                    return Err(format!(
                        "permutation exhausted: row {} of update {update}",
                        gc.cur_row
                    ));
                }
                let id = ubb.existing_id(permutation.permutation(gc.cur_row), update);
                let state = ubb.update_of(id, update)?;
                *cur = target.referenced_value(world, p.field, &state)?;
            }
            Node::FinwirePts(p) => {
                let update = gc.update_id + p.update_id_offset;
                let (start, spread) = usize::try_from(update)
                    .ok()
                    .and_then(|u| p.quarters.get(u))
                    .ok_or_else(|| format!("no quarter for update {update}"))?;
                let offset = usize::try_from(gc.cur_row)
                    .ok()
                    .and_then(|row| spread.get(row))
                    .ok_or("the row is not in its update's spread")?;
                let millis = start + offset;
                let mut text = String::new();
                p.pattern.format(millis, &mut text);
                *cur = Value::Date { millis, text };
            }
            Node::FoundingDate {
                field,
                start,
                pattern,
            } => {
                let Value::Date { millis, .. } = self.eval_field(world, *field, gc, ctx)? else {
                    return Err("FoundingDate needs the row's PTS date".to_owned());
                };
                let days = (millis - 365 * MILLIS_PER_DAY - start) / MILLIS_PER_DAY;
                let days = i32::try_from(days).map_err(|_| "founding date range too wide")?;
                let date = start + i64::from(sample_int(0, days, rng)) * MILLIS_PER_DAY;
                let mut text = String::new();
                pattern.format(date, &mut text);
                *cur = Value::Date { millis: date, text };
            }
        }
        Ok(())
    }

    /// `ReferenceGenerator.nextValue`: choose an id (and update) in the referenced table,
    /// then regenerate the referenced field for it; with no valid choice run the inner
    /// generator instead.
    fn eval_reference(
        &self,
        world: &World,
        r: &RefNode,
        rng: &mut PdgfDefaultRandom,
        gc: &Gc<'_>,
        ctx: &mut RowCtx,
    ) -> Result<Value, String> {
        let target = &world.tables[r.table];
        let target_ubb = target.ubb.as_ref();
        let (id, update) = match r.choose {
            Choose::SameChoiceAs => {
                let (field, generator) = r.same_choice_as.ok_or("sameChoiceAs without a source")?;
                self.eval_field(world, field, gc, ctx)?;
                // A source that never ran leaves PDGF's "unset" marker, an invalid update.
                ctx.choices
                    .get(generator)
                    .map_or((i64::from(i32::MIN), -1), |c| (c.id, c.update))
            }
            Choose::Random => match target_ubb {
                Some(ubb) => {
                    let update = self.time_frame_update(r, ubb.last_update_id(), gc)?;
                    (ubb.random_existing_id(rng, update), update)
                }
                None => (sample_long(0, target.rows - 1, rng), 0),
            },
            Choose::GlobalUnique => {
                let ubb = target_ubb.ok_or("globalUnique needs an update table")?;
                self.choose_unique(r, ubb, gc)?
            }
            Choose::IntraTupel => {
                let ubb = target_ubb.ok_or("an intra-tuple reference needs an update table")?;
                (gc.id, ubb.new_in_update(gc.id)?)
            }
            Choose::UniqueWithoutNextDeleted => {
                let ubb = target_ubb.ok_or("the reference needs an update table")?;
                self.choose_surviving(r, ubb, gc)?
            }
        };
        let mut used_update = update;
        let value = if update >= 0 {
            match target_ubb {
                Some(ubb) => {
                    let upd = ubb.update_of(id, update)?;
                    used_update = upd.update_id;
                    target.referenced_value(world, r.field, &upd)?
                }
                None => target.plain_value(world, r.field, id)?,
            }
        } else if let Some(inner) = &r.inner {
            let mut cur = Value::Null;
            self.eval(world, inner, rng, gc, ctx, &mut cur)?;
            cur
        } else {
            return Err("illegal reference: no valid choice and no inner generator".to_owned());
        };
        if let Some(generator) = r.id {
            ctx.choices.insert(
                generator,
                Choice {
                    id,
                    update: used_update,
                },
            );
        }
        if r.marks_match {
            ctx.matched = id != -1;
        }
        Ok(value)
    }

    /// The referenced table's update that lines up with the update that produced the current
    /// field, by the generator's time frame mode.
    fn time_frame_update(&self, r: &RefNode, last: i32, gc: &Gc<'_>) -> Result<i32, String> {
        if r.from == TimeFrame::Historical {
            return Ok(0);
        }
        let own = gc
            .upd
            .and_then(|u| u.field_update_ids.as_ref())
            .map_or(gc.update_id, |ids| ids[r.parent_field]);
        let update = match r.from {
            // `sameTimeFrame`: the offset update from the field's own.
            TimeFrame::Same => r.update_id_offset + own,
            TimeFrame::Relative => r.update_id_offset + (f64::from(own) * r.ratio).floor() as i32,
            TimeFrame::TradeSecurities | TimeFrame::MarketSecurities => *usize::try_from(own)
                .ok()
                .and_then(|u| r.security_updates.get(u))
                .ok_or_else(|| format!("no securities update for update {own}"))?,
            TimeFrame::Unset | TimeFrame::AtInsert | TimeFrame::Historical => {
                return Err("this reference needs a time frame".to_owned());
            }
        };
        if update > last {
            return Err(format!(
                "time frame update {update} is beyond the referenced table"
            ));
        }
        Ok(update)
    }

    /// `relativeUnique_withoutDeletedInNextUpdate`: each row of an update takes a different
    /// one of the ids that exist at the referenced update and are not deleted by the next.
    fn choose_surviving(
        &self,
        r: &RefNode,
        target: &UpdateBlackBox,
        gc: &Gc<'_>,
    ) -> Result<(i64, i32), String> {
        let update = self.time_frame_update(r, target.last_update_id(), gc)?;
        let deleted_next = target.deleted_ids_count(update + 1);
        let valid = target.existing_count(update) - deleted_next;
        if gc.cur_row >= valid {
            return Err(format!(
                "permutation exhausted: row {} of update {update}",
                gc.cur_row
            ));
        }
        let shuffle = r
            .shuffles
            .get(update as usize)
            .ok_or_else(|| format!("no shuffle for update {update}"))?;
        let chosen = target.existing_id(deleted_next + shuffle.permutation(gc.cur_row), update);
        Ok((chosen, update))
    }

    /// `globalUnique`: each row of this table picks a different row of the referenced
    /// table's new ids, by position within the update that created it; rows past the end of
    /// the permutation get no match (`-1`).
    fn choose_unique(
        &self,
        r: &RefNode,
        target: &UpdateBlackBox,
        gc: &Gc<'_>,
    ) -> Result<(i64, i32), String> {
        let this = self
            .ubb
            .as_ref()
            .ok_or("globalUnique needs an update table")?;
        let created = this.new_in_update(gc.id)?;
        let id = if created == 0 {
            gc.id
        } else {
            gc.id - this.max_id(created - 1)
        };
        let update = self.time_frame_update(r, target.last_update_id(), gc)?;
        let perm = &r.unique[update as usize];
        if id >= perm.max() {
            return Ok((-1, -1));
        }
        if update <= r.update_id_offset {
            let chosen = perm.permutation(id);
            return Ok((chosen, target.new_in_update(chosen)?));
        }
        Ok((target.new_id(update, perm.permutation(id)), update))
    }
}

fn build(
    generator: &'static Gen,
    cx: &BuildCtx<'_>,
    elem_seed: i64,
    table: usize,
) -> Result<Node, String> {
    let int = |n: super::model::Num| n(cx.props).floor();
    let child =
        |sub: &'static Gen, index: i64| build(sub, cx, row_seed_child(elem_seed, index), table);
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
        Gen::Null {
            probability,
            same_choice_as,
            id,
            inner,
        } => Node::Null {
            probability: probability(cx.props),
            same_choice_as: *same_choice_as,
            id: *id,
            inner: Box::new(child(inner, 0)?),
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
            inner: Box::new(child(inner, 0)?),
        },
        Gen::SimpleFormatNumber { format, inner } => Node::SimpleFormatNumber {
            format: format.chars().collect(),
            inner: Box::new(child(inner, 0)?),
        },
        Gen::DateTime {
            start,
            end,
            format,
            fixed_step,
            disable_rng,
            historical,
        } => {
            if !disable_rng {
                return Err("DateTime is ported only with disabled rng".to_owned());
            }
            let (start, end) = (start(cx.props) as i64, end(cx.props) as i64);
            if end < start {
                return Err("DateTime needs end >= start".to_owned());
            }
            let pattern = DatePattern::parse(format)?;
            if historical.is_some() && (*fixed_step || cx.ubbs[table].is_none()) {
                return Err(
                    "historical dates are ported only for spread dates of update tables".to_owned(),
                );
            }
            match cx.ubbs[table].as_ref() {
                Some(ubb) if !fixed_step => {
                    let last = ubb.last_update_id();
                    // With a historical part, the updates after it share the rest of the range.
                    let historical = historical.as_ref().map(|h| {
                        let updates = int(h.updates) as i32;
                        let (from, to) = (int(h.start) as i64, int(h.end) as i64);
                        (updates, from, (to - from) / i64::from(updates))
                    });
                    let remaining =
                        historical.map_or(last + 1, |(updates, ..)| last - (updates - 1));
                    Node::DateTimeSpread {
                        start,
                        per_update: (end - start) / i64::from(remaining),
                        field_seed: field_seed(cx.table_seed, cx.field as i64),
                        pattern,
                        historical,
                    }
                }
                None => {
                    if !fixed_step {
                        return Err("a spread date needs an update table".to_owned());
                    }
                    if cx.rows <= 0 {
                        return Err("DateTime needs a positive table size".to_owned());
                    }
                    Node::DateTime {
                        start,
                        step: (end - start) / cx.rows,
                        pattern,
                    }
                }
                Some(ubb) => Node::DateTimeUpdate {
                    start,
                    per_update: (end - start) / i64::from(ubb.last_update_id() + 1),
                    pattern,
                },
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
            for (index, (key, case)) in cases.iter().enumerate() {
                map.insert(
                    *key,
                    child_ref(case, cx, elem_seed, index as i64 + 1, table)?,
                );
            }
            Node::Switch {
                on: Box::new(child(on, 0)?),
                cases: map,
                default: default
                    .map(|d| child(d, cases.len() as i64 + 1).map(Box::new))
                    .transpose()?,
            }
        }
        Gen::HrJobId { broker_scale } => {
            let brokers = (cx.rows as f64 * broker_scale(cx.props)).floor() as i64;
            let others = (cx.rows - brokers) / (JOB_IDS.len() as i64 - 1) + 1;
            let mut rng = PdgfDefaultRandom::new(cx.table_seed);
            Node::HrJobId {
                brokers,
                others,
                permutation: Permutation::new(cx.rows, &mut rng)?,
            }
        }
        Gen::Sequential { subs } => Node::Sequential(
            subs.iter()
                .enumerate()
                .map(|(i, sub)| child_ref(sub, cx, elem_seed, i as i64, table))
                .collect::<Result<_, _>>()?,
        ),
        Gen::Probability {
            choices,
            same_choice_as,
            id,
        } => {
            let mut sum = 0.0;
            let mut sums = Vec::new();
            let mut subs = Vec::new();
            for (index, (p, sub)) in choices.iter().enumerate() {
                sum += p(cx.props);
                sums.push(sum);
                subs.push(child_ref(sub, cx, elem_seed, index as i64, table)?);
            }
            if (sum - 1.0).abs() > 1e-9 {
                return Err(format!("probabilities sum to {sum}, not 1"));
            }
            Node::Probability {
                sums,
                subs,
                same_choice_as: *same_choice_as,
                id: *id,
            }
        }
        Gen::TradeType { choices, id } => {
            let mut each = Vec::new();
            let mut subs = Vec::new();
            for (index, (p, sub)) in choices.iter().enumerate() {
                each.push(p(cx.props));
                subs.push(child_ref(sub, cx, elem_seed, index as i64, table)?);
            }
            if each.len() != 4 || (each.iter().sum::<f64>() - 1.0).abs() > 1e-9 {
                return Err("a trade type has four probabilities that sum to 1".to_owned());
            }
            Node::TradeType {
                buy: each[0] + each[2],
                sell: each[1] + each[3],
                each,
                subs,
                id: *id,
            }
        }
        Gen::ActionDeleteIsAlsoUpdate { inner } => {
            Node::ActionDeleteIsAlsoUpdate(Box::new(child(inner, 0)?))
        }
        Gen::GlobalRow => Node::GlobalRow,
        Gen::GlobalRowOfInsert => Node::GlobalRowOfInsert,
        Gen::GlobalRowDsn { add } => Node::GlobalRowDsn(*add),
        Gen::AddRandomSeconds {
            field,
            format,
            min_millis,
            max_millis,
        } => Node::AddRandomSeconds {
            field: *field,
            pattern: DatePattern::parse(format)?,
            min: *min_millis,
            max: *max_millis,
        },
        Gen::UpperLower { mode, inner } => Node::UpperLower {
            mode: *mode,
            inner: inner.map(|i| child(i, 0).map(Box::new)).transpose()?,
        },
        Gen::Reference(def) => build_reference(def, cx, elem_seed, table)?,
        Gen::ProspectAgencyId { field } => Node::ProspectAgencyId { field: *field },
        Gen::UpdateAction { labels } => Node::UpdateAction(*labels),
        Gen::CustMgmtAction { labels } => Node::CustMgmtAction(*labels),
        Gen::CdcSequence => Node::CdcSequence,
        Gen::CustomerId => Node::CustomerId,
        Gen::WatchCustomer => Node::WatchCustomer,
        Gen::WatchSymbol { table, field } => {
            let (table, field) = locate(cx, table, field)?;
            Node::WatchSymbol { table, field }
        }
        Gen::Birthday {
            table,
            field,
            error_rate,
            format,
        } => {
            let (target, field) = locate(cx, table, field)?;
            let helper = cx
                .defs
                .iter()
                .position(|d| d.name == "CustomerMgmtHelper")
                .and_then(|i| cx.ubbs[i].as_ref())
                .ok_or("Birthday needs the CustomerMgmtHelper table")?;
            Node::Birthday {
                table: target,
                field,
                error_rate: error_rate(cx.props),
                offset: helper.last_update_id(),
                pattern: DatePattern::parse(format)?,
            }
        }
        Gen::CustomerEmail {
            dict,
            l_name,
            f_name,
            m_name,
        } => Node::CustomerEmail {
            providers: dict.lines()?,
            l_name: *l_name,
            f_name: *f_name,
            m_name: *m_name,
        },
        Gen::RandomBroker { table, field } => {
            let (target, field_index) = locate(cx, table, field)?;
            let scale = find_broker_scale(&cx.defs[target].fields[field_index].generator)
                .ok_or("the referenced field has no HrJobId generator")?;
            let rows = cx.sizes[target];
            let brokers = (rows as f64 * scale(cx.props)).floor() as i64;
            let seed = table_seed(PROJECT_SEED, cx.defs[target].id);
            Node::RandomBroker {
                table: target,
                field: field_index,
                brokers,
                permutation: Permutation::new(rows, &mut PdgfDefaultRandom::new(seed))?,
            }
        }
        Gen::Padding {
            size,
            character,
            pad_to_left,
            inner,
        } => Node::Padding {
            size: usize::try_from(int(*size) as i64).map_err(|_| "Padding needs a size")?,
            character: *character,
            pad_to_left: *pad_to_left,
            inner: Box::new(child(inner, 0)?),
        },
        Gen::Double { min, max, places } => Node::Double {
            min: min(cx.props),
            max: max(cx.props),
            places: *places,
        },
        Gen::Compute {
            operator,
            left,
            right,
            places,
        } => Node::Compute {
            operator: *operator,
            left: Box::new(child(left, 0)?),
            right: Box::new(child(right, 1)?),
            places: *places,
        },
        Gen::ConvertNumber {
            size,
            characters,
            inner,
        } => Node::ConvertNumber {
            size: usize::try_from(int(*size) as i64).map_err(|_| "ConvertNumber needs a size")?,
            characters: characters.chars().collect(),
            inner: Box::new(child(inner, 0)?),
        },
        Gen::PermutationReference {
            table: referenced,
            field,
        } => {
            let (target, field_index) = locate(cx, referenced, field)?;
            let theirs = cx.ubbs[target]
                .as_ref()
                .ok_or("a permutation reference needs an update table")?;
            // One permutation per update but the last, each seeded from the referencing
            // field's update seed and sized by the ids the referenced table has then.
            let seed = field_seed(cx.table_seed, cx.field as i64);
            let permutations = (0..theirs.last_update_id())
                .map(|update| {
                    let mut rng = PdgfDefaultRandom::new(update_seed(seed, i64::from(update)));
                    Permutation::new(theirs.existing_count(update), &mut rng)
                })
                .collect::<Result<_, _>>()?;
            Node::PermutationReference(Box::new(PermutationRef {
                table: target,
                field: field_index,
                parent_field: cx.field,
                permutations,
            }))
        }
        Gen::FinwirePts {
            reference,
            start,
            end,
            format,
            update_id_offset,
        } => Node::FinwirePts(Box::new(build_pts(
            cx,
            table,
            *reference,
            (start(cx.props) as i64, end(cx.props) as i64),
            format,
            update_id_offset(cx.props).floor() as i32,
        )?)),
        Gen::FoundingDate {
            field,
            start,
            format,
        } => Node::FoundingDate {
            field: *field,
            start: *start,
            pattern: DatePattern::parse(format)?,
        },
    })
}

/// The quarters of a `FinwirePTSGenerator`: update `u` of the merged table is the quarter
/// `u` after the one holding `start`, and its rows are spread over the quarter's seconds
/// (the last quarter ends at `end`). Every FINWIRE table spreads with the stream of the
/// referenced field (the company table's `PTS`), so one update's rows get one spread.
fn build_pts(
    cx: &BuildCtx<'_>,
    table: usize,
    reference: Option<(&'static str, &'static str)>,
    (start, end): (i64, i64),
    format: &str,
    update_id_offset: i32,
) -> Result<PtsNode, String> {
    let find = |name: &str| {
        let index = cx.defs.iter().position(|d| d.name == name);
        index
            .and_then(|i| cx.ubbs[i].as_ref())
            .ok_or_else(|| format!("{name} was not prepared"))
    };
    let (companies, securities) = (find("FINWIRE-cmp")?, find("FINWIRE-sec")?);
    let (seed_table, seed_field) = match reference {
        Some((table, field)) => locate(cx, table, field)?,
        None => (table, cx.field),
    };
    let seed = field_seed(
        table_seed(PROJECT_SEED, cx.defs[seed_table].id),
        seed_field as i64,
    );
    let first_year = Civil::from_millis(start).year;
    let mut quarters = Vec::new();
    for update in 0..=companies.last_update_id() {
        let year = first_year + i64::from(update / 4);
        let (first_month, last_month, last_day) =
            [(1, 3, 31), (4, 6, 30), (7, 9, 30), (10, 12, 31)][update as usize % 4];
        let quarter_start = days_from_civil(year, first_month, 1) * MILLIS_PER_DAY;
        // The generator's calendar ends a quarter at 23:59:59 on its last day.
        let quarter_end =
            (days_from_civil(year, last_month, last_day) * MILLIS_PER_DAY + 86_399_000).min(end);
        let rows = merged_rows(companies, securities, update);
        let rng = PdgfDefaultRandom::new(update_seed(seed, i64::from(update)));
        quarters.push((
            quarter_start,
            time_spread(rows, quarter_end - quarter_start, rng)?,
        ));
    }
    Ok(PtsNode {
        pattern: DatePattern::parse(format)?,
        update_id_offset,
        quarters,
    })
}

/// A decimal generator's result: rounded to `places` and kept as a scaled integer, or the
/// plain double when no places are given (never written to a file).
fn decimal_value(value: f64, places: Option<u32>) -> Value {
    match places {
        Some(places) => {
            let scaled = scaled_long_half_even(value, places);
            Value::Number {
                plain: scaled as f64 / pow10(places) as f64,
                text: decimal_text(scaled, places),
            }
        }
        None => Value::Number {
            plain: value,
            text: value.to_string(),
        },
    }
}

/// What a generator reads from a value with `getPlainValue()`: only numbers (and dates,
/// which are numbers of milliseconds) have one.
fn plain_number(value: &Value) -> Option<f64> {
    match value {
        Value::Long(n) => Some(*n as f64),
        Value::Number { plain, .. } => Some(*plain),
        Value::Date { millis, .. } => Some(*millis as f64),
        _ => None,
    }
}

/// `ConvertNumberToStringGenerator.numberToCharacters`: `number` in base `characters.len()`,
/// most significant digit first, padded with the first character to `size` places.
fn number_to_characters(mut number: i64, size: usize, characters: &[char]) -> String {
    let base = characters.len() as i64;
    let mut out = vec![characters[0]; size];
    for slot in out.iter_mut().rev() {
        if number <= 0 {
            break;
        }
        *slot = characters[(number % base) as usize];
        number /= base;
    }
    out.into_iter().collect()
}

/// The index of a table and of one of its fields, by name.
fn locate(cx: &BuildCtx<'_>, table: &str, field: &str) -> Result<(usize, usize), String> {
    let target = cx
        .defs
        .iter()
        .position(|d| d.name == table)
        .ok_or_else(|| format!("referenced table {table} is not generated"))?;
    if target != cx.own {
        cx.referenced.borrow_mut()[target] = true;
    }
    let field = cx.defs[target]
        .fields
        .iter()
        .position(|f| f.name == field)
        .ok_or_else(|| format!("referenced field {field} not found"))?;
    Ok((target, field))
}

/// The broker share of the `HrJobId` generator a field is made of, looking through nulls.
fn find_broker_scale(generator: &Gen) -> Option<super::model::Num> {
    match generator {
        Gen::HrJobId { broker_scale } => Some(*broker_scale),
        Gen::Null { inner, .. } => find_broker_scale(inner),
        _ => None,
    }
}

fn action_index(action: Action) -> usize {
    match action {
        Action::New => 0,
        Action::Change => 1,
        Action::Delete => 2,
    }
}

/// A spread with the (seed, count, range) it was computed for.
type CachedSpread = ((i64, i64, i64), Rc<Vec<i64>>);

thread_local! {
    /// The spreads this thread used last, so the rows of one update share one computation.
    static SPREADS: RefCell<Vec<CachedSpread>> = const { RefCell::new(Vec::new()) };
}

/// [`time_spread`], remembered per thread: every row of an update needs the same spread.
fn cached_spread(count: i64, range: i64, rng: PdgfDefaultRandom) -> Result<Rc<Vec<i64>>, String> {
    let key = (rng.seed(), count, range);
    SPREADS.with(|cache| {
        let mut cache = cache.borrow_mut();
        if let Some((_, spread)) = cache.iter().find(|(k, _)| *k == key) {
            return Ok(Rc::clone(spread));
        }
        let spread = Rc::new(time_spread(count, range, rng)?);
        if cache.len() >= 4 {
            cache.remove(0);
        }
        cache.push((key, Rc::clone(&spread)));
        Ok(spread)
    })
}

/// `SpreadGenerator.spread`: `count` increasing offsets within `range`, each step at least 1
/// and proportional to one draw of `rng`.
fn time_spread(count: i64, range: i64, mut rng: PdgfDefaultRandom) -> Result<Vec<i64>, String> {
    if count <= 0 || count > range {
        return Err(format!("{count} rows do not fit a time range of {range}"));
    }
    let draws: Vec<f64> = (0..count).map(|_| rng.next_double()).collect();
    let total: f64 = draws.iter().sum();
    let factor = (range - count) as f64 / total;
    let mut sum = 0;
    Ok(draws
        .iter()
        .map(|d| {
            sum += 1 + (d * factor) as i64;
            sum
        })
        .collect())
}

fn child_ref(
    sub: &'static Gen,
    cx: &BuildCtx<'_>,
    parent_seed: i64,
    index: i64,
    table: usize,
) -> Result<Node, String> {
    build(sub, cx, row_seed_child(parent_seed, index), table)
}

fn build_reference(
    def: &'static RefDef,
    cx: &BuildCtx<'_>,
    elem_seed: i64,
    table: usize,
) -> Result<Node, String> {
    let target = match def.table {
        None => table,
        Some(name) => cx
            .defs
            .iter()
            .position(|d| d.name == name)
            .ok_or_else(|| format!("referenced table {name} is not generated"))?,
    };
    if target != table {
        cx.referenced.borrow_mut()[target] = true;
    }
    let field = cx.defs[target]
        .fields
        .iter()
        .position(|f| f.name == def.field)
        .ok_or_else(|| format!("referenced field {} not found", def.field))?;
    let offset = (def.update_id_offset)(cx.props).floor() as i32;
    let mut unique = Vec::new();
    if def.choose == Choose::GlobalUnique {
        let theirs = cx.ubbs[target]
            .as_ref()
            .ok_or("globalUnique needs an update table")?;
        // The permutations are drawn from this generator's own initialisation stream. Seeding
        // each child element's stream from it (`resetAndNextLong(childID)`) leaves its
        // counter at `seed + last child index`, so the first draw is one hash further on per
        // child past the first: the `<reference>`, a `sameChoiceAs` and the inner generator.
        let children = 1 + i64::from(def.same_choice_as.is_some()) + i64::from(def.inner.is_some());
        let mut rng = PdgfDefaultRandom::new(elem_seed);
        rng.re_seed_counter(elem_seed.wrapping_add(children - 1));
        let hist_ids: i64 = (0..=offset).map(|u| theirs.new_ids_count(u)).sum();
        let hist = Permutation::new(hist_ids, &mut rng)?;
        for update in 0..=theirs.last_update_id() {
            unique.push(if update <= offset {
                hist
            } else {
                Permutation::new(theirs.new_ids_count(update), &mut rng)?
            });
        }
    }
    let (mut ratio, mut security_updates, mut shuffles) = (0.0, Vec::new(), Vec::new());
    let mine = cx.ubbs[table].as_ref();
    let theirs = cx.ubbs[target].as_ref();
    match def.from {
        TimeFrame::Relative => {
            let (mine, theirs) = mine
                .zip(theirs)
                .ok_or("a relative time frame needs update tables")?;
            ratio = f64::from(theirs.last_update_id() - offset) / f64::from(mine.last_update_id());
        }
        TimeFrame::TradeSecurities | TimeFrame::MarketSecurities => {
            let mine = mine.ok_or("the securities time frame needs an update table")?;
            let first_day = if def.from == TimeFrame::TradeSecurities {
                cx.props.t_hist_begin_date
            } else {
                cx.props.dm_begin_date
            } as i64;
            security_updates = super::market::securities_updates(
                cx.props.fw_sec_begin_date as i64,
                first_day,
                mine.last_update_id(),
            );
        }
        _ => {}
    }
    if def.choose == Choose::UniqueWithoutNextDeleted {
        let theirs = theirs.ok_or("the reference needs an update table")?;
        let seed = field_seed(cx.table_seed, cx.field as i64);
        for update in 0..theirs.last_update_id() {
            let valid = theirs.existing_count(update) - theirs.deleted_ids_count(update + 1);
            let mut rng = PdgfDefaultRandom::new(update_seed(seed, i64::from(update)));
            shuffles.push(Permutation::new(valid, &mut rng)?);
        }
    }
    let inner = match def.inner {
        // The inner generator is the reference element's child after its `<reference>`s.
        Some(inner) => Some(Box::new(build(
            inner,
            cx,
            row_seed_child(elem_seed, 1),
            table,
        )?)),
        None => None,
    };
    Ok(Node::Reference(Box::new(RefNode {
        table: target,
        field,
        choose: def.choose,
        from: def.from,
        update_id_offset: offset,
        same_choice_as: def.same_choice_as,
        inner,
        id: def.id,
        marks_match: def.marks_match,
        parent_field: cx.field,
        unique,
        ratio,
        security_updates,
        shuffles,
    })))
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
