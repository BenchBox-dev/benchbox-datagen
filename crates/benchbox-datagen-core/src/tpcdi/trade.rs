//! `TradeSource`: the lifecycle of every trade as one row, split into the files `Trade`,
//! `TradeHistory`, `CashTransaction` and `HoldingHistory`.
//!
//! A row is a day's trade (update) that is either a buy (a new id) or a sell (a deleted id,
//! the sale of an earlier buy), and carries every field any of the four tables needs. The
//! output class `TradeSourceOutput` writes zero to three "entries" of each table from it,
//! depending on when the trade's states fall relative to the end of the historical load.
//! Entries that fall after it go to the batch of their day, with change-data-capture columns.

use std::ops::AddAssign;

use super::generate::{PreparedTable, Value, World};
use super::model::Props;
use super::update::Upd;
use super::{
    AUDIT_HEADER, Dir, LINE_END, TpcdiError, Workers, WrittenFile, run_chunks_n, write_file,
    write_history_file,
};

const MILLIS_PER_DAY: i64 = super::java::MILLIS_PER_DAY;

/// Which field fills each column of an entry; `None` is a column the entry leaves empty.
type Entry = &'static [Option<Field>];

use Field::*;

/// The `TradeSource` fields the entries read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Field {
    CdcFlagInsert,
    CdcFlagUpdate,
    CdcDsnDts,
    CdcDsnSubmitOrCancel,
    CdcDsnComplete,
    CdcDsnCash,
    TId,
    Dts,
    PendingStatus,
    TradeType,
    IsCash,
    Symbol,
    Quantity,
    BidPrice,
    Account,
    ExecName,
    SubmitOrCancelDts,
    SubmitOrCancelStatus,
    CompleteDts,
    CompleteStatus,
    TradePrice,
    Charge,
    Commission,
    Tax,
    HoldingTradeId,
    BeforeQuantity,
    AfterQuantity,
    CashDts,
    CashAmount,
    CashName,
}

impl Field {
    const ALL: [Field; 30] = [
        CdcFlagInsert,
        CdcFlagUpdate,
        CdcDsnDts,
        CdcDsnSubmitOrCancel,
        CdcDsnComplete,
        CdcDsnCash,
        TId,
        Dts,
        PendingStatus,
        TradeType,
        IsCash,
        Symbol,
        Quantity,
        BidPrice,
        Account,
        ExecName,
        SubmitOrCancelDts,
        SubmitOrCancelStatus,
        CompleteDts,
        CompleteStatus,
        TradePrice,
        Charge,
        Commission,
        Tax,
        HoldingTradeId,
        BeforeQuantity,
        AfterQuantity,
        CashDts,
        CashAmount,
        CashName,
    ];

    fn name(self) -> &'static str {
        match self {
            CdcFlagInsert => "cdc_flag_insert",
            CdcFlagUpdate => "cdc_flag_update",
            CdcDsnDts => "cdc_dsn_dts",
            CdcDsnSubmitOrCancel => "cdc_dsn_dts_sbmt_or_cncl",
            CdcDsnComplete => "cdc_dsn_dts_cmpt",
            CdcDsnCash => "cdc_dsn_dts_ct",
            TId => "t_id",
            Dts => "dts",
            PendingStatus => "th_st_id_pndg",
            TradeType => "t_tt_id",
            IsCash => "t_is_cash",
            Symbol => "t_s_symb",
            Quantity => "t_qty",
            BidPrice => "t_bid_price",
            Account => "t_ca_id",
            ExecName => "t_exec_name",
            SubmitOrCancelDts => "th_dts_sbmt_or_cncl",
            SubmitOrCancelStatus => "th_st_id_sbmt_or_cncl",
            CompleteDts => "th_dts_cmpt",
            CompleteStatus => "th_st_id_cmpt",
            TradePrice => "t_trade_price",
            Charge => "t_chrg",
            Commission => "t_comm",
            Tax => "t_tax",
            HoldingTradeId => "hh_h_t_id",
            BeforeQuantity => "hh_before_qty",
            AfterQuantity => "hh_after_qty",
            CashDts => "ct_dts",
            CashAmount => "ct_amt",
            CashName => "ct_name",
        }
    }
}

const fn f(field: Field) -> Option<Field> {
    Some(field)
}

// The seven kinds of `Trade` entry. The first three are the historical load's: a pending
// state, a submitted or cancelled one and a completed one. The others are the same states
// as change-data-capture rows of an incremental batch.
const TRADE_PENDING: Entry = &[
    f(TId),
    f(Dts),
    f(PendingStatus),
    f(TradeType),
    f(IsCash),
    f(Symbol),
    f(Quantity),
    f(BidPrice),
    f(Account),
    f(ExecName),
    None,
    None,
    None,
    None,
];
const TRADE_SUBMITTED: Entry = &[
    f(TId),
    f(SubmitOrCancelDts),
    f(SubmitOrCancelStatus),
    f(TradeType),
    f(IsCash),
    f(Symbol),
    f(Quantity),
    f(BidPrice),
    f(Account),
    f(ExecName),
    None,
    None,
    None,
    None,
];
const TRADE_COMPLETE: Entry = &[
    f(TId),
    f(CompleteDts),
    f(CompleteStatus),
    f(TradeType),
    f(IsCash),
    f(Symbol),
    f(Quantity),
    f(BidPrice),
    f(Account),
    f(ExecName),
    f(TradePrice),
    f(Charge),
    f(Commission),
    f(Tax),
];
const TRADE_PENDING_CDC: Entry = &[
    f(CdcFlagInsert),
    f(CdcDsnDts),
    f(TId),
    f(Dts),
    f(PendingStatus),
    f(TradeType),
    f(IsCash),
    f(Symbol),
    f(Quantity),
    f(BidPrice),
    f(Account),
    f(ExecName),
    None,
    None,
    None,
    None,
];
const TRADE_SUBMITTED_INSERT_CDC: Entry = &[
    f(CdcFlagInsert),
    f(CdcDsnSubmitOrCancel),
    f(TId),
    f(SubmitOrCancelDts),
    f(SubmitOrCancelStatus),
    f(TradeType),
    f(IsCash),
    f(Symbol),
    f(Quantity),
    f(BidPrice),
    f(Account),
    f(ExecName),
    None,
    None,
    None,
    None,
];
const TRADE_SUBMITTED_UPDATE_CDC: Entry = &[
    f(CdcFlagUpdate),
    f(CdcDsnSubmitOrCancel),
    f(TId),
    f(SubmitOrCancelDts),
    f(SubmitOrCancelStatus),
    f(TradeType),
    f(IsCash),
    f(Symbol),
    f(Quantity),
    f(BidPrice),
    f(Account),
    f(ExecName),
    None,
    None,
    None,
    None,
];
const TRADE_COMPLETE_CDC: Entry = &[
    f(CdcFlagUpdate),
    f(CdcDsnComplete),
    f(TId),
    f(CompleteDts),
    f(CompleteStatus),
    f(TradeType),
    f(IsCash),
    f(Symbol),
    f(Quantity),
    f(BidPrice),
    f(Account),
    f(ExecName),
    f(TradePrice),
    f(Charge),
    f(Commission),
    f(Tax),
];
const HISTORY_PENDING: Entry = &[f(TId), f(Dts), f(PendingStatus)];
const HISTORY_SUBMITTED: Entry = &[f(TId), f(SubmitOrCancelDts), f(SubmitOrCancelStatus)];
const HISTORY_COMPLETE: Entry = &[f(TId), f(CompleteDts), f(CompleteStatus)];
const HOLDING: Entry = &[
    f(HoldingTradeId),
    f(TId),
    f(BeforeQuantity),
    f(AfterQuantity),
];
const HOLDING_CDC: Entry = &[
    f(CdcFlagInsert),
    f(CdcDsnComplete),
    f(HoldingTradeId),
    f(TId),
    f(BeforeQuantity),
    f(AfterQuantity),
];
const CASH: Entry = &[f(Account), f(CashDts), f(CashAmount), f(CashName)];
const CASH_CDC: Entry = &[
    f(CdcFlagInsert),
    f(CdcDsnCash),
    f(Account),
    f(CashDts),
    f(CashAmount),
    f(CashName),
];

/// Which table an entry goes to, with what the audits count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// A pending `Trade` entry, historical or incremental.
    Pending,
    /// A submitted or cancelled `Trade` entry that is not an incremental insert.
    Submitted,
    /// The incremental submitted entry of a market order, which inserts the trade.
    SubmittedInsert,
    Complete,
    History,
    Holding,
    Cash,
}

/// What the audit files count, by batch (0 is the historical load).
#[derive(Debug, Clone, Copy, Default)]
struct Counts {
    /// Per batch: records, new trades, cancelled trades, invalid commissions and charges.
    trade: [[i64; 5]; BATCHES],
    /// Records, then limit buy, limit sell, market buy and market sell trades, then
    /// cancelled limit trades.
    history: [i64; 6],
    holding: [i64; BATCHES],
    cash: [i64; BATCHES],
}

impl AddAssign for Counts {
    fn add_assign(&mut self, other: Self) {
        for b in 0..BATCHES {
            for (mine, theirs) in self.trade[b].iter_mut().zip(other.trade[b]) {
                *mine += theirs;
            }
            self.holding[b] += other.holding[b];
            self.cash[b] += other.cash[b];
        }
        for (mine, theirs) in self.history.iter_mut().zip(other.history) {
            *mine += theirs;
        }
    }
}

/// The historical load and the two incremental batches.
const BATCHES: usize = 3;
/// Output slots of one chunk: trade history, then trade, holding and cash per batch.
const HISTORY_SLOT: usize = 0;
const TRADE_SLOT: usize = 1;
const HOLDING_SLOT: usize = TRADE_SLOT + BATCHES;
const CASH_SLOT: usize = HOLDING_SLOT + BATCHES;
const SLOTS: usize = CASH_SLOT + BATCHES;

/// Where each field sits in a generated `TradeSource` row.
struct Columns([usize; Field::ALL.len()]);

impl Columns {
    fn new(table: &PreparedTable) -> Result<Self, String> {
        let mut at = [0; Field::ALL.len()];
        for (slot, field) in at.iter_mut().zip(Field::ALL) {
            *slot = table
                .field_index(field.name())
                .ok_or_else(|| format!("TradeSource has no field {}", field.name()))?;
        }
        Ok(Self(at))
    }

    fn of<'v>(&self, values: &'v [Value], field: Field) -> &'v Value {
        let position = Field::ALL.iter().position(|&x| x == field).expect("listed");
        &values[self.0[position]]
    }

    fn text<'v>(&self, values: &'v [Value], field: Field) -> &'v str {
        match self.of(values, field) {
            Value::Text(text) => text,
            _ => "",
        }
    }

    /// A date's instant, `Long.MAX_VALUE` when the field is null.
    fn millis_or_max(&self, values: &[Value], field: Field) -> i64 {
        self.of(values, field).millis().unwrap_or(i64::MAX)
    }
}

/// Splits rows into entries; shared by every thread.
struct Splitter {
    columns: Columns,
    /// `THistEndDate`: the end of the historical load.
    historical_end: i64,
    /// `NUMBER_OF_INCREMENTAL_BATCHES`.
    batches: i64,
}

/// One chunk's output buffers and counters.
struct Sink<'o> {
    outs: &'o mut [Vec<u8>],
    counts: Counts,
}

impl Splitter {
    /// `TradeSourceOutput.calcBatch`: the incremental batch a timestamp belongs to.
    fn batch_of(&self, millis: i64) -> i64 {
        (millis - self.historical_end) / MILLIS_PER_DAY + 1
    }

    fn batch_slot(&self, millis: i64) -> Result<Option<usize>, String> {
        let batch = self.batch_of(millis);
        if batch > self.batches {
            return Ok(None);
        }
        usize::try_from(batch)
            .map(Some)
            .map_err(|_| format!("timestamp {millis} is before the first incremental batch"))
    }

    fn emit(
        &self,
        sink: &mut Sink<'_>,
        values: &[Value],
        entry: Entry,
        kind: Kind,
        batch: usize,
        slot: usize,
    ) {
        let out = &mut sink.outs[slot];
        for (i, field) in entry.iter().enumerate() {
            if i > 0 {
                out.push(b'|');
            }
            if let Some(field) = field {
                self.columns.of(values, *field).write_to(out);
            }
        }
        out.extend_from_slice(LINE_END);
        self.count(&mut sink.counts, values, entry, kind, batch);
    }

    /// The audit counters one entry adds to (`TradeAuditVar` and its siblings).
    fn count(&self, counts: &mut Counts, values: &[Value], entry: Entry, kind: Kind, batch: usize) {
        let c = &self.columns;
        match kind {
            Kind::Pending | Kind::Submitted | Kind::SubmittedInsert | Kind::Complete => {
                let trade = &mut counts.trade[batch];
                trade[0] += 1;
                if batch == 0 || matches!(kind, Kind::Pending | Kind::SubmittedInsert) {
                    trade[1] += 1;
                }
                if matches!(kind, Kind::Submitted | Kind::SubmittedInsert)
                    && c.text(values, SubmitOrCancelStatus) == "CNCL"
                {
                    trade[2] += 1;
                }
                if kind == Kind::Complete {
                    let plain = |field| match c.of(values, field) {
                        Value::Number { plain, .. } => *plain,
                        Value::Long(n) => *n as f64,
                        _ => f64::NAN,
                    };
                    let value = plain(TradePrice) * plain(Quantity) as i64 as f64;
                    trade[3] += i64::from(plain(Commission) > value);
                    trade[4] += i64::from(plain(Charge) > value);
                }
            }
            Kind::History => {
                let history = &mut counts.history;
                history[0] += 1;
                // The status is the entry's third column.
                if entry[2].is_some_and(|field| c.text(values, field) == "CNCL") {
                    history[5] += 1;
                }
                let kind = c.text(values, TradeType).as_bytes();
                let slot = match (kind.get(1), kind.get(2)) {
                    (Some(b'L'), Some(b'B')) => 1,
                    (Some(b'L'), _) => 2,
                    (_, Some(b'B')) => 3,
                    _ => 4,
                };
                history[slot] += 1;
            }
            Kind::Holding => counts.holding[batch] += 1,
            Kind::Cash => counts.cash[batch] += 1,
        }
    }

    /// `TradeSourceOutput.split`: the entries a row writes.
    fn split(&self, sink: &mut Sink<'_>, values: &[Value]) -> Result<(), String> {
        let c = &self.columns;
        let end = self.historical_end;
        let submitted = c.text(values, SubmitOrCancelStatus) == "SBMT";
        let trade_type = c.text(values, TradeType);
        let limit = trade_type == "TLB" || trade_type == "TLS";
        let complete = c.millis_or_max(values, CompleteDts);
        let cash = c.millis_or_max(values, CashDts);
        let submit = c
            .of(values, SubmitOrCancelDts)
            .millis()
            .ok_or("a trade has no submit time")?;
        let dts = c
            .of(values, Dts)
            .millis()
            .ok_or("a trade has no pending time")?;

        // Trade.
        if submitted && complete < end {
            self.emit(sink, values, TRADE_COMPLETE, Kind::Complete, 0, TRADE_SLOT);
        } else {
            if submit <= end {
                let slot = TRADE_SLOT;
                self.emit(sink, values, TRADE_SUBMITTED, Kind::Submitted, 0, slot);
            } else {
                if dts <= end {
                    if limit {
                        self.emit(sink, values, TRADE_PENDING, Kind::Pending, 0, TRADE_SLOT);
                    }
                } else if limit && let Some(batch) = self.batch_slot(dts)? {
                    let slot = TRADE_SLOT + batch;
                    self.emit(sink, values, TRADE_PENDING_CDC, Kind::Pending, batch, slot);
                }
                if let Some(batch) = self.batch_slot(submit)? {
                    let (entry, kind) = if limit {
                        (TRADE_SUBMITTED_UPDATE_CDC, Kind::Submitted)
                    } else {
                        (TRADE_SUBMITTED_INSERT_CDC, Kind::SubmittedInsert)
                    };
                    self.emit(sink, values, entry, kind, batch, TRADE_SLOT + batch);
                }
            }
            if submitted && let Some(batch) = self.batch_slot(complete)? {
                let slot = TRADE_SLOT + batch;
                self.emit(
                    sink,
                    values,
                    TRADE_COMPLETE_CDC,
                    Kind::Complete,
                    batch,
                    slot,
                );
            }
        }

        // Trade history, historical load only.
        if dts <= end && limit {
            self.emit(
                sink,
                values,
                HISTORY_PENDING,
                Kind::History,
                0,
                HISTORY_SLOT,
            );
        }
        if submit <= end {
            self.emit(
                sink,
                values,
                HISTORY_SUBMITTED,
                Kind::History,
                0,
                HISTORY_SLOT,
            );
        }
        if submitted && complete <= end {
            self.emit(
                sink,
                values,
                HISTORY_COMPLETE,
                Kind::History,
                0,
                HISTORY_SLOT,
            );
        }

        // Holding history.
        if submitted {
            if complete <= end {
                self.emit(sink, values, HOLDING, Kind::Holding, 0, HOLDING_SLOT);
            } else if let Some(batch) = self.batch_slot(complete)? {
                self.emit(
                    sink,
                    values,
                    HOLDING_CDC,
                    Kind::Holding,
                    batch,
                    HOLDING_SLOT + batch,
                );
            }
        }

        // Cash transactions.
        if submitted {
            if cash <= end {
                self.emit(sink, values, CASH, Kind::Cash, 0, CASH_SLOT);
            } else if let Some(batch) = self.batch_slot(cash)? {
                self.emit(sink, values, CASH_CDC, Kind::Cash, batch, CASH_SLOT + batch);
            }
        }
        Ok(())
    }
}

/// Writes the trade files of every batch and their audit files.
pub(super) fn write_trade_source(
    world: &World,
    props: &Props,
    batch_dir: &dyn Fn(usize) -> Result<Dir, TpcdiError>,
    workers: Workers<'_>,
    written: &mut Vec<WrittenFile>,
) -> Result<(), TpcdiError> {
    let table = world
        .table("TradeSource")
        .ok_or("TradeSource was not prepared")?;
    let ubb = table
        .update_blackbox()
        .ok_or("TradeSource has no updates")?;
    let splitter = Splitter {
        columns: Columns::new(table)?,
        historical_end: props.t_hist_end_date as i64,
        batches: props.number_of_incremental_batches as i64,
    };
    let (history, daily) = (ubb.rows_in_update(0), ubb.rows_in_update(1));
    let total = history + daily * i64::from(ubb.last_update_id());
    let (mut outputs, counts) =
        run_chunks_n::<Counts, _>(total as usize, workers, SLOTS, |range, outs| {
            let mut sink = Sink {
                outs,
                counts: Counts::default(),
            };
            let mut values = Vec::with_capacity(table.field_count());
            for global in range {
                let global = global as i64;
                let (update, row) = if global < history {
                    (0, global)
                } else {
                    (
                        1 + ((global - history) / daily) as i32,
                        (global - history) % daily,
                    )
                };
                let (action, id) = ubb.alternating_row(update, row);
                let mut upd = Upd {
                    id,
                    action,
                    update_id: update,
                    field_update_ids: None,
                    ca_action: None,
                    rows_this_update: ubb.rows_in_update(update),
                };
                upd.field_update_ids = Some(ubb.field_update_ids(&upd)?);
                table.update_row(world, &upd, row, &mut values)?;
                splitter.split(&mut sink, &values)?;
            }
            Ok(sink.counts)
        })?;

    let batches = splitter.batches as usize + 1;
    for batch in 0..batches {
        let dir = batch_dir(batch + 1)?;
        let number = batch + 1;
        let files: &[(&'static str, usize)] = &[
            ("Trade", TRADE_SLOT + batch),
            ("CashTransaction", CASH_SLOT + batch),
            ("HoldingHistory", HOLDING_SLOT + batch),
        ];
        for &(name, slot) in files {
            write_history_file(
                &dir,
                number,
                name,
                std::mem::take(&mut outputs[slot]),
                written,
            )?;
            written.push(write_file(
                &dir,
                number,
                &format!("{name}_audit.csv"),
                vec![audit(name, number, batch, &counts).into_bytes()],
            )?);
        }
        if batch == 0 {
            write_history_file(
                &dir,
                1,
                "TradeHistory",
                std::mem::take(&mut outputs[HISTORY_SLOT]),
                written,
            )?;
            written.push(write_file(
                &dir,
                1,
                "TradeHistory_audit.csv",
                vec![audit("TradeHistory", 1, 0, &counts).into_bytes()],
            )?);
        }
    }
    Ok(())
}

/// The audit file of one table and batch.
fn audit(table: &str, number: usize, batch: usize, counts: &Counts) -> String {
    let mut text = format!("{AUDIT_HEADER}\r\n");
    let mut line = |set: &str, attribute: &str, value: i64| {
        text.push_str(&format!("{set},{number},,{attribute},{value},\r\n"));
    };
    match table {
        "Trade" => {
            let t = counts.trade[batch];
            for (attribute, value) in [
                ("T_Records", t[0]),
                ("T_NEW", t[1]),
                ("T_CanceledTrades", t[2]),
                ("T_InvalidCommision", t[3]),
                ("T_InvalidCharge", t[4]),
            ] {
                line("DimTrade", attribute, value);
            }
        }
        "TradeHistory" => {
            let h = counts.history;
            for (attribute, value) in [
                ("TH_Records", h[0]),
                ("TH_TLBTrades", h[1]),
                ("TH_TLSTrades", h[2]),
                ("TH_TMBTrades", h[3]),
                ("TH_TMSTrades", h[4]),
                ("TH_CanceledLTrades", h[5]),
            ] {
                line("DimTradeHistory", attribute, value);
            }
        }
        "HoldingHistory" => line("FactHoldings", "HH_RECORDS", counts.holding[batch]),
        _ => {
            // Cash transactions are all trades; no accounts are created or updated by them.
            for (attribute, value) in [
                ("CT_Records", counts.cash[batch]),
                ("CT_Trades", counts.cash[batch]),
                ("CT_AccountsCreations", 0),
                ("CT_UpdatedAccounts", 0),
            ] {
                line("DimTradeHistory", attribute, value);
            }
        }
    }
    text
}
