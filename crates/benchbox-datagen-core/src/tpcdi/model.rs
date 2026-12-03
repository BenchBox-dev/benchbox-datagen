//! Static description of generated tables: the shapes `schema_gen.rs` instantiates.
//!
//! These mirror PDGF's schema elements, restricted to the generators ported so far. Numeric
//! parameters that depend on the scale factor are functions of [`Props`], evaluated when a
//! table is prepared for generation.

use super::dicts_gen::Dict;
pub(super) use super::props_gen::Props;

/// A numeric schema parameter, evaluated in Java `double` arithmetic.
pub(super) type Num = fn(&Props) -> f64;

#[derive(Debug)]
pub(super) struct TableDef {
    pub(super) name: &'static str,
    /// Position of the table in the schema file; PDGF seeds tables by this id.
    pub(super) id: i64,
    pub(super) size: Num,
    /// Present for tables of PDGF type `update`.
    pub(super) update: Option<UpdateDef>,
    pub(super) fields: &'static [FieldDef],
}

/// How an update table grows and changes between updates.
#[derive(Debug)]
pub(super) struct UpdateDef {
    pub(super) new_percentage: Num,
    pub(super) change_percentage: Num,
    pub(super) delete_percentage: Num,
    pub(super) min_update_size: Num,
    pub(super) update_last_id: Num,
}

#[derive(Debug)]
pub(super) struct FieldDef {
    pub(super) name: &'static str,
    /// The field's `size`: fixed-width output pads values to it.
    pub(super) size: usize,
    /// Share of updates that change this field, as PDGF reads it (see the design note).
    pub(super) update_percentage: Num,
    pub(super) generator: Gen,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CaseMode {
    FirstUpper,
    Upper,
    Lower,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Choose {
    SameChoiceAs,
    Random,
    GlobalUnique,
    /// A field of the same row, regenerated for the state of its id at the update it was
    /// created in (`from="atInsert"`).
    IntraTupel,
    /// `relativeUnique_withoutDeletedInNextUpdate`: each row of an update takes a different
    /// id of the ones that stay for the next update too.
    UniqueWithoutNextDeleted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TimeFrame {
    Unset,
    /// The update of the referencing field (`sameTimeFrame`).
    Same,
    /// Always the historical part (update 0).
    Historical,
    /// The update `offset + floor(own update * ratio)`, the ratio being the referenced
    /// table's updates over this table's (`relativeTimeFrame`).
    Relative,
    /// The update the id was created in (`atInsert`).
    AtInsert,
    /// The TPC-DI `Trade-FinWireSecMapping`: the securities update that covers the day.
    TradeSecurities,
    /// The TPC-DI `DailyMarket-FinWireSecMapping`: the securities update behind the day's
    /// market data.
    MarketSecurities,
}

/// The historical part of a `DateTimeGenerator` over an update table.
pub(super) struct Historical {
    pub(super) updates: Num,
    pub(super) start: Num,
    pub(super) end: Num,
}

/// A `ReferenceGenerator` (or the TPC-DI plugin subclass that also reports whether the
/// reference matched).
pub(super) struct RefDef {
    /// Referenced table; `None` means the table the generator is in.
    pub(super) table: Option<&'static str>,
    pub(super) field: &'static str,
    pub(super) choose: Choose,
    pub(super) from: TimeFrame,
    pub(super) update_id_offset: Num,
    /// `sameChoiceAs`: the field of this table and the id of the generator in it whose
    /// choice is reused.
    pub(super) same_choice_as: Option<(usize, &'static str)>,
    /// Generator run when the reference is invalid (no row could be chosen).
    pub(super) inner: Option<&'static Gen>,
    pub(super) id: Option<&'static str>,
    pub(super) marks_match: bool,
}

/// One PDGF generator element. Nested generators draw from the same random stream as their
/// parent, in the order the parent runs them.
pub(super) enum Gen {
    Id {
        min: i64,
    },
    Long {
        min: Num,
        max: Num,
    },
    DictList {
        dict: Dict,
        disable_rng: bool,
    },
    /// With `same_choice_as` the null decision is taken from another field's generator
    /// (the one carrying that `id`) instead of drawing one.
    Null {
        probability: Num,
        same_choice_as: Option<(usize, &'static str)>,
        id: Option<&'static str>,
        inner: &'static Gen,
    },
    RandomAString {
        min: Num,
        max: Num,
        characters: &'static str,
    },
    PrePostfix {
        prefix: Option<&'static str>,
        postfix: Option<&'static str>,
        inner: &'static Gen,
    },
    SimpleFormatNumber {
        format: &'static str,
        inner: &'static Gen,
    },
    DateTime {
        start: Num,
        end: Num,
        format: &'static str,
        fixed_step: bool,
        disable_rng: bool,
        /// The first updates (`historicalUpdateIDsCount` of them) cover their own date range.
        historical: Option<Historical>,
    },
    DetailFromDate {
        field: usize,
        format: &'static str,
        fiscal: bool,
    },
    StaticValue {
        value: Option<&'static str>,
    },
    OtherFieldValue {
        field: usize,
    },
    Switch {
        on: &'static Gen,
        cases: &'static [(&'static str, Gen)],
        default: Option<&'static Gen>,
    },
    Sequential {
        subs: &'static [Gen],
    },
    /// With `same_choice_as` the choice is the one another field's probability generator (the
    /// one carrying that `id`) made for this row, and nothing is drawn.
    Probability {
        choices: &'static [(Num, Gen)],
        same_choice_as: Option<(usize, &'static str)>,
        id: Option<&'static str>,
    },
    /// The TPC-DI `TradeSourceTradeTypeGenerator`: a new row is a buy, a deleted row a sell,
    /// the limit or market kind chosen by one draw. `choices` are limit buy, limit sell,
    /// market buy and market sell.
    TradeType {
        choices: &'static [(Num, Gen)],
        id: Option<&'static str>,
    },
    /// PDGF's `ActionDeleteIsAlsoUpdateGenerator`: a deleted row reseeds the stream from its
    /// first draw, so it gets a new value instead of the one its insert had.
    ActionDeleteIsAlsoUpdate {
        inner: &'static Gen,
    },
    /// PDGF's `GlobalRowGenerator`: the row's position over all updates.
    GlobalRow,
    /// The TPC-DI `GlobalRowIDOfInsertGenerator`: the global row of the insert of the row's id.
    GlobalRowOfInsert,
    /// `FormulaGenerator` over `getGlobalRowID() * 4 + add`: a sequence number with four
    /// slots per global row.
    GlobalRowDsn {
        add: i64,
    },
    /// PDGF's `AddRandomSecondsGenerator`: another field's date plus a random number of
    /// seconds in `[min_millis, max_millis]`.
    AddRandomSeconds {
        field: usize,
        format: &'static str,
        min_millis: i64,
        max_millis: i64,
    },
    UpperLower {
        mode: CaseMode,
        inner: Option<&'static Gen>,
    },
    Reference(RefDef),
    /// `Prospect.agencyid`: up to three leading characters of a field plus the row id.
    ProspectAgencyId {
        field: usize,
    },
    /// PDGF's `UpdateActionTypeGenerator`: a label for new, changed or deleted rows.
    UpdateAction {
        labels: [&'static str; 3],
    },
    /// The TPC-DI action label of the row's update. Labels are in the order new, changed and
    /// deleted customer, then added, updated and closed account.
    CustMgmtAction {
        labels: [&'static str; 6],
    },
    /// PDGF's `CDCSequenceGenerator`: the row's position in the table over all updates.
    CdcSequence,
    /// `Account.ca_c_id`: the customer the account belongs to.
    CustomerId,
    /// `WatchHistory.w_c_id`: the customer of the watch.
    WatchCustomer,
    /// `WatchHistory.w_s_symb`: the symbol of the security of the watch.
    WatchSymbol {
        table: &'static str,
        field: &'static str,
    },
    /// `Customer.c_dob`: a birthday relative to the batch date of the row's batch.
    Birthday {
        table: &'static str,
        field: &'static str,
        error_rate: Num,
        format: &'static str,
    },
    /// `Customer.c_email_*`: `first.[middle.]last@provider` from the row's name fields.
    CustomerEmail {
        dict: Dict,
        l_name: usize,
        f_name: usize,
        m_name: usize,
    },
    /// `Account.ca_b_id`: the id of a random HR employee holding the broker job.
    RandomBroker {
        table: &'static str,
        field: &'static str,
    },
    /// A generator no ported table needs yet; fails if it is ever run.
    Unsupported(&'static str),
    /// The TPC-DI plugin generator for `HR.employeejobcode`.
    HrJobId {
        broker_scale: Num,
    },
    /// PDGF's `PaddingGenerator`: pads (or cuts) the child's text to `size` characters. The
    /// child's number, if any, is kept for readers of the plain value.
    Padding {
        size: Num,
        character: char,
        pad_to_left: bool,
        inner: &'static Gen,
    },
    /// PDGF's `DoubleGenerator`; with `places` the value is rounded and kept as a scaled integer.
    Double {
        min: Num,
        max: Num,
        places: Option<u32>,
    },
    /// PDGF's `ComputeGenerator`: `left operator right` over the children's plain values.
    Compute {
        operator: char,
        left: &'static Gen,
        right: &'static Gen,
        places: Option<u32>,
    },
    /// PDGF's `ConvertNumberToStringGenerator`: the child's number written in the digits of
    /// `characters`, `size` places wide.
    ConvertNumber {
        size: Num,
        characters: &'static str,
        inner: &'static Gen,
    },
    /// PDGF's `PermutationReferenceGenerator`: every row of an update takes a different
    /// existing row of the referenced update table.
    PermutationReference {
        table: &'static str,
        field: &'static str,
    },
    /// The TPC-DI plugin's `FinwirePTSGenerator`: the timestamp of a row of a quarter's file.
    FinwirePts {
        reference: Option<(&'static str, &'static str)>,
        start: Num,
        end: Num,
        format: &'static str,
        update_id_offset: Num,
    },
    /// The TPC-DI plugin's `FoundingDateGenerator`: a date from `start` to a year before the
    /// row's `PTS`.
    FoundingDate {
        field: usize,
        start: i64,
        format: &'static str,
    },
}

impl std::fmt::Debug for Gen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Gen")
    }
}
