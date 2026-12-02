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
    pub(super) fields: &'static [FieldDef],
}

#[derive(Debug)]
pub(super) struct FieldDef {
    pub(super) name: &'static str,
    pub(super) generator: Gen,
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
    Null {
        probability: Num,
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
    /// The TPC-DI plugin generator for `HR.employeejobcode`.
    HrJobId {
        broker_scale: Num,
    },
}

impl std::fmt::Debug for Gen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Gen")
    }
}
