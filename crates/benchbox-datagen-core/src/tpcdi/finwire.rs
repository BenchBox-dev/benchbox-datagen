//! `FINWIRE<year>Q<n>`: the quarterly financial wire files of Batch 1.
//!
//! Three update tables (`FINWIRE-cmp` companies, `FINWIRE-sec` securities, `FINWIRE-fin`
//! financial reports) are merged into one composite table whose update `u` is quarter `u`
//! after the first. Update 0 holds only the historical companies. Update `u > 0` holds the
//! companies of update `u`, the securities of update `u - 1` and one financial report for
//! every company that existed after update `u - 1`: all the reports first, then the
//! companies and securities interleaved at random (`MergeUpdateBlackBox`).

use super::generate::{PreparedTable, Value, World};
use super::rng::{PROJECT_SEED, PdgfDefaultRandom, table_seed};
use super::update::{Action, Upd, UpdateBlackBox};
use super::{
    AUDIT_HEADER, Counters, Dir, LINE_END, ROWS_PER_CHUNK, TpcdiError, Workers, WrittenFile,
    run_files, schema_gen,
};

/// The year of the first quarter's file name.
const FIRST_YEAR: usize = 1967;

/// How many rows update `update` of the merged table has.
pub(super) fn merged_rows(
    companies: &UpdateBlackBox,
    securities: &UpdateBlackBox,
    update: i32,
) -> i64 {
    if update == 0 {
        return companies.rows_in_update(0);
    }
    companies.rows_in_update(update)
        + securities.rows_in_update(update - 1)
        + companies.existing_count(update - 1)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    Company,
    Security,
    Financial,
}

/// One row of a quarter's file: which table makes it and which of that table's rows in the
/// quarter it is (the state of the id it shows is worked out when the row is written).
struct PlannedRow {
    source: Source,
    index: i64,
}

/// The tables of the merge, with what `FinWireFinBlackBox` adds: a report has no update
/// permutation of its own, its ids are consecutive over the updates (the first id of an
/// update follows the running total of reports, which starts one too high).
struct Merge<'w> {
    companies: &'w PreparedTable,
    securities: &'w PreparedTable,
    financials: &'w PreparedTable,
    company_ubb: &'w UpdateBlackBox,
    security_ubb: &'w UpdateBlackBox,
    /// `FinWireFinBlackBox.maxRowIDCache`: reports in updates up to and including each one.
    report_totals: Vec<i64>,
}

impl<'w> Merge<'w> {
    fn new(world: &'w World) -> Result<Self, String> {
        let table = |name: &str| {
            world
                .table(name)
                .ok_or_else(|| format!("{name} was not prepared"))
        };
        let (companies, securities, financials) = (
            table("FINWIRE-cmp")?,
            table("FINWIRE-sec")?,
            table("FINWIRE-fin")?,
        );
        let company_ubb = companies
            .update_blackbox()
            .ok_or("FINWIRE-cmp has no updates")?;
        let security_ubb = securities
            .update_blackbox()
            .ok_or("FINWIRE-sec has no updates")?;
        let mut report_totals = vec![company_ubb.rows_in_update(0)];
        for update in 1..=company_ubb.last_update_id() {
            let last = report_totals[update as usize - 1];
            report_totals.push(last + company_ubb.existing_count(update));
        }
        Ok(Self {
            companies,
            securities,
            financials,
            company_ubb,
            security_ubb,
            report_totals,
        })
    }

    fn last_update(&self) -> i32 {
        self.company_ubb.last_update_id()
    }

    fn reports_in_update(&self, update: i32) -> i64 {
        self.company_ubb.existing_count(update)
    }

    /// The state of a new report `index` of its update.
    fn report(&self, update: i32, index: i64) -> Result<Upd, String> {
        let id = if update == 0 {
            index
        } else {
            index + self.report_totals[update as usize - 1] + 1
        };
        let upd = Upd {
            id,
            action: Action::New,
            update_id: update,
            field_update_ids: None,
            ca_action: None,
            rows_this_update: 0,
        };
        self.with_fields(self.financials, upd)
    }

    fn with_fields(&self, table: &PreparedTable, mut upd: Upd) -> Result<Upd, String> {
        let ubb = table.update_blackbox().ok_or("table has no updates")?;
        upd.field_update_ids = Some(ubb.field_update_ids(&upd)?);
        Ok(upd)
    }

    /// `generateUpdateInSubtable` for an update table with changes: row `row` of the table's
    /// update is the new, changed or deleted id its update permutation says. Update 0 has
    /// only new ids and a row is its own id, whatever the update permutation says.
    fn row_of(
        &self,
        table: &PreparedTable,
        ubb: &UpdateBlackBox,
        update: i32,
        row: i64,
    ) -> Result<Upd, String> {
        if update == 0 {
            return self.with_fields(table, self.historical_row(row));
        }
        let slot = ubb.line_slot(update, row);
        let (new, changed) = (ubb.new_ids_count(update), ubb.changed_ids_count(update));
        let (action, id) = if slot < new {
            (Action::New, ubb.new_id(update, slot))
        } else if slot < new + changed {
            (Action::Change, ubb.changed_id(update, slot - new))
        } else {
            (Action::Delete, ubb.deleted_id(update, slot - new - changed))
        };
        self.with_fields(
            table,
            Upd {
                id,
                action,
                update_id: update,
                field_update_ids: None,
                ca_action: None,
                rows_this_update: 0,
            },
        )
    }

    /// The rows of quarter `update` in file order.
    fn plan(&self, update: i32) -> Vec<PlannedRow> {
        let total = merged_rows(self.company_ubb, self.security_ubb, update);
        let mut rows = Vec::with_capacity(total as usize);
        let companies = self.company_ubb.rows_in_update(update);
        if update == 0 {
            rows.extend((0..companies).map(|index| PlannedRow {
                source: Source::Company,
                index,
            }));
        } else {
            let previous = update - 1;
            let securities = self.security_ubb.rows_in_update(previous);
            let reports = self.reports_in_update(previous);
            // The choice between a company and a security draws from the companies' table
            // stream, reseeded for each update.
            let mut rng =
                PdgfDefaultRandom::new(table_seed(PROJECT_SEED, schema_gen::FINWIRE_CMP.id));
            let seed = rng.next_long_skip(i64::from(update));
            rng.set_seed(seed);
            let (mut company, mut security) = (0, 0);
            for row in 0..total {
                let source = if row < reports {
                    Source::Financial
                } else if company < companies && security < securities {
                    let (left_companies, left_securities) =
                        (companies - company, securities - security);
                    let pick = (rng.next_double() * (left_companies + left_securities) as f64)
                        .floor() as i64;
                    if pick < left_companies {
                        Source::Company
                    } else {
                        Source::Security
                    }
                } else if company < companies {
                    Source::Company
                } else {
                    Source::Security
                };
                let index = match source {
                    Source::Financial => row,
                    Source::Company => {
                        company += 1;
                        company - 1
                    }
                    Source::Security => {
                        security += 1;
                        security - 1
                    }
                };
                rows.push(PlannedRow { source, index });
            }
        }
        rows
    }

    /// The state of the id a planned row of quarter `update` shows, in a file of `total` rows.
    fn state(&self, update: i32, row: &PlannedRow, total: i64) -> Result<Upd, String> {
        let mut upd = if update == 0 {
            self.with_fields(self.companies, self.historical_row(row.index))?
        } else {
            match row.source {
                Source::Financial => self.report(update - 1, row.index)?,
                Source::Company => {
                    self.row_of(self.companies, self.company_ubb, update, row.index)?
                }
                Source::Security => {
                    self.row_of(self.securities, self.security_ubb, update - 1, row.index)?
                }
            }
        };
        upd.rows_this_update = total;
        Ok(upd)
    }

    /// A row of an update 0: only new ids, and row and id are the same.
    fn historical_row(&self, id: i64) -> Upd {
        Upd {
            id,
            action: Action::New,
            update_id: 0,
            field_update_ids: None,
            ca_action: None,
            rows_this_update: 0,
        }
    }

    fn table(&self, source: Source) -> &PreparedTable {
        match source {
            Source::Company => self.companies,
            Source::Security => self.securities,
            Source::Financial => self.financials,
        }
    }
}

/// Writes one row the way `CSVRowOutput` does with padding on and no delimiter: every value
/// is padded on the right with spaces to its field's `size` (never cut), a null is all
/// spaces.
fn encode_fixed(values: &[Value], table: &PreparedTable, out: &mut Vec<u8>) {
    for (field, value) in values.iter().enumerate() {
        let before = out.len();
        value.write_to(out);
        let written =
            std::str::from_utf8(&out[before..]).map_or(out.len() - before, |t| t.chars().count());
        out.extend(std::iter::repeat_n(
            b' ',
            table.field_size(field).saturating_sub(written),
        ));
    }
    out.extend_from_slice(LINE_END);
}

/// Chunks per worker in a group of FINWIRE files generated together: enough tasks to keep
/// every worker busy, few enough that the files do not wait long in memory for the others.
const GROUP_CHUNKS_PER_WORKER: usize = 8;

/// Writes every `FINWIRE<year>Q<n>` file of Batch 1 and its audit file.
pub(super) fn write_finwire(
    world: &World,
    batch_dir: &dyn Fn(usize) -> Result<Dir, TpcdiError>,
    workers: Workers<'_>,
    written: &mut Vec<WrittenFile>,
) -> Result<(), TpcdiError> {
    let merge = Merge::new(world)?;
    let dir = batch_dir(1)?;
    let group_rows = workers.threads * GROUP_CHUNKS_PER_WORKER * ROWS_PER_CHUNK;
    let rows_of = |update: i32| merged_rows(merge.company_ubb, merge.security_ubb, update) as usize;
    let mut first = 0;
    while first <= merge.last_update() {
        let (mut end, mut rows) = (first + 1, rows_of(first));
        while end <= merge.last_update() && rows < group_rows {
            rows += rows_of(end);
            end += 1;
        }
        let plans: Vec<Vec<PlannedRow>> = (first..end).map(|update| merge.plan(update)).collect();
        let sizes: Vec<usize> = plans.iter().map(Vec::len).collect();
        let files = run_files(&sizes, workers, |file, range, bytes| {
            let (update, plan) = (first + file as i32, &plans[file]);
            let total = plan.len() as i64;
            let mut values = Vec::new();
            let mut counters = Counters::default();
            for index in range {
                let row = &plan[index];
                let table = merge.table(row.source);
                let upd = merge.state(update, row, total)?;
                table.update_row(world, &upd, index as i64, &mut values)?;
                let record = match &values[1] {
                    Value::Text(kind) => kind.chars().next(),
                    _ => None,
                };
                let slot = match record {
                    Some('S') => 1,
                    Some('C') => 2,
                    Some('F') => 3,
                    _ => 0,
                };
                counters.counts[slot] += 1;
                encode_fixed(&values, table, bytes);
            }
            Ok(counters)
        })?;
        for (update, (chunks, counters)) in (first as usize..).zip(files) {
            let name = format!("FINWIRE{}Q{}", FIRST_YEAR + update / 4, update % 4 + 1);
            written.push(super::write_file(&dir, 1, &name, chunks)?);
            let c = &counters.counts;
            let mut audit = format!("{AUDIT_HEADER}\r\n");
            for (set, attribute, value) in [
                ("DimSecurity", "FW_SEC", c[1]),
                ("DimSecurity", "FW_SEC_DUP", -1),
                ("DimCompany", "FW_CMP", c[2]),
                ("DimCompany", "FW_CMP_DUP", -1),
                ("Financial", "FW_FIN", c[3]),
                ("Financial", "FW_FIN_DUP", -1),
            ] {
                audit.push_str(&format!("{set},1,,{attribute},{value},\r\n"));
            }
            written.push(super::write_file(
                &dir,
                1,
                &format!("{name}_audit.csv"),
                vec![audit.into_bytes()],
            )?);
        }
        first = end;
    }
    Ok(())
}
