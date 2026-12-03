//! `DailyMarket` and its link to the securities of `FINWIRE-sec`.
//!
//! Market data and trades are daily, securities come in quarterly updates, so both tables
//! map each day to the securities update that covers it. `DailyMarket` has a row for every
//! security that exists on a day and stays through the next quarter's deletions.

use std::path::PathBuf;

use super::generate::World;
use super::java::{MILLIS_PER_DAY, add_months};
use super::model::Props;
use super::update::{Action, Upd, UpdateBlackBox};
use super::{AUDIT_HEADER, Counters, TpcdiError, WrittenFile, encode, run_chunks, write_file};

/// For each day `0..=last_day` after `first_day`, the update of `FINWIRE-sec` that covers it
/// (`calcFinwireSecFinUpdateIDForDMUpdateID`, which `Trade-FinWireSecMapping` shares).
/// Securities updates start one quarter after the companies', so the first covers the
/// quarter that begins at `sec_begin` plus three months.
pub(super) fn securities_updates(sec_begin: i64, first_day: i64, last_day: i32) -> Vec<i32> {
    let mut quarter_end = add_months(sec_begin, 3);
    let mut update = 0;
    let mut result = Vec::with_capacity(last_day as usize + 1);
    for day in 0..=i64::from(last_day) {
        let date = first_day + day * MILLIS_PER_DAY;
        while quarter_end < date {
            update += 1;
            quarter_end = add_months(quarter_end, 3);
        }
        // A quarter that ends after the day belongs to the update before it.
        result.push(if quarter_end > date {
            update - 1
        } else {
            update
        });
    }
    result
}

/// The rows of each update of `DailyMarket` (`DailyMarketBlackBox.calcRowsInUpdate`): the
/// securities that exist in its securities update, less those the next update deletes.
pub(super) fn daily_market_rows(
    securities: &UpdateBlackBox,
    updates: &[i32],
) -> Result<Vec<i64>, String> {
    updates
        .iter()
        .map(|&update| {
            if update < 0 || update >= securities.last_update_id() {
                return Err(format!("securities update {update} is out of range"));
            }
            Ok(securities.existing_count(update) - securities.deleted_ids_count(update + 1))
        })
        .collect()
}

/// Writes `DailyMarket.txt` of every batch and its audit file. Updates are days: all but the
/// last `NUMBER_OF_INCREMENTAL_BATCHES` go to Batch 1, and the historical days leave out the
/// two change-data-capture columns.
pub(super) fn write_daily_market(
    world: &World,
    props: &Props,
    batch_dir: &dyn Fn(usize) -> Result<PathBuf, TpcdiError>,
    threads: usize,
    written: &mut Vec<WrittenFile>,
) -> Result<(), TpcdiError> {
    let table = world
        .table("DailyMarket")
        .ok_or("DailyMarket was not prepared")?;
    let ubb = table
        .update_blackbox()
        .ok_or("DailyMarket has no updates")?;
    let historical = props.dm_updates_count_hist as i32;
    let batches = props.number_of_incremental_batches as i32;
    let last = ubb.last_update_id();
    let batch_of = |update: i32| (update - (last - batches - 1)).max(1);
    let fields = table.field_count();
    for batch in 1..=batches + 1 {
        let days: Vec<i32> = (0..=last).filter(|&u| batch_of(u) == batch).collect();
        let rows: Vec<(i32, i64)> = days
            .iter()
            .flat_map(|&u| (0..ubb.rows_in_update(u)).map(move |row| (u, row)))
            .collect();
        let (chunks, _) = run_chunks(rows.len(), threads, |range, bytes| {
            let mut values = Vec::with_capacity(fields);
            for &(update, row) in &rows[range] {
                let upd = Upd {
                    id: ubb.new_id(update, row),
                    action: Action::New,
                    update_id: update,
                    field_update_ids: Some(vec![update; fields]),
                    ca_action: None,
                    rows_this_update: ubb.rows_in_update(update),
                };
                table.update_row(world, &upd, row, &mut values)?;
                let skip = if update < historical { CDC_FIELDS } else { 0 };
                encode(&values[skip..], b'|', bytes);
            }
            Ok(Counters::default())
        })?;
        let dir = batch_dir(batch as usize)?;
        written.push(write_file(
            &dir,
            batch as usize,
            "DailyMarket.txt",
            &chunks,
        )?);
        let audit = format!(
            "{AUDIT_HEADER}\r\nFactMarketHistory,{batch},,DM_RECORDS,{},\r\n",
            rows.len()
        );
        written.push(write_file(
            &dir,
            batch as usize,
            "DailyMarket_audit.csv",
            &[audit.into_bytes()],
        )?);
    }
    Ok(())
}

/// `cdc_flag` and `cdc_dsn`, which the historical load does not write.
const CDC_FIELDS: usize = 2;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tpcdi::java::days_from_civil;

    fn day(year: i64, month: i64, day: i64) -> i64 {
        days_from_civil(year, month, day) * MILLIS_PER_DAY
    }

    #[test]
    fn a_day_belongs_to_the_update_whose_quarter_end_it_has_not_passed() {
        // Securities updates start with the quarter ending 1967-07-01.
        let begin = day(1967, 4, 1);
        let updates = securities_updates(begin, day(1967, 6, 29), 5);
        // 29 and 30 June are before that quarter end: update 0 would be the previous one.
        assert_eq!(updates, vec![-1, -1, 0, 0, 0, 0]);
    }

    #[test]
    fn updates_never_go_backwards_over_a_long_stretch() {
        let updates = securities_updates(day(1967, 4, 1), day(2015, 7, 6), 733);
        assert!(updates.windows(2).all(|w| w[0] <= w[1] && w[1] - w[0] <= 1));
        assert_eq!(updates[0], 192);
    }
}
