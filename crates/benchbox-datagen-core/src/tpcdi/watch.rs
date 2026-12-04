//! `WatchHistory`: which customer watches which security, and the file of each batch.
//!
//! A row is a watch (a new id, `ACTV`) or the end of one (a deleted id, `CNCL`). Every watch
//! id stands for a distinct (customer, security) pair: `WatchHistoryBlackBox` numbers the
//! pairs of a cross product of customers and securities that grows with each update, then
//! shuffles that numbering so no pair is used twice.

use super::generate::World;
use super::model::Props;
use super::rng::{PROJECT_SEED, PdgfDefaultRandom, table_seed};
use super::update::{Action, GrowingOffsetPermutation, Upd, UpdateBlackBox};
use super::{
    AUDIT_HEADER, Counters, Dir, TpcdiError, Workers, WrittenFile, encode, run_chunks, write_file,
};

/// PDGF's `GrowingCrossProductLong`: the pairs of `left` and `right` ids that exist after each
/// generation, numbered so that a generation's new pairs follow the earlier ones. Long
/// arithmetic wraps as Java's does, and the generation is found with doubles.
#[derive(Debug)]
struct CrossProduct {
    start_left: i64,
    start_right: i64,
    growth_left: i64,
    growth_right: i64,
    part_ad: f64,
    part_b: i64,
    part_c: i64,
    part_d: i64,
}

impl CrossProduct {
    fn new(
        start_left: i64,
        start_right: i64,
        growth_left: i64,
        growth_right: i64,
        generations: i64,
    ) -> Result<Self, String> {
        let overflows = |a: i64, b: i64| b == 0 || a >= i64::MAX / b;
        let left = start_left + growth_left * generations;
        let right = start_right + growth_right * generations;
        let this = Self {
            start_left,
            start_right,
            growth_left,
            growth_right,
            part_ad: 0.0,
            part_b: 0,
            part_c: 0,
            part_d: 0,
        };
        if overflows(left, right)
            || overflows(4 * growth_left * growth_right, this.total_size(generations))
        {
            return Err("the customer and security pairs overflow a long".to_owned());
        }
        let (a, b, big_a, big_b) = (start_left, start_right, growth_left, growth_right);
        let part_a = -big_a * b - a * big_b;
        let part_d = 2 * big_a * big_b;
        Ok(Self {
            part_ad: part_a as f64 / part_d as f64,
            part_b: a * a * big_b * big_b - 2 * a * big_a * b * big_b + big_a * big_a * b * b,
            part_c: 4 * big_a * big_b,
            part_d,
            ..this
        })
    }

    fn left_size(&self, generation: i64) -> i64 {
        self.start_left + self.growth_left * generation
    }

    fn right_size(&self, generation: i64) -> i64 {
        self.start_right + self.growth_right * generation
    }

    fn total_size(&self, generation: i64) -> i64 {
        self.left_size(generation)
            .wrapping_mul(self.right_size(generation))
    }

    fn generation(&self, id: i64) -> i64 {
        if id < self.start_left * self.start_right {
            return 0;
        }
        let root = ((self.part_b + self.part_c.wrapping_mul(id)) as f64).sqrt();
        (self.part_ad + root / self.part_d as f64 + 1.0).floor() as i64
    }

    /// `(left, right)` of pair `id`.
    fn pair(&self, id: i64) -> (i64, i64) {
        if id < self.start_left * self.start_right {
            return (id / self.start_right, id % self.start_right);
        }
        let generation = self.generation(id);
        let previous_size = self.total_size(generation - 1);
        let (left_previous, right_previous) = (
            self.left_size(generation - 1),
            self.right_size(generation - 1),
        );
        let right_current = right_previous + self.growth_right;
        let x = id.wrapping_sub(previous_size);
        let left_part = left_previous.wrapping_mul(self.growth_right);
        if x < left_part {
            (x % left_previous, x / left_previous + right_previous)
        } else {
            // `right` is taken from the id, not from the offset within the generation.
            (
                (x - left_part) / right_current + left_previous,
                id % right_current,
            )
        }
    }
}

/// The customer and security each watch id stands for.
#[derive(Debug)]
pub(super) struct WatchPairs {
    cross: CrossProduct,
    /// Per update, the shuffle of the pairs that no earlier update has used.
    unused: GrowingOffsetPermutation,
}

impl WatchPairs {
    pub(super) fn new(
        props: &Props,
        customers: &UpdateBlackBox,
        securities: &UpdateBlackBox,
        own: &UpdateBlackBox,
        own_table_id: i64,
    ) -> Result<Self, String> {
        let new_securities = securities.new_ids_count(1);
        let quarters_before_customers = (props.cm_begin_date as i64 - props.fw_begin_date as i64)
            / props.one_quarter_in_milliseconds as i64;
        let updates_before_customers = (quarters_before_customers - 2) as i32;
        let remaining = securities.last_update_id() - updates_before_customers;
        let max_updates = customers.last_update_id().max(securities.last_update_id());
        let spread = (f64::from(remaining) * new_securities as f64) / f64::from(max_updates);
        let make = || {
            CrossProduct::new(
                customers.new_ids_count(0),
                securities.max_id(updates_before_customers),
                customers.new_ids_count(1),
                spread as i64 as i32 as i64,
                i64::from(max_updates),
            )
        };
        let cross = make()?;
        let sizes: Vec<i64> = (0..=own.last_update_id())
            .map(|update| cross.total_size(i64::from(update)))
            .collect();
        let offsets: Vec<i64> = (0..=own.last_update_id())
            .map(|update| own.new_ids_count(update))
            .collect();
        // The black box builds the shuffle twice from one stream (its set-up code runs the
        // whole block again) and keeps the second.
        let mut rng = PdgfDefaultRandom::new(table_seed(PROJECT_SEED, own_table_id));
        let seed = rng.next_long();
        rng.set_seed(seed);
        GrowingOffsetPermutation::new(sizes.clone(), offsets.clone(), &mut rng)?;
        let unused = GrowingOffsetPermutation::new(sizes, offsets, &mut rng)?;
        Ok(Self { cross, unused })
    }

    /// The (customer, security) of watch `id`, which `action` of `update` touches.
    pub(super) fn pair(
        &self,
        own: &UpdateBlackBox,
        id: i64,
        update: i32,
        action: Action,
    ) -> Result<(i64, i64), String> {
        let created = if action == Action::New {
            update
        } else {
            own.new_in_update(id)?
        };
        let index = if created > 0 {
            id - own.max_id(created - 1) - 1
        } else {
            id
        };
        let number = self.unused.permutation(index, created);
        Ok(self.cross.pair(number))
    }
}

/// `WatchHistory.txt` of every batch and its audit file. Updates are days; all but the last
/// `NUMBER_OF_INCREMENTAL_BATCHES` are the historical load, which leaves out the two
/// change-data-capture columns.
pub(super) fn write_watch_history(
    world: &World,
    props: &Props,
    batch_dir: &dyn Fn(usize) -> Result<Dir, TpcdiError>,
    workers: Workers<'_>,
    written: &mut Vec<WrittenFile>,
) -> Result<(), TpcdiError> {
    let table = world
        .table("WatchHistory")
        .ok_or("WatchHistory was not prepared")?;
    let ubb = table
        .update_blackbox()
        .ok_or("WatchHistory has no updates")?;
    let batches = props.number_of_incremental_batches as i32;
    let last = ubb.last_update_id();
    let historical_threshold = last - batches;
    let historical = props.wh_hist_updates_last_id as i32 + 1;
    let fields = table.field_count();
    let action_field = table
        .field_index("w_action")
        .ok_or("WatchHistory has no w_action")?;
    for batch in 1..=batches + 1 {
        let updates: Vec<i32> = (0..=last)
            .filter(|&u| {
                (if u > historical_threshold {
                    u - historical_threshold + 1
                } else {
                    1
                }) == batch
            })
            .collect();
        let mut plan: Vec<(i32, i64, Action, i64)> = Vec::new();
        for &update in &updates {
            let rows = ubb.rows_in_update(update);
            let (new, changed) = (ubb.new_ids_count(update), ubb.changed_ids_count(update));
            let mut next_new = 0;
            for row in 0..rows {
                plan.push(if update == 0 {
                    (update, row, Action::New, row)
                } else {
                    let slot = ubb.line_slot(update, row);
                    if slot < new {
                        next_new += 1;
                        (update, row, Action::New, ubb.new_id(update, next_new - 1))
                    } else if slot < new + changed {
                        (
                            update,
                            row,
                            Action::Change,
                            ubb.changed_id(update, slot - new),
                        )
                    } else {
                        (
                            update,
                            row,
                            Action::Delete,
                            ubb.deleted_id(update, slot - new - changed),
                        )
                    }
                });
            }
        }
        let (chunks, counters) = run_chunks(plan.len(), workers, |range, bytes| {
            let mut values = Vec::with_capacity(fields);
            let mut counters = Counters::default();
            for &(update, row, action, id) in &plan[range] {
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
                counters.counts[0] += i64::from(
                    matches!(&values[action_field], super::generate::Value::Text(t) if t.starts_with('A')),
                );
                let skip = if update < historical { CDC_FIELDS } else { 0 };
                encode(&values[skip..], b'|', bytes);
            }
            Ok(counters)
        })?;
        let dir = batch_dir(batch as usize)?;
        written.push(write_file(
            &dir,
            batch as usize,
            "WatchHistory.txt",
            chunks,
        )?);
        let audit = format!(
            "{AUDIT_HEADER}\r\nFactWatches,{batch},,WH_ACTIVE,{},\r\nFactWatches,{batch},,WH_RECORDS,{},\r\n",
            counters.counts[0],
            plan.len()
        );
        written.push(write_file(
            &dir,
            batch as usize,
            "WatchHistory_audit.csv",
            vec![audit.into_bytes()],
        )?);
    }
    Ok(())
}

/// `cdc_flag` and `cdc_dsn`, which the historical load does not write.
const CDC_FIELDS: usize = 2;

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn every_pair_of_the_grown_product_is_numbered_once() {
        let product = CrossProduct::new(3, 4, 5, 10, 13).unwrap();
        let size = product.total_size(13);
        let pairs: HashSet<_> = (0..size).map(|id| product.pair(id)).collect();
        assert_eq!(pairs.len() as i64, size);
        assert!(pairs.iter().all(|&(left, right)| {
            left < product.left_size(13) && right < product.right_size(13)
        }));
    }

    #[test]
    fn a_product_that_overflows_is_refused() {
        assert!(CrossProduct::new(i64::MAX / 4, i64::MAX / 4, 1, 1, 1).is_err());
    }
}
