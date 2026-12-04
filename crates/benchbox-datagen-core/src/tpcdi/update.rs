//! PDGF's update engine for tables of type `update`: which ids exist, are new, change or
//! disappear in each update, and which update last changed each field of a row.
//!
//! A table has a historical part (update 0, `hist_rows` ids) and then `last_update_id`
//! updates of `min_new_rows` rows each, split into new, changed and deleted ids. New ids are
//! consecutive; which *existing* ids change or are deleted is decided by a chain of
//! permutations (one per update, see [`GrowingOffsetPermutation`]). Everything is a pure
//! function of the table seed, so any row's history can be recomputed on its own.

use std::sync::OnceLock;

use super::permutation::Permutation;
use super::rng::{PdgfDefaultRandom, field_seed, hash, row_seed, update_seed};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Action {
    New,
    Change,
    Delete,
}

/// What a TPC-DI customer or account update does, which is finer than [`Action`]: the
/// action label of `CustMgmtUpdateActionTypeGenerator` follows it (PDGF's
/// `CustomerAccountBlackBox.CaACTION`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CaAction {
    New,
    UpdCust,
    Inact,
    AddAcct,
    UpdAcct,
    CloseAcct,
}

impl CaAction {
    /// The position of this action's label in a `CustMgmtAction` label list.
    pub(super) fn label_index(self) -> usize {
        match self {
            Self::New => 0,
            Self::UpdCust => 1,
            Self::Inact => 2,
            Self::AddAcct => 3,
            Self::UpdAcct => 4,
            Self::CloseAcct => 5,
        }
    }

    /// The action of an account row for the action of its update.
    pub(super) fn of_account(action: Action) -> Self {
        match action {
            Action::New => Self::AddAcct,
            Action::Change => Self::UpdAcct,
            Action::Delete => Self::CloseAcct,
        }
    }
}

/// The last action that touched an id as of some update, and the update it happened in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LastAction {
    pub(super) action: Action,
    pub(super) update_id: i32,
}

/// One id's state as of an update: what it last did and when; `field_update_ids` holds, per
/// field, the update whose seed produced the field's current value (once computed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Upd {
    pub(super) id: i64,
    pub(super) action: Action,
    pub(super) update_id: i32,
    pub(super) field_update_ids: Option<Vec<i32>>,
    /// Set for the updates of `Account` and of `CustomerMgmt` rows.
    pub(super) ca_action: Option<CaAction>,
    /// Rows the scheduler writes in this update; spread generators divide the update's time
    /// range among them. Zero when the update is not scheduled as a whole.
    pub(super) rows_this_update: i64,
}

/// A chain of permutations in which each generation removes the ids it deletes from the
/// ones the next generation permutes (PDGF's `GrowingOffsetPermutation`).
#[derive(Debug)]
pub(super) struct GrowingOffsetPermutation {
    perms: Vec<Permutation>,
    /// Size of each generation's permutation.
    perm_max: Vec<i64>,
    /// Ids deleted going into the next generation.
    offsets: Vec<i64>,
    /// Running sum of `offsets` before each generation.
    offset_sums: Vec<i64>,
    /// Highest id plus one present at each generation.
    totals: Vec<i64>,
}

/// Where an id sits in the chain: the generation it resolves to, the position it has
/// there, and which offset list (0 = deleted, 1 = changed, -1 = neither) it fell in.
pub(super) struct Inverse {
    pub(super) generation: i32,
    pub(super) offset_array: i32,
}

/// What [`GrowingOffsetPermutation::walk`] saw of one id from the generation it was created
/// in: the generation that deleted it (the walk stops there) and the ones that changed it.
#[derive(Debug)]
pub(super) struct Walk {
    start: usize,
    deleted: Option<usize>,
    changed: Vec<usize>,
}

impl Walk {
    /// The result of `getInversePermutationOffsets` for `generation`, which must not be
    /// beyond the generation the walk went through.
    fn at(&self, generation: i32) -> Inverse {
        let limit = (generation.max(0) as usize).max(self.start);
        if let Some(deleted) = self.deleted
            && deleted <= limit
        {
            return Inverse {
                generation: deleted as i32,
                offset_array: 0,
            };
        }
        match self.changed.partition_point(|&g| g <= limit) {
            0 => Inverse {
                generation: self.start as i32,
                offset_array: -1,
            },
            n => Inverse {
                generation: self.changed[n - 1] as i32,
                offset_array: 1,
            },
        }
    }
}

/// The history of one id, walked back from the generation `through` at most once: every
/// `getLastAction` of the walks back through its updates is answered from that one pass.
struct History<'a> {
    black_box: &'a UpdateBlackBox,
    id: i64,
    through: i32,
    new_in: Option<i32>,
    walk: Option<Walk>,
}

impl GrowingOffsetPermutation {
    pub(super) fn new(
        totals: Vec<i64>,
        offsets: Vec<i64>,
        rng: &mut PdgfDefaultRandom,
    ) -> Result<Self, String> {
        let mut perms = Vec::with_capacity(totals.len());
        let mut perm_max = Vec::with_capacity(totals.len());
        let mut offset_sums = vec![0i64; totals.len()];
        perms.push(Permutation::new(totals[0], rng)?);
        perm_max.push(totals[0]);
        for i in 1..totals.len() {
            offset_sums[i] = offset_sums[i - 1] + offsets[i - 1];
            let size = totals[i] - offset_sums[i];
            if size < 0 {
                return Err(format!("generation {i} deletes more ids than exist"));
            }
            perms.push(Permutation::new(size, rng)?);
            perm_max.push(size);
        }
        Ok(Self {
            perms,
            perm_max,
            offsets,
            offset_sums,
            totals,
        })
    }

    /// `getPermutation(x, generation)`: the id at position `x` among those still existing
    /// at `generation`; the first `offset` positions of a generation are the ones deleted
    /// by the next update.
    pub(super) fn permutation(&self, x: i64, generation: i32) -> i64 {
        let mut g_ = generation as usize;
        let mut value = x;
        loop {
            value = self.perms[g_].permutation(value);
            if g_ == 0 {
                return value;
            }
            g_ -= 1;
            value += self.offsets[g_];
            if value >= self.perm_max[g_] {
                return value + self.offset_sums[g_];
            }
        }
    }

    /// Ids deleted going into the generation after `generation`.
    pub(super) fn offset(&self, generation: i32) -> i64 {
        self.offsets[generation as usize]
    }

    pub(super) fn size(&self, generation: i32) -> i64 {
        self.perm_max[generation as usize]
    }

    /// The generation `x` is created in: the number of leading generations whose highest id
    /// is at most `x` (totals never decrease).
    fn start_generation(&self, x: i64) -> usize {
        self.totals[..self.totals.len() - 1].partition_point(|&total| total <= x)
    }

    /// `getInversePermutationOffsets` with one extra offset list (the changed ids), walked
    /// once through `generation` so that [`Walk::at`] answers for every earlier generation.
    pub(super) fn walk(&self, x: i64, generation: i32, changed: &[i64]) -> Walk {
        let start = self.start_generation(x);
        let mut g_ = start;
        let mut result = x - self.offset_sums[g_];
        let mut walk = Walk {
            start,
            deleted: None,
            changed: Vec::new(),
        };
        loop {
            let delete_offset = self.offsets[g_];
            result = self.perms[g_].inverse(result);
            if result < delete_offset {
                walk.deleted = Some(g_);
                return walk;
            }
            if result - delete_offset < changed[g_] {
                walk.changed.push(g_);
            }
            if g_ as i32 >= generation {
                return walk;
            }
            result -= delete_offset;
            g_ += 1;
        }
    }

    /// `isInAnyGenerationOffset`: whether `x` was deleted by update `generation + 1` or an
    /// earlier one.
    pub(super) fn is_deleted_through(&self, x: i64, generation: i32) -> bool {
        let mut g_ = self.start_generation(x);
        let mut result = x - self.offset_sums[g_];
        while g_ as i32 <= generation {
            result = self.perms[g_].inverse(result);
            if result < self.offsets[g_] {
                return true;
            }
            if g_ as i32 >= generation {
                break;
            }
            result -= self.offsets[g_];
            g_ += 1;
        }
        false
    }
}

/// The per-table state of PDGF's `UpdateBlackBox`.
#[derive(Debug)]
pub(super) struct UpdateBlackBox {
    hist_rows: i64,
    min_new_rows: i64,
    new_per_update: i64,
    deleted_per_update: i64,
    changed_per_update: i64,
    last_update_id: i32,
    field_seeds: Vec<i64>,
    field_update_pcts: Vec<f64>,
    perm: GrowingOffsetPermutation,
    changed_offsets: Vec<i64>,
    all_new: bool,
    /// Per update, the permutation that shuffles new, changed and deleted rows into the
    /// order of the update's file.
    update_lines: Vec<Permutation>,
    /// Tables with their own black box (`DailyMarketBlackBox`) say how many rows each update
    /// has; the row counts and the running totals the generators read come from here.
    custom_rows: Option<CustomRows>,
    /// For tables other tables look rows up in: the walk of every id, made when first asked
    /// for, so that the many lookups of one id share it (see [`Self::cache_walks`]).
    walks: Option<Box<[OnceLock<Walk>]>>,
}

/// Per update, the rows of an all-new table and the rows through that update.
#[derive(Debug)]
struct CustomRows {
    rows: Vec<i64>,
    through: Vec<i64>,
}

/// What `UpdateBlackBox.initialize` reads from the table definition.
pub(super) struct UpdateParams {
    pub(super) hist_rows: i64,
    pub(super) min_update_size: i64,
    pub(super) new_percentage: f64,
    pub(super) change_percentage: f64,
    pub(super) delete_percentage: f64,
    pub(super) last_update_id: i32,
    pub(super) table_seed: i64,
    pub(super) field_update_percentages: Vec<f64>,
}

impl UpdateBlackBox {
    pub(super) fn new(p: UpdateParams) -> Result<Self, String> {
        if p.last_update_id <= 0 {
            return Err("an update table needs updateLastID > 0".to_owned());
        }
        let min = p.min_update_size;
        if min < 3 && p.new_percentage != 100.0 {
            return Err(format!(
                "minUpdateSize {min} is below 3 for a table that is not all new"
            ));
        }
        let share = |pct: f64| (min as f64 * pct / 100.0).floor() as i64;
        let mut new = share(p.new_percentage);
        let mut deleted = share(p.delete_percentage);
        let mut changed = share(p.change_percentage);
        if changed == 0 && p.change_percentage != 0.0 && new > 1 {
            changed = 1;
            new -= 1;
        }
        if deleted == 0 && p.delete_percentage != 0.0 && new > 1 {
            deleted = 1;
            new -= 1;
        }
        if min != changed + deleted + new {
            new = min - (changed + deleted);
        }
        if new < 0 || p.hist_rows <= 0 || p.hist_rows < deleted {
            return Err(format!(
                "update sizes are inconsistent (new {new}, deleted {deleted})"
            ));
        }
        let updates = p.last_update_id as usize + 1;
        let max_id = |u: usize| p.hist_rows - 1 + new * u as i64;
        let totals: Vec<i64> = (0..updates).map(|u| max_id(u) + 1).collect();
        // Entry `i` is the count in update `i + 1`; the last entry repeats the one before it
        // for both lists (PDGF fills it that way, changed ids included).
        let mut offsets = vec![deleted; updates];
        let mut changed_offsets = vec![changed; updates];
        offsets[updates - 1] = offsets[updates - 2];
        changed_offsets[updates - 1] = offsets[updates - 2];
        let mut rng = PdgfDefaultRandom::new(p.table_seed);
        let perm = GrowingOffsetPermutation::new(totals, offsets, &mut rng)?;
        let mut update_lines = Vec::with_capacity(updates);
        for update in 0..updates {
            let rows = if update == 0 { p.hist_rows } else { min };
            let seed = 2i64.wrapping_add(hash(update as i64 + p.table_seed));
            update_lines.push(Permutation::new(rows, &mut PdgfDefaultRandom::new(seed))?);
        }
        let field_seeds = (0..p.field_update_percentages.len())
            .map(|f| field_seed(p.table_seed, f as i64))
            .collect();
        Ok(Self {
            hist_rows: p.hist_rows,
            min_new_rows: min,
            new_per_update: new,
            deleted_per_update: deleted,
            changed_per_update: changed,
            last_update_id: p.last_update_id,
            field_seeds,
            field_update_pcts: p.field_update_percentages,
            perm,
            changed_offsets,
            all_new: deleted == 0 && changed == 0,
            update_lines,
            custom_rows: None,
            walks: None,
        })
    }

    /// An all-new table whose updates have the given numbers of rows (`DailyMarketBlackBox`).
    /// Its largest id and row of an update are both the running total of rows through that
    /// update, which is one past the true last row, so every later update's ids start one
    /// further on.
    pub(super) fn with_rows(mut self, rows: Vec<i64>) -> Result<Self, String> {
        if !self.all_new || rows.len() != self.last_update_id as usize + 1 {
            return Err("custom rows need an all-new table with a count per update".to_owned());
        }
        let mut through = Vec::with_capacity(rows.len());
        let mut total = 0;
        for &count in &rows {
            total += count;
            through.push(total);
        }
        self.custom_rows = Some(CustomRows { rows, through });
        Ok(self)
    }

    /// The most steps (ids times generations) of walks a table keeps; larger tables would
    /// cost more to walk in full than their lookups save.
    const WALK_CACHE_STEPS: i64 = 1 << 28;

    /// Keeps the walk of each id once it is made, for a table whose rows are looked up by
    /// many referencing rows (as the securities are by every daily market row). A lookup then
    /// finds an id's history in one search instead of one permutation step per update.
    pub(super) fn cache_walks(&mut self) {
        let ids = self.perm.totals.last().copied().unwrap_or(0);
        if !self.all_new
            && ids.saturating_mul(i64::from(self.last_update_id) + 1) <= Self::WALK_CACHE_STEPS
        {
            self.walks = Some((0..ids).map(|_| OnceLock::new()).collect());
        }
    }

    /// The cached walk of `id` through the last update, if the table keeps them.
    fn cached_walk(&self, id: i64) -> Option<&Walk> {
        let slot = self.walks.as_ref()?.get(usize::try_from(id).ok()?)?;
        Some(slot.get_or_init(|| {
            self.perm
                .walk(id, self.last_update_id, &self.changed_offsets)
        }))
    }

    pub(super) fn last_update_id(&self) -> i32 {
        self.last_update_id
    }

    pub(super) fn changed_ids_count(&self, update: i32) -> i64 {
        if update == 0 {
            0
        } else {
            self.changed_per_update
        }
    }

    pub(super) fn deleted_ids_count(&self, update: i32) -> i64 {
        if update == 0 {
            0
        } else {
            self.deleted_per_update
        }
    }

    /// `getChangedID`: the `index`th id changed by `update`.
    pub(super) fn changed_id(&self, update: i32, index: i64) -> i64 {
        self.perm
            .permutation(index + self.perm_offset(update - 1), update - 1)
    }

    /// `getDeletedID`: the `index`th id deleted by `update`.
    pub(super) fn deleted_id(&self, update: i32, index: i64) -> i64 {
        self.perm.permutation(index, update - 1)
    }

    /// The deletions of an update are the first positions of the previous generation.
    fn perm_offset(&self, generation: i32) -> i64 {
        self.perm.offset(generation)
    }

    /// `getInternalPermutation`.
    pub(super) fn internal_permutation(&self) -> &GrowingOffsetPermutation {
        &self.perm
    }

    /// The row of `update`'s file that the new, changed or deleted slot at `position` fills
    /// (`updateLinesPermutation`): the slots are new ids in order, then changed ids, then
    /// deleted ids.
    pub(super) fn line_slot(&self, update: i32, row: i64) -> i64 {
        self.update_lines[update as usize].permutation(row)
    }

    /// The new or deleted id a row of an update is in `TradeSourceUpdateBlackBox`, which
    /// alternates the two (new, deleted, new, ...) for as long as both last and then runs
    /// on with the rest. Update 0 is all new ids.
    pub(super) fn alternating_row(&self, update: i32, row: i64) -> (Action, i64) {
        if update == 0 {
            return (Action::New, self.new_id(0, row));
        }
        let deleted = self.deleted_ids_count(update);
        if row < deleted * 2 {
            if row % 2 == 0 {
                (Action::New, self.new_id(update, row / 2))
            } else {
                (Action::Delete, self.deleted_id(update, (row - 1) / 2))
            }
        } else {
            (Action::New, self.new_id(update, row - deleted))
        }
    }

    /// `TradeSourceRowIDMappingProvider.getRowID` for the insert of `id`: its row in the
    /// update that created it, then counted from the first row of the table.
    pub(super) fn alternating_insert_row(&self, id: i64) -> Result<i64, String> {
        let update = self.new_in_update(id)?;
        if update == 0 {
            return Ok(id);
        }
        let index = id - (self.max_id(update - 1) + 1);
        let deleted = self.deleted_ids_count(update);
        let row = if index * 2 < deleted * 2 {
            index * 2
        } else {
            deleted + index
        };
        Ok(self.max_row_id(update - 1) + 1 + row)
    }

    /// `DefaultRowIDProvider.getRowID` for a table whose updates are all new ids: the row
    /// an id occupies in its update.
    pub(super) fn row_in_update(&self, id: i64, update: i32) -> Result<i64, String> {
        if update == 0 {
            return Ok(id);
        }
        if !self.all_new {
            return Err("row ids are only derived for tables whose updates are all new".to_owned());
        }
        Ok(id - self.max_id(update - 1) - 1)
    }

    pub(super) fn rows_in_update(&self, update: i32) -> i64 {
        if let Some(custom) = &self.custom_rows {
            return custom.rows[update as usize];
        }
        if update == 0 {
            self.hist_rows
        } else {
            self.min_new_rows
        }
    }

    pub(super) fn max_id(&self, update: i32) -> i64 {
        if let Some(custom) = &self.custom_rows {
            return custom.through[update as usize];
        }
        self.hist_rows - 1 + self.new_per_update * i64::from(update)
    }

    /// `getMaxRowID`: the last row of the table's output through `update`.
    pub(super) fn max_row_id(&self, update: i32) -> i64 {
        if let Some(custom) = &self.custom_rows {
            return custom.through[update as usize];
        }
        self.hist_rows - 1 + self.min_new_rows * i64::from(update)
    }

    pub(super) fn new_ids_count(&self, update: i32) -> i64 {
        if let Some(custom) = &self.custom_rows {
            return custom.rows[update as usize];
        }
        if update == 0 {
            self.hist_rows
        } else {
            self.new_per_update
        }
    }

    pub(super) fn new_id(&self, update: i32, index: i64) -> i64 {
        if update > 0 {
            index + self.max_id(update - 1) + 1
        } else {
            index
        }
    }

    /// The update in which `id` was created.
    pub(super) fn new_in_update(&self, id: i64) -> Result<i32, String> {
        if id < 0 {
            return Err(format!("negative id {id}"));
        }
        if id < self.hist_rows {
            return Ok(0);
        }
        let update = 1 + ((id - self.hist_rows) / self.new_per_update) as i32;
        if update > self.last_update_id {
            return Err(format!("id {id} is beyond the last update"));
        }
        Ok(update)
    }

    pub(super) fn existing_count(&self, update: i32) -> i64 {
        self.perm.size(update)
    }

    pub(super) fn existing_id(&self, index: i64, update: i32) -> i64 {
        self.perm.permutation(index, update)
    }

    /// `getRandomExistingID` without a distribution: one `nextDouble` scaled to the ids
    /// still existing. Update 0 scales by the historical size and maps through the identity.
    pub(super) fn random_existing_id(&self, rng: &mut PdgfDefaultRandom, update: i32) -> i64 {
        if update == 0 {
            return (rng.next_double() * self.hist_rows as f64) as i64;
        }
        let count = self.existing_count(update);
        let index = (rng.next_double() * count as f64) as i64;
        self.existing_id(index, update)
    }

    /// Whether `id` is deleted by update `update + 1` or earlier. A historical dump already
    /// leaves out the ids the next update deletes.
    pub(super) fn is_already_deleted(&self, id: i64, update: i32) -> bool {
        self.perm.is_deleted_through(id, update)
    }

    /// `getLastAction(id, update)`.
    pub(super) fn last_action(&self, id: i64, update: i32) -> Result<LastAction, String> {
        self.history(id, update - 1).last_action(update)
    }

    /// The history of `id` for queries of [`History::last_action`] whose updates are at most
    /// `through + 1`.
    fn history(&self, id: i64, through: i32) -> History<'_> {
        History {
            black_box: self,
            id,
            through,
            new_in: None,
            walk: None,
        }
    }

    /// `getUpdate(id, update)`: the state of `id` as of `update`.
    pub(super) fn update_of(&self, id: i64, update: i32) -> Result<Upd, String> {
        let at = self.last_action(id, update)?;
        Ok(Upd {
            id,
            action: at.action,
            update_id: at.update_id,
            field_update_ids: None,
            ca_action: None,
            rows_this_update: 0,
        })
    }

    /// The random stream PDGF uses to decide whether a field changed in an update.
    fn field_rng(&self, id: i64, update: i32, field: usize) -> PdgfDefaultRandom {
        let seed = 4i64.wrapping_add(row_seed(
            update_seed(self.field_seeds[field], i64::from(update)),
            id,
        ));
        PdgfDefaultRandom::new(seed)
    }

    /// PDGF's test for a partially-updated field. It reads "changed when the percentage is
    /// at most a uniform draw scaled to 100", so a percentage of 20 means a field changes
    /// in about 80% of the updates that touch its row.
    fn field_changed(&self, id: i64, update: i32, field: usize) -> bool {
        self.field_update_pcts[field] <= self.field_rng(id, update, field).next_double() * 100.0
    }

    /// `getUpdateIDofLastFieldChange`: the update whose seed generated `field`'s value.
    pub(super) fn field_update_id(&self, upd: &Upd, field: usize) -> Result<i32, String> {
        self.last_field_change(upd.action, upd.id, upd.update_id, field)
    }

    fn last_field_change(
        &self,
        action: Action,
        id: i64,
        update: i32,
        field: usize,
    ) -> Result<i32, String> {
        let mut history = self.history(id, update - 2);
        let (mut action, mut update) = (action, update);
        loop {
            if update == 0 {
                return Ok(0);
            }
            match action {
                Action::New => return Ok(update),
                Action::Delete => {
                    let at = history.last_action(update - 1)?;
                    (action, update) = (at.action, at.update_id);
                }
                Action::Change => {
                    let pct = self.field_update_pcts[field];
                    if pct == 100.0 {
                        return Ok(update);
                    }
                    if pct == 0.0 {
                        return self.new_in_update(id);
                    }
                    if self.field_changed(id, update, field) {
                        return Ok(update);
                    }
                    let at = history.last_action(update - 1)?;
                    (action, update) = (at.action, at.update_id);
                }
            }
        }
    }

    /// `getFieldUpdateIDs`: `field_update_id` for every field at once, sharing the walk back
    /// through the row's history.
    pub(super) fn field_update_ids(&self, upd: &Upd) -> Result<Vec<i32>, String> {
        let fields = self.field_update_pcts.len();
        let mut result = vec![0; fields];
        let mut history = self.history(upd.id, upd.update_id - 2);
        let (mut action, mut update) = (upd.action, upd.update_id);
        if action == Action::Delete {
            let at = history.last_action(update - 1)?;
            (action, update) = (at.action, at.update_id);
        }
        if action == Action::New {
            result.fill(update);
            return Ok(result);
        }
        let mut done = vec![false; fields];
        let mut remaining = fields;
        for f in 0..fields {
            let pct = self.field_update_pcts[f];
            let set = if pct == 100.0 {
                Some(update)
            } else if pct == 0.0 {
                Some(self.new_in_update(upd.id)?)
            } else if self.field_changed(upd.id, update, f) {
                Some(update)
            } else {
                None
            };
            if let Some(value) = set {
                result[f] = value;
                done[f] = true;
                remaining -= 1;
            }
        }
        while remaining > 0 {
            let at = history.last_action(update - 1)?;
            update = at.update_id;
            match at.action {
                Action::New => {
                    for f in 0..fields {
                        if !done[f] {
                            result[f] = update;
                        }
                    }
                    remaining = 0;
                }
                Action::Change => {
                    for f in 0..fields {
                        if !done[f] && self.field_changed(upd.id, update, f) {
                            result[f] = update;
                            done[f] = true;
                            remaining -= 1;
                        }
                    }
                }
                Action::Delete => {}
            }
        }
        Ok(result)
    }
}

impl History<'_> {
    /// `getLastAction(id, update)` for an update at most `through + 1`.
    fn last_action(&mut self, update: i32) -> Result<LastAction, String> {
        let black_box = self.black_box;
        let new_in = match self.new_in {
            Some(new_in) => new_in,
            None => *self.new_in.insert(black_box.new_in_update(self.id)?),
        };
        if black_box.all_new || update == new_in {
            return Ok(LastAction {
                action: Action::New,
                update_id: new_in,
            });
        }
        let (id, through) = (self.id, self.through);
        let walk = match black_box.cached_walk(id) {
            Some(walk) => walk,
            None => self.walk.get_or_insert_with(|| {
                black_box.perm.walk(id, through, &black_box.changed_offsets)
            }),
        };
        let found = walk.at(update - 1);
        Ok(match found.offset_array {
            -1 => LastAction {
                action: Action::New,
                update_id: found.generation,
            },
            0 => LastAction {
                action: Action::Delete,
                update_id: found.generation + 1,
            },
            _ => LastAction {
                action: Action::Change,
                update_id: found.generation + 1,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bb(hist: i64, min: i64, last: i32) -> UpdateBlackBox {
        UpdateBlackBox::new(UpdateParams {
            hist_rows: hist,
            min_update_size: min,
            new_percentage: 30.0,
            change_percentage: 40.0,
            delete_percentage: 30.0,
            last_update_id: last,
            table_seed: 42,
            field_update_percentages: vec![0.0, 100.0, 50.0],
        })
        .unwrap()
    }

    /// A table with the given new, changed and deleted percentages.
    fn table(
        hist: i64,
        min: i64,
        last: i32,
        (new, changed, deleted): (f64, f64, f64),
    ) -> UpdateBlackBox {
        UpdateBlackBox::new(UpdateParams {
            hist_rows: hist,
            min_update_size: min,
            new_percentage: new,
            change_percentage: changed,
            delete_percentage: deleted,
            last_update_id: last,
            table_seed: 42,
            field_update_percentages: vec![0.0],
        })
        .unwrap()
    }

    #[test]
    fn ids_partition_into_new_changed_and_deleted_consistently() {
        let b = bb(100, 10, 3);
        assert_eq!(
            (b.new_per_update, b.changed_per_update, b.deleted_per_update),
            (3, 4, 3)
        );
        assert_eq!(b.max_id(3), 108);
        for id in 0..=b.max_id(3) {
            let created = b.new_in_update(id).unwrap();
            let at = b.last_action(id, 3).unwrap();
            assert!(at.update_id >= created, "id {id}");
            // A deleted id is reported as deleted and stays excluded afterwards.
            if at.action == Action::Delete {
                assert!(b.is_already_deleted(id, 3));
            }
        }
        // Each update deletes exactly `deleted_per_update` of the ids that existed before it.
        for update in 1..=3 {
            let deleted = (0..=b.max_id(update))
                .filter(|&id| {
                    b.last_action(id, update).unwrap()
                        == LastAction {
                            action: Action::Delete,
                            update_id: update,
                        }
                })
                .count();
            assert_eq!(deleted as i64, b.deleted_per_update, "update {update}");
        }
    }

    #[test]
    fn field_update_ids_agree_with_the_single_field_walk() {
        let b = bb(100, 10, 3);
        for id in 0..=b.max_id(3) {
            let upd = b.update_of(id, 3).unwrap();
            if upd.action == Action::Delete {
                continue;
            }
            let all = b.field_update_ids(&upd).unwrap();
            for (f, expected) in all.iter().enumerate() {
                assert_eq!(
                    b.field_update_id(&upd, f).unwrap(),
                    *expected,
                    "id {id} field {f}"
                );
            }
        }
    }

    /// `getLastAction` as the walk was first written: from the generation `id` is created
    /// in, one inverse permutation per generation, up to the update asked about.
    fn walked_last_action(b: &UpdateBlackBox, id: i64, update: i32) -> LastAction {
        let new_in = b.new_in_update(id).unwrap();
        if b.all_new || update == new_in {
            return LastAction {
                action: Action::New,
                update_id: new_in,
            };
        }
        let perm = &b.perm;
        let mut g = perm.totals.len() - 1;
        while g > 0 && id < perm.totals[g - 1] {
            g -= 1;
        }
        let mut result = id - perm.offset_sums[g];
        let (mut changed, mut last_generation) = (false, g);
        loop {
            result = perm.perms[g].inverse(result);
            if result < perm.offsets[g] {
                return LastAction {
                    action: Action::Delete,
                    update_id: g as i32 + 1,
                };
            }
            if result - perm.offsets[g] < b.changed_offsets[g] {
                (changed, last_generation) = (true, g);
            }
            if g as i32 >= update - 1 {
                break;
            }
            result -= perm.offsets[g];
            g += 1;
        }
        if changed {
            LastAction {
                action: Action::Change,
                update_id: last_generation as i32 + 1,
            }
        } else {
            LastAction {
                action: Action::New,
                update_id: last_generation as i32,
            }
        }
    }

    #[test]
    fn last_action_agrees_with_the_walk_up_to_each_update_with_and_without_cached_walks() {
        for mut b in [bb(100, 10, 3), table(200, 20, 12, (30.0, 40.0, 30.0))] {
            let last = b.last_update_id();
            let mut seen = [0; 3];
            for cached in [false, true] {
                if cached {
                    b.cache_walks();
                    assert!(b.walks.is_some());
                }
                for id in 0..=b.max_id(last) {
                    for update in b.new_in_update(id).unwrap()..=last {
                        let at = b.last_action(id, update).unwrap();
                        assert_eq!(
                            at,
                            walked_last_action(&b, id, update),
                            "id {id} update {update} cached {cached}"
                        );
                        seen[at.action as usize] += 1;
                    }
                }
            }
            // The tables exercise every action, so the comparison is not vacuous.
            assert!(seen.iter().all(|&n| n > 0), "{seen:?}");
        }
    }

    #[test]
    fn alternating_rows_agree_with_the_rows_of_their_inserts() {
        // Update 0 has 6 rows; each later update has 6, of which 3 are new and 3 deleted.
        let ubb = table(6, 6, 8, (50.0, 0.0, 50.0));
        let mut deleted_ids = std::collections::HashSet::new();
        for update in 0..=8 {
            for row in 0..6 {
                let (action, id) = ubb.alternating_row(update, row);
                let global = ubb.max_row_id(update - 1).max(-1) + 1 + row;
                match action {
                    Action::New => assert_eq!(ubb.alternating_insert_row(id).unwrap(), global),
                    Action::Delete => {
                        assert!(deleted_ids.insert(id), "id {id} is deleted twice");
                        assert!(ubb.alternating_insert_row(id).unwrap() < global);
                    }
                    Action::Change => unreachable!("trades are never changed"),
                }
            }
        }
    }

    #[test]
    fn custom_rows_run_ids_on_from_the_running_total() {
        let ubb = table(1, 1, 2, (100.0, 0.0, 0.0))
            .with_rows(vec![4, 3, 5])
            .expect("an all-new table takes custom rows");
        assert_eq!(
            [ubb.rows_in_update(1), ubb.max_row_id(0), ubb.max_row_id(1)],
            [3, 4, 7]
        );
        assert_eq!(
            [ubb.new_id(0, 3), ubb.new_id(1, 0), ubb.new_id(2, 4)],
            [3, 5, 12]
        );
        assert_eq!(ubb.row_in_update(ubb.new_id(2, 4), 2).unwrap(), 4);
    }
}
