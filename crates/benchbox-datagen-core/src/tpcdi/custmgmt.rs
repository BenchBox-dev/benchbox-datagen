//! The customer-account relationship over time and the `CustomerMgmt` scheduler.
//!
//! `Customer` and `Account` are update tables whose updates DIGen writes in two ways: as
//! `Customer.txt` and `Account.txt` for the incremental batches, and, for the historical
//! load, merged into the one XML file `CustomerMgmt.xml` by a scheduler that interleaves the
//! actions of both tables.

use super::generate::{Value, World};
use super::permutation::Permutation;
use super::rng::{PROJECT_SEED, PdgfDefaultRandom, field_seed, table_seed, update_seed};
use super::schema_gen::CUSTOMER_MGMT_ID;
use super::update::{CaAction, Upd, UpdateBlackBox};

/// Which customer each account belongs to (PDGF `CustomerAccountBlackBox`): every new
/// customer gets the first account of its update, and later accounts of the update go to
/// existing customers that survive the update, chosen through one permutation per update.
#[derive(Debug)]
pub(super) struct AccountMap {
    customer_table: usize,
    account_table: usize,
    hist_accounts: i64,
    new_accounts_per_update: i64,
    new_customers_per_update: i64,
    deleted_customers_per_update: i64,
    helpers: Vec<Permutation>,
}

impl AccountMap {
    pub(super) fn new(
        customer_table: usize,
        account_table: usize,
        customers: &UpdateBlackBox,
        accounts: &UpdateBlackBox,
    ) -> Result<Self, String> {
        let new_customers = customers.new_ids_count(1);
        let deleted_customers = customers.deleted_ids_count(1);
        let hist_customers = customers.new_ids_count(0);
        let updates = customers.last_update_id().max(accounts.last_update_id());
        // The permutations share one stream: the project seed's first output, reseeded.
        let mut rng = PdgfDefaultRandom::new(PROJECT_SEED);
        let seed = rng.next_long();
        rng.set_seed(seed);
        let mut helpers = vec![Permutation::new(hist_customers, &mut rng)?];
        for update in 1..=i64::from(updates) {
            // Historical customers and the new ones of earlier updates, less the deleted.
            let size = hist_customers + new_customers * (update - 1) - deleted_customers * update;
            helpers.push(Permutation::new(size, &mut rng)?);
        }
        Ok(Self {
            customer_table,
            account_table,
            hist_accounts: accounts.new_ids_count(0),
            new_accounts_per_update: accounts.new_ids_count(1),
            new_customers_per_update: new_customers,
            deleted_customers_per_update: deleted_customers,
            helpers,
        })
    }

    /// The update that created an account.
    pub(super) fn created_in(&self, account: i64) -> i32 {
        if account < self.hist_accounts {
            0
        } else {
            ((account - self.hist_accounts) / self.new_accounts_per_update + 1) as i32
        }
    }

    /// `getCustomerIDForAccountID(accID)`.
    pub(super) fn customer_of(&self, world: &World, account: i64) -> Result<i64, String> {
        self.customer_of_in(world, account, self.created_in(account))
    }

    /// `getCustomerIDForAccountID(accID, updateID)`.
    pub(super) fn customer_of_in(
        &self,
        world: &World,
        account: i64,
        update: i32,
    ) -> Result<i64, String> {
        let customers = world
            .table_at(self.customer_table)
            .update_blackbox()
            .ok_or("Customer has no updates")?;
        let accounts = world
            .table_at(self.account_table)
            .update_blackbox()
            .ok_or("Account has no updates")?;
        let internal = customers.internal_permutation();
        if update <= 0 {
            let offset = customers.max_id(0);
            if account <= offset {
                return Ok(account);
            }
            let picked = self.helper(0)?.permutation(account - offset);
            return Ok(internal.permutation(picked, 0));
        }
        let index = account - accounts.max_id(update - 1) - 1;
        if index < 0 || index >= accounts.new_ids_count(update) {
            return Err(format!(
                "account {account} was not created in update {update}"
            ));
        }
        if index < self.new_customers_per_update {
            return Ok(customers.max_id(update - 1) + index + 1);
        }
        let picked = self
            .helper(update)?
            .permutation(index - self.new_customers_per_update);
        // An existing customer, skipping the ones this update deletes.
        Ok(internal.permutation(picked + self.deleted_customers_per_update, update - 1))
    }

    fn helper(&self, update: i32) -> Result<&Permutation, String> {
        self.helpers
            .get(update as usize)
            .ok_or_else(|| format!("no customer permutation for update {update}"))
    }
}

/// One row of `CustomerMgmt.xml`: the action it records and which id of the action's list
/// it concerns.
#[derive(Debug, Clone, Copy)]
pub(super) struct Step {
    pub(super) update: i32,
    /// Position of the row in its update (the order of the file).
    pub(super) row: i64,
    /// Rows in the update.
    pub(super) rows: i64,
    pub(super) action: CaAction,
    /// Index among the new, changed or deleted ids of the table the action reads.
    pub(super) index: i64,
}

/// `CustomerMgmtScheduler`: in every update the actions of both tables are shuffled by one
/// permutation of the update's rows. The permuted position says what the row is: first the
/// new accounts (the first ones start a new customer, the rest add an account), then the
/// changed and closed accounts, then the changed and deactivated customers.
pub(super) fn plan(world: &World, updates: i32) -> Result<Vec<Step>, String> {
    let customers = ubb(world, "Customer")?;
    let accounts = ubb(world, "Account")?;
    let cm_field_seed = field_seed(table_seed(PROJECT_SEED, CUSTOMER_MGMT_ID), 0);
    let mut steps = Vec::new();
    for update in 0..=updates {
        let new_customers = customers.new_ids_count(update);
        let new_accounts = accounts.new_ids_count(update);
        let changed_accounts = new_accounts + accounts.changed_ids_count(update);
        let closed_accounts = changed_accounts + accounts.deleted_ids_count(update);
        let changed_customers = closed_accounts + customers.changed_ids_count(update);
        let rows = changed_customers + customers.deleted_ids_count(update);
        let mut rng = PdgfDefaultRandom::new(update_seed(cm_field_seed, i64::from(update)));
        let perm = Permutation::new(rows, &mut rng)?;
        let mut next_account = 0;
        for row in 0..rows {
            let slot = perm.permutation(row);
            let (action, index) = if slot < new_accounts {
                let index = next_account;
                next_account += 1;
                let action = if index < new_customers {
                    CaAction::New
                } else {
                    CaAction::AddAcct
                };
                (action, index)
            } else if slot < changed_accounts {
                (CaAction::UpdAcct, slot - new_accounts)
            } else if slot < closed_accounts {
                (CaAction::CloseAcct, slot - changed_accounts)
            } else if slot < changed_customers {
                (CaAction::UpdCust, slot - closed_accounts)
            } else {
                (CaAction::Inact, slot - changed_customers)
            };
            steps.push(Step {
                update,
                row,
                rows,
                action,
                index,
            });
        }
    }
    Ok(steps)
}

fn ubb<'a>(world: &'a World, table: &str) -> Result<&'a UpdateBlackBox, String> {
    world
        .table(table)
        .and_then(|t| t.update_blackbox())
        .ok_or_else(|| format!("{table} has no updates"))
}

/// The fields each action lists, in `CustomerMgmt.xml` order, as table and field names.
const CUSTOMER_FIELDS: [&str; 30] = [
    "c_id",
    "c_tax_id",
    "c_gndr",
    "c_tier",
    "c_dob",
    "c_l_name",
    "c_f_name",
    "c_m_name",
    "c_adline1",
    "c_adline2",
    "c_zipcode",
    "c_city",
    "c_state_prov",
    "c_ctry",
    "c_email_1",
    "c_email_2",
    "c_ctry_1",
    "c_area_1",
    "c_local_1",
    "c_ext_1",
    "c_ctry_2",
    "c_area_2",
    "c_local_2",
    "c_ext_2",
    "c_ctry_3",
    "c_area_3",
    "c_local_3",
    "c_ext_3",
    "c_lcl_tx_id",
    "c_nat_tx_id",
];
const NEW_ACCOUNT_FIELDS: [&str; 4] = ["ca_id", "ca_tax_st", "ca_b_id", "ca_name"];
const ACCOUNT_FIELDS: [&str; 5] = ["ca_c_id", "ca_id", "ca_tax_st", "ca_b_id", "ca_name"];

/// Positions of the fields the actions list, resolved once.
#[derive(Debug)]
pub(super) struct Layout {
    helper: usize,
    customer: usize,
    account: usize,
    action_type: usize,
    action_ts: usize,
    customer_fields: Vec<usize>,
    new_account_fields: Vec<usize>,
    account_fields: Vec<usize>,
    c_id: usize,
}

impl Layout {
    pub(super) fn new(world: &World) -> Result<Self, String> {
        let index = |name: &str| {
            world
                .table_index(name)
                .ok_or_else(|| format!("{name} was not prepared"))
        };
        let (helper, customer, account) = (
            index("CustomerMgmtHelper")?,
            index("Customer")?,
            index("Account")?,
        );
        let field = |table: usize, name: &str| {
            world
                .table_at(table)
                .field_index(name)
                .ok_or_else(|| format!("field {name} not found"))
        };
        let list = |table: usize, names: &[&str]| -> Result<Vec<usize>, String> {
            names.iter().map(|n| field(table, n)).collect()
        };
        Ok(Self {
            helper,
            customer,
            account,
            action_type: field(helper, "ActionType")?,
            action_ts: field(helper, "ActionTS")?,
            customer_fields: list(customer, &CUSTOMER_FIELDS)?,
            new_account_fields: list(account, &NEW_ACCOUNT_FIELDS)?,
            account_fields: list(account, &ACCOUNT_FIELDS)?,
            c_id: field(customer, "c_id")?,
        })
    }
}

/// The text of a listed value and whether its field was last generated in this update.
struct Listed {
    value: Value,
    text: String,
    changed: bool,
}

/// What the audit counters read of a row.
#[derive(Debug, Default)]
pub(super) struct StepFacts {
    pub(super) action_label: String,
    /// `c_dob` as milliseconds, when the row lists it as a value of this update.
    pub(super) dob: Option<i64>,
    /// `c_tier` as the audit reads it, for new customers.
    pub(super) tier: Option<Option<i64>>,
}

impl Layout {
    /// Generates one row of `CustomerMgmt.xml` and appends its XML to `out`.
    pub(super) fn write_step(
        &self,
        world: &World,
        step: &Step,
        out: &mut Vec<u8>,
    ) -> Result<StepFacts, String> {
        let update = step.update;
        let helper_ubb = ubb_at(world, self.helper)?;
        let customers = ubb_at(world, self.customer)?;
        let accounts = ubb_at(world, self.account)?;
        let map = world.accounts().ok_or("no account map")?;

        let helper_id = step.row
            + if update > 0 {
                helper_ubb.max_id(update - 1) + 1
            } else {
                0
            };
        let helper_upd = self.state(helper_ubb, helper_id, update, step)?;
        let account_id = match step.action {
            CaAction::New | CaAction::AddAcct => Some(accounts.new_id(update, step.index)),
            CaAction::UpdAcct => Some(accounts.changed_id(update, step.index)),
            CaAction::CloseAcct => Some(accounts.deleted_id(update, step.index)),
            _ => None,
        };
        let customer_id = match step.action {
            CaAction::New => Some(map.customer_of(world, account_id.ok_or("no account")?)?),
            CaAction::UpdCust => Some(customers.changed_id(update, step.index)),
            CaAction::Inact => Some(customers.deleted_id(update, step.index)),
            _ => None,
        };
        let account_upd = account_id
            .map(|id| self.state(accounts, id, update, step))
            .transpose()?;
        let customer_upd = customer_id
            .map(|id| self.state(customers, id, update, step))
            .transpose()?;

        let listed = |table: usize, upd: &Upd, fields: &[usize]| -> Result<Vec<Listed>, String> {
            let t = world.table_at(table);
            let values = t.update_fields(world, upd, step.row, fields)?;
            let ids = upd.field_update_ids.as_ref();
            Ok(values
                .into_iter()
                .zip(fields)
                .map(|(value, &f)| Listed {
                    text: value.to_text().unwrap_or_default(),
                    value,
                    changed: ids.is_some_and(|ids| ids[f] == update),
                })
                .collect())
        };
        let mut fields = listed(
            self.helper,
            &helper_upd,
            &[self.action_type, self.action_ts],
        )?;
        let mut facts = StepFacts {
            action_label: fields[0].text.clone(),
            ..StepFacts::default()
        };
        // Account values follow the customer's, or are the whole row for account actions.
        match step.action {
            CaAction::New | CaAction::UpdCust => {
                let upd = customer_upd.as_ref().ok_or("no customer")?;
                fields.extend(listed(self.customer, upd, &self.customer_fields)?);
                let dob = &fields[2 + 4];
                let tier = &fields[2 + 3];
                if step.action == CaAction::New || dob.changed {
                    facts.dob = dob.value.millis();
                }
                // The audit's `UPDCUST` branch never runs (a stray brace in its template ends
                // the `NEW` branch's `if` early), so only new customers' tiers are judged.
                if step.action == CaAction::New {
                    facts.tier = Some(tier.text.parse::<i64>().ok());
                }
                if step.action == CaAction::New {
                    let upd = account_upd.as_ref().ok_or("no account")?;
                    fields.extend(listed(self.account, upd, &self.new_account_fields)?);
                }
            }
            CaAction::Inact => {
                let upd = customer_upd.as_ref().ok_or("no customer")?;
                fields.extend(listed(self.customer, upd, &[self.c_id])?);
            }
            CaAction::AddAcct | CaAction::UpdAcct | CaAction::CloseAcct => {
                let upd = account_upd.as_ref().ok_or("no account")?;
                let count = if step.action == CaAction::CloseAcct {
                    2
                } else {
                    5
                };
                fields.extend(listed(self.account, upd, &self.account_fields[..count])?);
            }
        }
        render(out, &fields);
        Ok(facts)
    }

    /// The state of `id` as of `update`, ready to generate fields from.
    fn state(
        &self,
        ubb: &UpdateBlackBox,
        id: i64,
        update: i32,
        step: &Step,
    ) -> Result<Upd, String> {
        let mut upd = ubb.update_of(id, update)?;
        upd.field_update_ids = Some(ubb.field_update_ids(&upd)?);
        upd.ca_action = Some(step.action);
        upd.rows_this_update = step.rows;
        Ok(upd)
    }
}

fn ubb_at(world: &World, table: usize) -> Result<&UpdateBlackBox, String> {
    world
        .table_at(table)
        .update_blackbox()
        .ok_or_else(|| "table has no updates".to_owned())
}

/// `CustomerMgmt.xml` opens and closes with these; the file has no final line break.
pub(super) const XML_HEADER: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\r\n\
<TPCDI:Actions xmlns:TPCDI=\"http://www.tpc.org/tpc-di\">\r\n";
pub(super) const XML_FOOTER: &str = "</TPCDI:Actions>";

struct Xml<'a>(&'a mut Vec<u8>);

impl Xml<'_> {
    /// A line of text at `depth` tabs, ended with CRLF.
    fn line(&mut self, depth: usize, text: &str) {
        self.0.extend(std::iter::repeat_n(b'\t', depth));
        self.0.extend_from_slice(text.as_bytes());
        self.0.extend_from_slice(b"\r\n");
    }

    /// `<tag>value</tag>`, or `<tag/>` for an empty value.
    fn element(&mut self, depth: usize, tag: &str, value: &str) {
        if value.is_empty() {
            self.line(depth, &format!("<{tag}/>"));
        } else {
            self.line(depth, &format!("<{tag}>{value}</{tag}>"));
        }
    }

    /// Like `element`, but one of the template's bugs: an empty `C_ADLINE1` is `<C_ADLINE/>`.
    fn element_or(&mut self, depth: usize, tag: &str, empty: &str, value: &str) {
        if value.is_empty() {
            self.line(depth, &format!("<{empty}/>"));
        } else {
            self.line(depth, &format!("<{tag}>{value}</{tag}>"));
        }
    }
}

/// The three phone blocks of a customer: tag and the first of their four fields.
const PHONES: [(&str, usize); 3] = [("C_PHONE_1", 18), ("C_PHONE_2", 22), ("C_PHONE_3", 26)];
const PHONE_PARTS: [&str; 4] = ["C_CTRY_CODE", "C_AREA_CODE", "C_LOCAL", "C_EXT"];

/// The CompiledTemplateOutput template of `CustomerMgmt`: one `TPCDI:Action` per row. `f[0]`
/// is the action, `f[1]` its timestamp; the rest depend on the action. Changed-field
/// checks only matter for the update actions.
fn render(out: &mut Vec<u8>, f: &[Listed]) {
    let mut x = Xml(out);
    let t = |i: usize| f[i].text.as_str();
    let changed = |i: usize| f[i].changed;
    x.line(
        1,
        &format!(
            "<TPCDI:Action ActionType=\"{}\" ActionTS=\"{}\">",
            t(0),
            t(1)
        ),
    );
    match t(0) {
        "NEW" => {
            let mut customer = format!("<Customer C_ID=\"{}\"", t(2));
            for (i, name) in [(3, "C_TAX_ID"), (4, "C_GNDR"), (5, "C_TIER"), (6, "C_DOB")] {
                if !t(i).is_empty() {
                    customer.push_str(&format!(" {name}=\"{}\"", t(i)));
                }
            }
            customer.push('>');
            x.line(2, &customer);
            x.line(3, "<Name>");
            x.element(4, "C_L_NAME", t(7));
            x.element(4, "C_F_NAME", t(8));
            x.element(4, "C_M_NAME", t(9));
            x.line(3, "</Name>");
            x.line(3, "<Address>");
            x.element_or(4, "C_ADLINE1", "C_ADLINE", t(10));
            x.element(4, "C_ADLINE2", t(11));
            x.element(4, "C_ZIPCODE", t(12));
            x.element(4, "C_CITY", t(13));
            x.element(4, "C_STATE_PROV", t(14));
            x.element(4, "C_CTRY", t(15));
            x.line(3, "</Address>");
            x.line(3, "<ContactInfo>");
            x.element(4, "C_PRIM_EMAIL", t(16));
            x.element(4, "C_ALT_EMAIL", t(17));
            for (tag, first) in PHONES {
                x.line(4, &format!("<{tag}>"));
                for (part, name) in PHONE_PARTS.iter().enumerate() {
                    x.element(5, name, t(first + part));
                }
                x.line(4, &format!("</{tag}>"));
            }
            x.line(3, "</ContactInfo>");
            x.line(3, "<TaxInfo>");
            x.element(4, "C_LCL_TX_ID", t(30));
            x.element(4, "C_NAT_TX_ID", t(31));
            x.line(3, "</TaxInfo>");
            let mut account = format!("<Account CA_ID=\"{}\"", t(32));
            if !t(33).is_empty() {
                account.push_str(&format!(" CA_TAX_ST=\"{}\"", t(33)));
            }
            account.push('>');
            x.line(3, &account);
            x.element(4, "CA_B_ID", t(34));
            x.element(4, "CA_NAME", t(35));
            x.line(3, "</Account>");
            x.line(2, "</Customer>");
        }
        "ADDACCT" | "UPDACCT" => {
            x.line(2, &format!("<Customer C_ID=\"{}\" >", t(2)));
            let mut account = format!("<Account CA_ID=\"{}\"", t(3));
            if t(0) == "ADDACCT" {
                if !t(4).is_empty() {
                    account.push_str(&format!(" CA_TAX_ST=\"{}\"", t(4)));
                }
            } else if changed(4) {
                account.push_str(&format!(" CA_TAX_ST=\"{}\"", t(4)));
            }
            account.push('>');
            x.line(3, &account);
            if t(0) == "ADDACCT" || changed(5) {
                x.element(4, "CA_B_ID", t(5));
            }
            if t(0) == "ADDACCT" || changed(6) {
                x.element(4, "CA_NAME", t(6));
            }
            x.line(3, "</Account>");
            x.line(2, "</Customer>");
        }
        "CLOSEACCT" => {
            x.line(2, &format!("<Customer C_ID=\"{}\">", t(2)));
            x.line(3, &format!("<Account CA_ID=\"{}\" />", t(3)));
            x.line(2, "</Customer>");
        }
        "INACT" => {
            x.line(2, &format!("<Customer C_ID=\"{}\">", t(2)));
            x.line(2, "</Customer>");
        }
        _ => render_update_customer(&mut x, f),
    }
    x.line(1, "</TPCDI:Action>");
}

/// `UPDCUST`: only the parts that changed in this update. The template's own faults are
/// kept: a changed tax id is introduced by a stray quote, the name block ignores the middle
/// name when deciding to open, and a changed middle name is written as `<C_F_NAME>...`
/// closed by `</C_M_NAME>`.
fn render_update_customer(x: &mut Xml<'_>, f: &[Listed]) {
    let t = |i: usize| f[i].text.as_str();
    let ch = |i: usize| f[i].changed;
    let mut customer = format!("<Customer C_ID=\"{}\"", t(2));
    if ch(3) {
        customer.push_str(&format!("\" C_TAX_ID=\"{}\"", t(3)));
    }
    for (i, name) in [(4, "C_GNDR"), (5, "C_TIER"), (6, "C_DOB")] {
        if ch(i) {
            customer.push_str(&format!(" {name}=\"{}\"", t(i)));
        }
    }
    customer.push('>');
    x.line(2, &customer);
    if ch(7) || ch(8) {
        x.line(3, "<Name>");
        if ch(7) {
            x.element(4, "C_L_NAME", t(7));
        }
        if ch(8) {
            x.element(4, "C_F_NAME", t(8));
        }
        if ch(9) {
            if t(9).is_empty() {
                x.line(4, "<C_F_NAME/>");
            } else {
                x.line(4, &format!("<C_F_NAME>{}</C_M_NAME>", t(9)));
            }
        }
        x.line(3, "</Name>");
    }
    let address = [
        (10, "C_ADLINE1"),
        (11, "C_ADLINE2"),
        (12, "C_ZIPCODE"),
        (13, "C_CITY"),
        (14, "C_STATE_PROV"),
        (15, "C_CTRY"),
    ];
    if address.iter().any(|&(i, _)| ch(i)) {
        x.line(3, "<Address>");
        for (i, tag) in address {
            if ch(i) {
                x.element(4, tag, t(i));
            }
        }
        x.line(3, "</Address>");
    }
    if (16..=29).any(ch) {
        x.line(3, "<ContactInfo>");
        if ch(16) {
            x.element(4, "C_PRIM_EMAIL", t(16));
        }
        if ch(17) {
            x.element(4, "C_ALT_EMAIL", t(17));
        }
        for (tag, first) in PHONES {
            if (first..first + 4).any(ch) {
                x.line(4, &format!("<{tag}>"));
                for (part, name) in PHONE_PARTS.iter().enumerate() {
                    x.element(5, name, t(first + part));
                }
                x.line(4, &format!("</{tag}>"));
            }
        }
        x.line(3, "</ContactInfo>");
    }
    if ch(30) || ch(31) {
        x.line(3, "<TaxInfo>");
        if ch(30) {
            x.element(4, "C_LCL_TX_ID", t(30));
        }
        if ch(31) {
            x.element(4, "C_NAT_TX_ID", t(31));
        }
        x.line(3, "</TaxInfo>");
    }
    x.line(2, "</Customer>");
}
