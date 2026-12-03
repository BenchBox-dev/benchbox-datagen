//! The files DIGen writes next to the tables: `Batch<n>_audit.csv`, `Generator_audit.csv` and
//! `digen_report.txt`.

use std::time::{SystemTime, UNIX_EPOCH};

use super::java::DatePattern;
use super::model::Props;
use super::{AUDIT_HEADER, WrittenFile};

/// DIGen's own version, written to the report.
const DIGEN_VERSION: &str = "1.1.0";
/// The PDGF build whose output this generator reproduces.
const PDGF_VERSION: &str = "PDGF v2.5_#1343_b4177";
const ONE_DAY: i64 = 86_400_000;
/// The batches DIGen writes: the historical load and the two incremental ones.
pub(super) const BATCHES: usize = 3;

fn date_text(millis: i64) -> String {
    let mut text = String::new();
    DatePattern::parse("yyyy-MM-dd")
        .expect("the pattern is fixed")
        .format(millis, &mut text);
    text
}

fn audit_text(lines: impl IntoIterator<Item = String>) -> Vec<u8> {
    let mut text = String::from(AUDIT_HEADER);
    text.push_str("\r\n");
    for line in lines {
        text.push_str(&line);
        text.push_str("\r\n");
    }
    text.into_bytes()
}

/// `Batch<batch>_audit.csv` (`batch` counts from 1): the first and last day the batch covers.
/// Batch 1 runs from the first date of the `Date` table to the first batch date, every later
/// batch is the one day after the one before.
pub(super) fn batch_audit(props: &Props, batch: usize) -> Vec<u8> {
    let (first, last) = if batch == 1 {
        (props.date_begin_date, props.first_batch_date_start)
    } else {
        let day = props.first_batch_date_start + ONE_DAY as f64 * (batch - 1) as f64;
        (day, day)
    };
    audit_text(
        ["FirstDay", "LastDay"]
            .into_iter()
            .zip([first, last])
            .map(|(attribute, millis)| {
                format!("Batch,{batch},{},{attribute},,", date_text(millis as i64))
            }),
    )
}

/// One line of `Generator_audit.csv`; the dates sit in the third column.
enum Setting {
    /// `Double.toString` of the property.
    Double(&'static str, f64),
    /// `DecimalFormat("0.0000")` of the property.
    Fixed4(&'static str, f64),
    Long(&'static str, i64),
    Date(&'static str, i64),
}

/// Java's `Double.toString`: plain digits from 10^-3 up to 10^7, scientific outside.
fn java_double(value: f64) -> String {
    let magnitude = value.abs();
    if value == 0.0 || (1e-3..1e7).contains(&magnitude) {
        return format!("{value:?}");
    }
    let text = format!("{value:e}");
    let (mantissa, exponent) = text.split_once('e').expect("`{:e}` has an exponent");
    let mantissa = if mantissa.contains('.') {
        mantissa.to_owned()
    } else {
        format!("{mantissa}.0")
    };
    format!("{mantissa}E{exponent}")
}

/// The generator settings DIGen audits, in its order. Settings that scale with the scale factor
/// follow the audit's own formulas, which differ in places from the ones the tables use
/// (the audit counts one day more in the trade days and cuts the first and last quarter
/// differently).
fn settings(props: &Props) -> Vec<Setting> {
    use Setting::{Date, Double, Fixed4, Long};
    let sf = props.sf;
    let year = 4 * props.one_quarter_in_milliseconds as i64;
    let first_batch = props.first_batch_date_start as i64;
    let fw_begin = first_batch - year * 50;
    let t_hist_begin = first_batch - year * 5;
    let fw_quarters = (((props.fw_end_date - props.fw_begin_date) + props.one_day_in_milliseconds)
        / props.one_quarter_in_milliseconds) as i64;
    let ts_update_count = (props.t_hist_end_date as i64 - props.t_hist_begin_date as i64)
        / props.one_day_in_milliseconds as i64
        + 1;
    let ts_per_day_raw = props.t_hist_scaling * sf / ts_update_count as f64;
    let mut ts_per_day = ts_per_day_raw as i64;
    if ts_per_day_raw > ts_per_day as f64 {
        ts_per_day += 1;
    }
    let ten = 10.0;
    let p_deleted = (1.0 * ten - props.p_new_pct * ten - props.p_updated_pct * ten) / ten;
    let t_ms =
        (1.0 * ten - props.tlb_perc * ten - props.tls_perc * ten - props.tmb_perc * ten) / ten;
    vec![
        Double("SF", sf),
        Double("AuditingAndReportingSystemActive", 1.0),
        Double("PermuationReferenceGenerator_ErrorCheckDisabled", 0.0),
        Long("ONE_DAY_IN_MILLISECONDS", ONE_DAY),
        Long(
            "ONE_QUARTER_IN_MILLISECONDS",
            props.one_quarter_in_milliseconds as i64,
        ),
        Long("ONE_YEAR_IN_MILLISECONDS", year),
        Double("PERCENT_NULL", props.percent_null),
        Date("FIRST_BATCH_DATE_START", first_batch),
        Double(
            "NUMBER_OF_INCREMENTAL_BATCHES",
            props.number_of_incremental_batches,
        ),
        Date("DateBeginDate", props.date_begin_date as i64),
        Date("DateEndDate", props.date_end_date as i64),
        Double("HRScaling", props.hr_scaling),
        Double("HRBrokerScale", props.hr_broker_scale),
        Double("CScaling", props.c_scaling),
        Double("CInsertPct", props.c_insert_pct),
        Double("CInactPct", props.c_inact_pct),
        Double("CUpdatePct", props.c_update_pct),
        Double("CFieldUpdatePct", props.c_field_update_pct),
        Double("CMultipleRecPerDayPct", 0.1),
        Double("AScaling", props.a_scaling),
        Double("AInsertPct", props.a_insert_pct),
        Double("AInactPct", props.a_inact_pct),
        Double("AUpdatePct", props.a_update_pct),
        Double("AFieldUpdatePct", props.a_field_update_pct),
        Double("CMScaling", props.cm_scaling),
        Double("CMNewCustPct", 0.6),
        Double("CMInactCustPct", 0.02),
        Double("CMUpdateCustPct", 0.08),
        Double("CMAddAcctPct", 0.2),
        Double("CMCloseAcctPct", 0.02),
        Double("CMUpdateAcctPct", 0.08),
        Double("CMAcctCTierErrPct", props.cm_acct_c_tier_err_pct),
        Double("CMAcctDOBErrPct", props.cm_acct_dob_err_pct),
        Double("CMFieldUpdatePct", 0.5),
        Double("CMExcPct", 0.02),
        Double("CMAcctPerCustomerMax", 3.0),
        Double("CMMultipleRecPerDayPct", 0.01),
        Long("CMFinalRowCount", props.cm_final_row_count as i64),
        Long("CMminHistoricalSize", props.c_mmin_historical_size as i64),
        Long("CMRowsPerUpdate", props.cm_rows_per_update as i64),
        Long("CMUpdateLastID", props.cm_update_last_id as i64),
        Long("CMHistoricalSize", props.cm_historical_size as i64),
        Date("CMBeginDate", props.cm_begin_date as i64),
        Date("CMEndDate", props.cm_end_date as i64),
        Double("PHistScaling", props.p_hist_scaling),
        Double("PNewPct", props.p_new_pct),
        Double("PUpdatedPct", props.p_updated_pct),
        Double("PDeletedPct", p_deleted),
        Double("PIncScaling", props.p_hist_scaling),
        Double("PMatchPct", props.p_match_pct),
        Double("FWCMPScaling", props.fwcmp_scaling),
        Double("FWSECScaling", props.fwsec_scaling),
        Date("FWBeginDate", fw_begin),
        Date("FWEndDate", first_batch),
        Double("FWSPRatingErrPct", props.fwsp_rating_err_pct),
        Double("FWCIKPct", props.fwcik_pct),
        Long("FWQuarters", fw_quarters),
        Long("FWCMPsPerQuarter", props.fwcm_ps_per_quarter as i64),
        Long("FWSECsPerQuarter", props.fwse_cs_per_quarter as i64),
        Double("THistScaling", props.t_hist_scaling),
        Double("TIncScaling", 1.3),
        Double("TLBRatio", 0.2),
        Double("TLSRatio", 0.3),
        Double("TMBRatio", 0.2),
        Double("TMSRatio", 0.3),
        Double("TPNDGRatio", 0.2),
        Double("TSMBDRatio", 0.3),
        Double("TCMPLRatio", 0.2),
        Double("TSETLRatio", 0.3),
        Double("TLBCNCLRatio", props.tlbcncl_ratio),
        Fixed4("TCommInvalidRatio", props.t_comm_invalid_ratio),
        Fixed4("TChargeInvalidRatio", props.t_charge_invalid_ratio),
        Double("TMaxSubmitTime", 7_776_000.0),
        Double("TMaxCompleteTime", 300.0),
        Double("TMaxCashedTime", 432_000.0),
        Date("THistBeginDate", t_hist_begin),
        Date("THistEndDate", first_batch),
        Double("TLBPerc", props.tlb_perc),
        Double("TLSPerc", props.tls_perc),
        Double("TMBPerc", props.tmb_perc),
        Double("TMSPerc", t_ms),
        Double("TSUpdateCount", ts_update_count as f64),
        Long("TSTradesPerDay", ts_per_day),
        Date("DMBeginDate", props.t_hist_begin_date as i64),
        Date("DMEndDate", first_batch),
        Double("WHScalingH", props.wh_scaling_h),
        Double("WHScalingI", 100.0),
        Date("WHBeginDate", props.t_hist_begin_date as i64),
        Date("WHEndDate", first_batch),
        Double("WHActivePct", props.wh_active_pct),
    ]
}

/// `Generator_audit.csv`: the settings the data was generated with.
pub(super) fn generator_audit(props: &Props) -> Vec<u8> {
    audit_text(settings(props).into_iter().map(|setting| match setting {
        Setting::Double(name, value) => format!("Generator,1,,{name},,{}", java_double(value)),
        Setting::Fixed4(name, value) => format!("Generator,1,,{name},,{value:.4}"),
        Setting::Long(name, value) => format!("Generator,1,,{name},,{value}"),
        Setting::Date(name, millis) => format!("Generator,1,{},{name},,", date_text(millis)),
    }))
}

/// Records per batch as DIGen's `AuditTotalRecordsSummaryWriter` adds them up: every record
/// of every table that has an audit file, the `CustomerMgmt` records being its actions (the
/// XML file's lines are not records).
pub(super) fn batch_records(written: &[WrittenFile], customer_mgmt_actions: u64) -> [u64; BATCHES] {
    let mut records = [0; BATCHES];
    records[0] = customer_mgmt_actions;
    for file in written {
        let Some((dir, name)) = file.path.split_once('/') else {
            continue;
        };
        let Some(batch) = dir
            .strip_prefix("Batch")
            .and_then(|n| n.parse::<usize>().ok())
        else {
            continue;
        };
        let stem = name.rsplit_once('.').map_or(name, |(stem, _)| stem);
        let audited = written
            .iter()
            .any(|other| other.path == format!("{dir}/{stem}_audit.csv"));
        if audited && !name.ends_with("_audit.csv") && !name.starts_with("CustomerMgmt") {
            records[batch - 1] += file.rows;
        }
    }
    records
}

/// What a run records about itself for the report.
pub(super) struct RunInfo<'a> {
    pub(super) digen_scale: u32,
    pub(super) out_dir: &'a str,
    pub(super) threads: usize,
    pub(super) start_millis: i64,
    pub(super) end_millis: i64,
}

pub(super) fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn timestamp(millis: i64) -> String {
    let mut text = String::new();
    DatePattern::parse("yyyy-MM-dd'T'HH:mm:ss")
        .expect("the pattern is fixed")
        .format(millis, &mut text);
    text.push_str("+0000");
    text
}

/// The name and version this generator reports itself under.
pub(super) fn generator_line() -> String {
    format!(
        "Generator: benchbox-datagen {} (reproduces DIGen {DIGEN_VERSION} with {PDGF_VERSION})",
        env!("CARGO_PKG_VERSION")
    )
}

/// `digen_report.txt`. It has DIGen's lines in DIGen's order, in UTC. The `Java version` line
/// is left out (no JVM runs) and the `PDGF Version` line is replaced by [`generator_line`].
pub(super) fn digen_report(run: &RunInfo<'_>, records: &[u64; BATCHES]) -> Vec<u8> {
    let total: u64 = records.iter().sum();
    let per_second = total as f64 * 1000.0 / (run.end_millis - run.start_millis + 1) as f64;
    let mut text = String::new();
    text.push_str("TPC-DI Data Generation Report\n=============================\n\n");
    text.push_str(&format!("Start Time: {}\n", timestamp(run.start_millis)));
    text.push_str(&format!("End Time: {}\n", timestamp(run.end_millis)));
    text.push_str(&format!("DIGen Version: {DIGEN_VERSION}\n"));
    text.push_str(&format!("Scale Factor: {}\n", run.digen_scale));
    for (index, count) in records.iter().enumerate() {
        text.push_str(&format!(
            "AuditTotalRecordsSummaryWriter - TotalRecords for Batch{}: {count}\n",
            index + 1
        ));
    }
    text.push_str(&format!(
        "AuditTotalRecordsSummaryWriter - TotalRecords all Batches: {total} {per_second:.2} records/second\n\n"
    ));
    text.push_str(&format!(
        "Command options used: -sf {} -o {} -threads {} \n",
        run.digen_scale, run.out_dir, run.threads
    ));
    text.push_str(&generator_line());
    text.push('\n');
    text.into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn java_double_switches_to_scientific_outside_plain_range() {
        assert_eq!(java_double(3000.0), "3000.0");
        assert_eq!(java_double(0.05), "0.05");
        assert_eq!(java_double(0.0), "0.0");
        assert_eq!(java_double(1e7), "1.0E7");
        assert_eq!(java_double(12_345_678.0), "1.2345678E7");
        assert_eq!(java_double(0.0001), "1.0E-4");
    }

    #[test]
    fn last_day_of_batch_one_is_the_first_batch_date() {
        let props = Props::new(3000.0);
        let text = String::from_utf8(batch_audit(&props, 1)).unwrap();
        assert!(text.contains("Batch,1,1950-01-01,FirstDay,,"));
        assert!(text.contains("Batch,1,2017-07-07,LastDay,,"));
    }
}
