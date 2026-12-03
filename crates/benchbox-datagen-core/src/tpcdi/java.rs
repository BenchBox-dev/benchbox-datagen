//! The slice of `java.util` date handling PDGF output depends on, kept bit-exact: UTC
//! calendar arithmetic and `SimpleDateFormat` patterns under PDGF's `us` locale.
//!
//! PDGF forces the default time zone to UTC and the default locale to language `us` with no
//! country. Java has no calendar data for that locale, so weeks start on Sunday and the
//! first week of a year is the one containing 1 January, however short. Names are English.
//! Dates are proleptic Gregorian, which matches Java for every year this benchmark emits
//! (Java switches to the Julian calendar before 1582).

pub(super) const MILLIS_PER_DAY: i64 = 86_400_000;

const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const DAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];

/// Days since 1970-01-01 of a proleptic Gregorian date (month 1-12).
pub(super) const fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Inverse of [`days_from_civil`]: `(year, month 1-12, day)`.
pub(super) const fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + if month <= 2 { 1 } else { 0 };
    (year, month, day)
}

/// `Calendar.add(Calendar.MONTH, months)` in UTC: the same day of the month (cut back to the
/// month's last day when it is shorter) and time of day.
pub(super) fn add_months(millis: i64, months: i64) -> i64 {
    let civil = Civil::from_millis(millis);
    let index = civil.year * 12 + civil.month - 1 + months;
    let (year, month) = (index.div_euclid(12), index.rem_euclid(12) + 1);
    let first = days_from_civil(year, month, 1);
    let last = days_from_civil(
        index.div_euclid(12) + i64::from(month == 12),
        month % 12 + 1,
        1,
    ) - 1;
    let day = (first + civil.day - 1).min(last);
    day * MILLIS_PER_DAY + millis.rem_euclid(MILLIS_PER_DAY)
}

/// A broken-down UTC instant.
#[derive(Debug, Clone, Copy)]
pub(super) struct Civil {
    pub(super) year: i64,
    /// 1-12.
    pub(super) month: i64,
    pub(super) day: i64,
    /// 0 = Sunday.
    pub(super) weekday: i64,
    pub(super) hour: i64,
    pub(super) minute: i64,
    pub(super) second: i64,
    days: i64,
}

impl Civil {
    pub(super) fn from_millis(millis: i64) -> Self {
        let days = millis.div_euclid(MILLIS_PER_DAY);
        let of_day = millis.rem_euclid(MILLIS_PER_DAY) / 1_000;
        let (year, month, day) = civil_from_days(days);
        Self {
            year,
            month,
            day,
            weekday: (days + 4).rem_euclid(7),
            hour: of_day / 3_600,
            minute: of_day % 3_600 / 60,
            second: of_day % 60,
            days,
        }
    }

    /// `Calendar.WEEK_OF_YEAR` with Sunday as the first day and one minimal day: weeks are
    /// Sunday to Saturday, and the week holding 1 January is week 1. The Saturday that
    /// ends this date's week decides whether the week already belongs to the next year.
    fn week_of_year(&self) -> i64 {
        let week_end = self.days + (6 - self.weekday);
        if civil_from_days(week_end).0 > self.year {
            return 1;
        }
        let jan1 = days_from_civil(self.year, 1, 1);
        let jan1_weekday = (jan1 + 4).rem_euclid(7);
        (self.days - jan1 + jan1_weekday) / 7 + 1
    }

    pub(super) fn is_next_day_first_of_month(&self) -> bool {
        civil_from_days(self.days + 1).2 == 1
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Literal(String),
    Field(char, usize),
}

/// A compiled `SimpleDateFormat` pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DatePattern {
    parts: Vec<Part>,
}

impl DatePattern {
    /// Compiles `pattern`; letters outside the supported set are an error, not ignored.
    pub(super) fn parse(pattern: &str) -> Result<Self, String> {
        let chars: Vec<char> = pattern.chars().collect();
        let mut parts = Vec::new();
        let mut literal = String::new();
        let mut i = 0;
        while i < chars.len() {
            let c = chars[i];
            if c == '\'' {
                if chars.get(i + 1) == Some(&'\'') {
                    literal.push('\'');
                    i += 2;
                    continue;
                }
                i += 1;
                loop {
                    match chars.get(i) {
                        None => return Err(format!("unterminated quote in {pattern:?}")),
                        Some('\'') if chars.get(i + 1) == Some(&'\'') => {
                            literal.push('\'');
                            i += 2;
                        }
                        Some('\'') => {
                            i += 1;
                            break;
                        }
                        Some(&q) => {
                            literal.push(q);
                            i += 1;
                        }
                    }
                }
            } else if c.is_ascii_alphabetic() {
                if !matches!(c, 'y' | 'M' | 'd' | 'E' | 'H' | 'm' | 's' | 'w') {
                    return Err(format!("date pattern letter {c:?} is not supported"));
                }
                if !literal.is_empty() {
                    parts.push(Part::Literal(std::mem::take(&mut literal)));
                }
                let run = chars[i..].iter().take_while(|&&x| x == c).count();
                parts.push(Part::Field(c, run));
                i += run;
            } else {
                literal.push(c);
                i += 1;
            }
        }
        if !literal.is_empty() {
            parts.push(Part::Literal(literal));
        }
        Ok(Self { parts })
    }

    pub(super) fn format(&self, millis: i64, out: &mut String) {
        let civil = Civil::from_millis(millis);
        for part in &self.parts {
            match part {
                Part::Literal(text) => out.push_str(text),
                Part::Field(letter, count) => match letter {
                    'y' if *count == 2 => push_padded(out, civil.year.rem_euclid(100), 2),
                    'y' => push_padded(out, civil.year, *count),
                    'M' if *count >= 4 => out.push_str(MONTHS[civil.month as usize - 1]),
                    'M' if *count == 3 => out.push_str(&MONTHS[civil.month as usize - 1][..3]),
                    'M' => push_padded(out, civil.month, *count),
                    'd' => push_padded(out, civil.day, *count),
                    'E' if *count >= 4 => out.push_str(DAYS[civil.weekday as usize]),
                    'E' => out.push_str(&DAYS[civil.weekday as usize][..3]),
                    'H' => push_padded(out, civil.hour, *count),
                    'm' => push_padded(out, civil.minute, *count),
                    's' => push_padded(out, civil.second, *count),
                    'w' => push_padded(out, civil.week_of_year(), *count),
                    _ => unreachable!("parse admits only the letters above"),
                },
            }
        }
    }
}

fn push_padded(out: &mut String, value: i64, width: usize) {
    use std::fmt::Write;
    write!(out, "{value:0width$}").expect("writing to a String cannot fail");
}

/// PDGF's `NumberUtils.pow(10, places)`.
pub(super) fn pow10(places: u32) -> i64 {
    10i64.pow(places)
}

/// `NumberUtils.doubleToScaledLongFast(num, places, HALF_EVEN)`: PDGF's default rounding.
/// A value whose scaled integer part is even rounds up only past one half; an odd one is
/// rounded half up (`Math.round`), so ties go to the even neighbour.
pub(super) fn scaled_long_half_even(num: f64, places: u32) -> i64 {
    let pow = pow10(places) as f64;
    let negative = num < 0.0;
    let scaled = if negative { -num * pow } else { num * pow };
    let floored = scaled.floor();
    let result = if (scaled as i64) & 1 == 0 {
        if scaled - floored > 0.5 {
            (floored + 1.0) as i64
        } else {
            floored as i64
        }
    } else {
        (floored + if scaled - floored >= 0.5 { 1.0 } else { 0.0 }) as i64
    };
    if negative { -result } else { result }
}

/// `NumberUtils.longToNumberWithDecimalPlaces`: a scaled integer written with its decimal
/// point, at least one digit before it.
pub(super) fn decimal_text(value: i64, places: u32) -> String {
    if places == 0 {
        return value.to_string();
    }
    let digits = value.unsigned_abs().to_string();
    let places = places as usize;
    let mut out = String::with_capacity(digits.len() + places + 3);
    if value < 0 {
        out.push('-');
    }
    if digits.len() <= places {
        out.push_str("0.");
        out.extend(std::iter::repeat_n('0', places - digits.len()));
        out.push_str(&digits);
    } else {
        let (whole, fraction) = digits.split_at(digits.len() - places);
        out.push_str(whole);
        out.push('.');
        out.push_str(fraction);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn months_are_added_like_a_calendar_does() {
        let at = |y, m, d| days_from_civil(y, m, d) * MILLIS_PER_DAY;
        assert_eq!(add_months(at(1967, 4, 1), 3), at(1967, 7, 1));
        assert_eq!(add_months(at(1967, 11, 1), 3), at(1968, 2, 1));
        // A day past the end of a shorter month is cut back to that month's last day.
        assert_eq!(add_months(at(2020, 1, 31), 1), at(2020, 2, 29));
        assert_eq!(add_months(at(2021, 1, 31), 1), at(2021, 2, 28));
        assert_eq!(add_months(at(2021, 3, 1), -3), at(2020, 12, 1));
        assert_eq!(
            add_months(at(2021, 3, 1) + 5_000, 1),
            at(2021, 4, 1) + 5_000
        );
    }

    fn fmt(pattern: &str, millis: i64) -> String {
        let mut out = String::new();
        DatePattern::parse(pattern)
            .unwrap()
            .format(millis, &mut out);
        out
    }

    fn at(y: i64, m: i64, d: i64) -> i64 {
        days_from_civil(y, m, d) * MILLIS_PER_DAY
    }

    #[test]
    fn civil_round_trip() {
        for days in [-25_000, -1, 0, 1, 11_323, 17_354, 40_000] {
            let (y, m, d) = civil_from_days(days);
            assert_eq!(days_from_civil(y, m, d), days);
        }
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(2017, 7, 7), 17_354);
    }

    #[test]
    fn patterns_under_the_us_locale() {
        let sunday = at(1950, 1, 1);
        assert_eq!(fmt("MMMM d, yyyy", sunday), "January 1, 1950");
        assert_eq!(fmt("EEEE", sunday), "Sunday");
        assert_eq!(fmt("yyyy'-W'w", sunday), "1950-W1");
        // A Sunday that starts the week holding 1 January 1951 is already week 1.
        assert_eq!(fmt("yyyy'-W'w", at(1950, 12, 31)), "1950-W1");
        assert_eq!(fmt("yyyy'-W'w", at(1950, 3, 1)), "1950-W9");
        assert_eq!(fmt("yyyy'-W'w", at(2020, 12, 31)), "2020-W1");
        assert_eq!(
            fmt("yyyyM yyyy MMMM", at(1950, 12, 31)),
            "195012 1950 December"
        );
        assert_eq!(fmt("yyyy 'Q1' '' 'it''s'", sunday), "1950 Q1 ' it's");
        assert_eq!(fmt("HH:mm:ss", 3_723_000), "01:02:03");
        assert_eq!(fmt("yy MMM EEE", at(2021, 2, 3)), "21 Feb Wed");
    }

    #[test]
    fn unsupported_letters_are_rejected() {
        assert!(DatePattern::parse("yyyy-DDD").is_err());
        assert!(DatePattern::parse("'open").is_err());
    }

    #[test]
    fn scaled_longs_round_half_even_in_pdgfs_fast_form() {
        // An even integer part rounds up only past one half, an odd one at one half.
        assert_eq!(scaled_long_half_even(2.5, 0), 2);
        assert_eq!(scaled_long_half_even(3.5, 0), 4);
        assert_eq!(scaled_long_half_even(2.500_1, 0), 3);
        assert_eq!(scaled_long_half_even(0.125, 2), 12);
        assert_eq!(scaled_long_half_even(-0.126, 2), -13);
        assert_eq!(scaled_long_half_even(0.0, 2), 0);
    }

    #[test]
    fn decimals_keep_a_digit_before_the_point() {
        assert_eq!(decimal_text(1234, 2), "12.34");
        assert_eq!(decimal_text(5, 2), "0.05");
        assert_eq!(decimal_text(55, 2), "0.55");
        assert_eq!(decimal_text(0, 2), "0.00");
        assert_eq!(decimal_text(-5, 2), "-0.05");
        assert_eq!(decimal_text(-1234, 2), "-12.34");
        assert_eq!(decimal_text(77, 0), "77");
    }
}
