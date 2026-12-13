//! UTC calendar operations for CCXT's Rust timestamp helpers.

use std::fmt::Write;

const DAY_MS: i64 = 86_400_000;
const MIN_YEAR: i32 = -262_143;
const MAX_YEAR: i32 = 262_142;

// Howard Hinnant's public-domain algorithms (https://howardhinnant.github.io/date_algorithms.html).
// March-based years put the leap day at the end of the year.
fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let year = i64::from(year) - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let month_from_march = i64::from(month) + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * month_from_march + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn civil_from_days(days: i64) -> Option<(i32, u32, u32)> {
    let days = i128::from(days) + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = month_from_march + if month_from_march < 10 { 3 } else { -9 };
    let year = i32::try_from(year_of_era + 400 * era + i128::from(month <= 2)).ok()?;
    Some((year, month as u32, day as u32))
}

fn weekday_from_days(days: i64) -> i64 {
    (days.rem_euclid(7) + 4) % 7 // Sunday = 0, Thursday = 4 at the epoch.
}

fn checked_date(year: i32, month: u32, day: u32) -> Option<i64> {
    ((MIN_YEAR..=MAX_YEAR).contains(&year) && (1..=days_in_month(year, month)).contains(&day))
        .then(|| days_from_civil(year, month, day))
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => 28 + u32::from(year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)),
        _ => 0,
    }
}

fn check_day_range(days: i64) -> Option<()> {
    let first = days_from_civil(MIN_YEAR, 1, 1);
    let last = days_from_civil(MAX_YEAR, 12, 31);
    (first..=last).contains(&days).then_some(())
}

pub(crate) fn add_months_clamped(
    year: i32,
    month: u32,
    day: u32,
    months: u32,
) -> Option<(i32, u32, u32)> {
    checked_date(year, month, day)?;
    let index = i64::from(year) * 12 + i64::from(month - 1) + i64::from(months);
    let year = i32::try_from(index.div_euclid(12)).ok()?;
    let month = index.rem_euclid(12) as u32 + 1;
    let day = day.min(days_in_month(year, month));
    checked_date(year, month, day)?;
    Some((year, month, day))
}

pub(crate) fn round_calendar(ts_ms: i64, unit: char, amount: i64, up: bool) -> Option<i64> {
    if amount <= 0 {
        return None;
    }
    let days = ts_ms.div_euclid(DAY_MS);
    check_day_range(days)?;
    let rounded = match unit {
        'w' => {
            const EPOCH_MONDAY: i64 = 4;
            let monday = days - (weekday_from_days(days) + 6) % 7;
            let weeks = (monday - EPOCH_MONDAY) / 7;
            (weeks.div_euclid(amount) + i64::from(up))
                .checked_mul(amount)?
                .checked_mul(7)?
                .checked_add(EPOCH_MONDAY)?
        }
        'M' | 'y' => {
            let months_per_unit = if unit == 'y' { 12 } else { 1 };
            let span = amount.checked_mul(months_per_unit)?;
            let (year, month, _) = civil_from_days(days)?;
            let index = i64::from(year) * 12 + i64::from(month - 1);
            let floor = index.div_euclid(span) * span;
            let year = i32::try_from(floor.div_euclid(12)).ok()?;
            let month = floor.rem_euclid(12) as u32 + 1;
            let (year, month, day) = if up {
                add_months_clamped(year, month, 1, u32::try_from(span).ok()?)?
            } else {
                (year, month, 1)
            };
            checked_date(year, month, day)?
        }
        _ => return None,
    };
    check_day_range(rounded)?;
    rounded.checked_mul(DAY_MS)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Syntax {
    Rfc3339,
    IsoFallback,
    DateFallback,
}

fn digits(text: &mut &str, min: usize, max: usize) -> Option<u32> {
    let width = text
        .bytes()
        .take(max)
        .take_while(u8::is_ascii_digit)
        .count();
    if width < min {
        return None;
    }
    let (number, rest) = text.split_at(width);
    *text = rest;
    number.parse().ok()
}

fn number(text: &mut &str, width: usize, strict: bool) -> Option<u32> {
    if !strict {
        *text = text.trim_start();
    }
    digits(text, if strict { width } else { 1 }, width)
}

fn separator(text: &mut &str, expected: char) -> Option<()> {
    *text = text.strip_prefix(expected)?;
    Some(())
}

fn parse_offset(mut text: &str, strict: bool) -> Option<i64> {
    if strict && matches!(text, "Z" | "z") {
        return Some(0);
    }
    let mut chars = text.chars();
    let sign = match chars.next()? {
        '+' => 1,
        '-' | '−' => -1,
        _ => return None,
    };
    text = chars.as_str();
    let hours = digits(&mut text, 2, 2)?;
    if strict {
        separator(&mut text, ':')?;
    } else {
        text = text.trim_start_matches(|c: char| c == ':' || c.is_whitespace());
    }
    let minutes = digits(&mut text, 2, 2)?;
    (text.is_empty() && hours < 24 && minutes < 60)
        .then_some(sign * i64::from(hours * 60 + minutes) * 60_000)
}

fn parse_millis(mut text: &str, syntax: Syntax) -> Option<i64> {
    let strict = syntax == Syntax::Rfc3339;
    if !strict {
        text = text.trim_start();
    }
    let year = match text.as_bytes().first()? {
        b'+' | b'-' if !strict => {
            let sign = if text.starts_with('-') { -1 } else { 1 };
            text = &text[1..];
            sign * i32::try_from(digits(&mut text, 1, usize::MAX)?).ok()?
        }
        _ => number(&mut text, 4, strict)? as i32,
    };
    separator(&mut text, '-')?;
    let month = number(&mut text, 2, strict)?;
    separator(&mut text, '-')?;
    let day = number(&mut text, 2, strict)?;
    let days = checked_date(year, month, day)?;
    if syntax == Syntax::IsoFallback && text.is_empty() {
        return days.checked_mul(DAY_MS);
    }
    if strict {
        text = text.strip_prefix(['T', 't', ' '])?;
    } else {
        text = text.strip_prefix('T').unwrap_or_else(|| text.trim_start());
    }
    let hour = number(&mut text, 2, strict)?;
    separator(&mut text, ':')?;
    let minute = number(&mut text, 2, strict)?;
    let mut second = 0;
    let mut millis = 0;
    if let Some(rest) = text.strip_prefix(':') {
        text = rest;
        second = number(&mut text, 2, strict)?;
        if let Some(rest) = text.strip_prefix('.') {
            let end = rest.bytes().take_while(u8::is_ascii_digit).count();
            let width = end.min(3);
            millis = rest[..width].parse::<u32>().ok()? * 10_u32.pow(3 - width as u32);
            text = &rest[end..];
        }
    } else if syntax != Syntax::IsoFallback || !text.is_empty() {
        return None;
    }
    if hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    let offset = match syntax {
        Syntax::Rfc3339 => parse_offset(text, true)?,
        Syntax::IsoFallback if !text.is_empty() => parse_offset(text.trim_start(), false)?,
        _ if text.is_empty() => 0,
        _ => return None,
    };
    let time = i64::from((hour * 60 + minute) * 60 + second.min(59));
    let utc = days
        .checked_mul(DAY_MS)?
        .checked_add(time * 1000 - offset)?;
    check_day_range(utc.div_euclid(DAY_MS))?;
    // The legacy parser represents :60 as :59 with an extra second of subsecond time.
    utc.checked_add(i64::from(millis) + if second == 60 { 1000 } else { 0 })
}

pub(crate) fn parse_iso8601_millis(text: &str) -> Option<i64> {
    parse_millis(text, Syntax::Rfc3339).or_else(|| parse_millis(text, Syntax::IsoFallback))
}

pub(crate) fn parse_date_millis(text: &str) -> Option<i64> {
    parse_millis(text, Syntax::Rfc3339).or_else(|| parse_millis(text, Syntax::DateFallback))
}

struct UtcParts {
    year: i32,
    month: u32,
    day: u32,
    hour: i64,
    minute: i64,
    second: i64,
    millis: i64,
    days: i64,
}

impl UtcParts {
    fn from_millis(ts_ms: i64) -> Option<Self> {
        let days = ts_ms.div_euclid(DAY_MS);
        check_day_range(days)?;
        let (year, month, day) = civil_from_days(days)?;
        let seconds = ts_ms.rem_euclid(DAY_MS) / 1000;
        Some(Self {
            year,
            month,
            day,
            hour: seconds / 3600,
            minute: seconds / 60 % 60,
            second: seconds % 60,
            millis: ts_ms.rem_euclid(1000),
            days,
        })
    }

    fn rfc3339(&self, fraction: &str, zone: &str) -> String {
        let year = padded_year(self.year, '0');
        let Self {
            month,
            day,
            hour,
            minute,
            second,
            ..
        } = self;
        format!("{year}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}{fraction}{zone}")
    }

    fn iso_week(&self) -> Option<(i32, i64)> {
        let thursday = self.days + 3 - (weekday_from_days(self.days) + 6) % 7;
        let (year, _, _) = civil_from_days(thursday)?;
        Some((year, (thursday - days_from_civil(year, 1, 1)) / 7 + 1))
    }
}

pub(crate) fn format_rfc3339_millis(ts_ms: i64) -> Option<String> {
    let date = UtcParts::from_millis(ts_ms)?;
    Some(date.rfc3339(&format!(".{:03}", date.millis), "Z"))
}

pub(crate) fn format_yymmdd(ts_ms: i64, infix: &str) -> Option<String> {
    format_infix(ts_ms, infix, &["%y", "%m", "%d"])
}

pub(crate) fn format_yyyymmdd(ts_ms: i64, infix: &str) -> Option<String> {
    format_infix(ts_ms, infix, &["%Y", "%m", "%d"])
}

pub(crate) fn format_ymdhms(ts_ms: i64, infix: &str) -> Option<String> {
    format_infix(ts_ms, infix, &["%Y-%m-%d", "%H:%M:%S"])
}

fn padded_year(year: i32, pad: char) -> String {
    let extended = !(0..=9999).contains(&year);
    match (extended, pad) {
        (true, '-') => format!("{year:+}"),
        (true, '_') => format!("{year:+5}"),
        (true, _) => format!("{year:+05}"),
        (false, '-') => year.to_string(),
        (false, '_') => format!("{year:4}"),
        (false, _) => format!("{year:04}"),
    }
}

fn format_infix(ts_ms: i64, infix: &str, formats: &[&str]) -> Option<String> {
    let date = UtcParts::from_millis(ts_ms)?;
    let mut output = String::new();
    // Parse the infix separately so a trailing '%' cannot consume the next directive.
    for (index, format) in formats.iter().enumerate() {
        if index > 0 {
            write_template(&mut output, infix, &date).ok()?;
        }
        write_template(&mut output, format, &date).ok()?;
    }
    Some(output)
}

fn write_template(output: &mut String, mut template: &str, date: &UtcParts) -> std::fmt::Result {
    use std::fmt::Error;
    const DAYS: &str = "Sunday Monday Tuesday Wednesday Thursday Friday Saturday";
    const MONTHS: &str =
        "January February March April May June July August September October November December";
    let UtcParts {
        year,
        month,
        day,
        hour,
        minute,
        second,
        millis,
        days,
    } = *date;
    let weekday = weekday_from_days(days);
    let ordinal = || days - days_from_civil(year, 1, 1) + 1;
    while let Some((literal, after_percent)) = template.split_once('%') {
        output.push_str(literal);
        let mut chars = after_percent.chars();
        let first = chars.next().ok_or(Error)?;
        let (pad, code) = match first {
            '-' | '_' | '0' => (Some(first), chars.next().ok_or(Error)?),
            _ => (None, first),
        };
        template = chars.as_str();
        let (number, width, default_pad) = match code {
            'Y' | 'G' => {
                let year = if code == 'Y' {
                    year
                } else {
                    date.iso_week().ok_or(Error)?.0
                };
                output.push_str(&padded_year(year, pad.unwrap_or('0')));
                continue;
            }
            'w' | 'u' | 'q' => {
                let digit = match code {
                    'w' => weekday,
                    'u' => (weekday + 6) % 7 + 1,
                    _ => i64::from(month.div_ceil(3)),
                };
                write!(output, "{digit}")?;
                continue;
            }
            'C' => {
                let century = year.div_euclid(100) as u8;
                let tens = century / 10;
                let pad = pad.unwrap_or('0');
                if tens != 0 || pad != '-' {
                    output.push(if tens == 0 && pad == '_' {
                        ' '
                    } else {
                        char::from(b'0' + tens)
                    });
                }
                output.push(char::from(b'0' + century % 10));
                continue;
            }
            'y' => (i64::from(year.rem_euclid(100)), 2, '0'),
            'g' => (
                i64::from(date.iso_week().ok_or(Error)?.0.rem_euclid(100)),
                2,
                '0',
            ),
            'm' => (i64::from(month), 2, '0'),
            'd' | 'e' => (i64::from(day), 2, if code == 'e' { '_' } else { '0' }),
            'H' | 'k' => (hour, 2, if code == 'k' { '_' } else { '0' }),
            'I' | 'l' => ((hour + 11) % 12 + 1, 2, if code == 'l' { '_' } else { '0' }),
            'M' => (minute, 2, '0'),
            'S' => (second, 2, '0'),
            'f' => (millis * 1_000_000, 9, '0'),
            's' => (days * 86_400 + hour * 3600 + minute * 60 + second, 9, '-'),
            'j' => (ordinal(), 3, '0'),
            'U' => ((ordinal() + 6 - weekday) / 7, 2, '0'),
            'W' => ((ordinal() + 6 - (weekday + 6) % 7) / 7, 2, '0'),
            'V' => (date.iso_week().ok_or(Error)?.1, 2, '0'),
            _ if pad.is_some() => return Err(Error),
            _ => {
                let text = match code {
                    '%' => "%",
                    'n' => "\n",
                    't' => "\t",
                    'Z' => "UTC",
                    'z' => "+0000",
                    'A' | 'a' => {
                        let name = DAYS
                            .split_ascii_whitespace()
                            .nth(weekday as usize)
                            .ok_or(Error)?;
                        if code == 'a' {
                            &name[..3]
                        } else {
                            name
                        }
                    }
                    'B' | 'b' | 'h' => {
                        let name = MONTHS
                            .split_ascii_whitespace()
                            .nth(month as usize - 1)
                            .ok_or(Error)?;
                        if code == 'B' {
                            name
                        } else {
                            &name[..3]
                        }
                    }
                    'p' => ["AM", "PM"][usize::from(hour >= 12)],
                    'P' => ["am", "pm"][usize::from(hour >= 12)],
                    ':' => {
                        let (rest, offset) = if let Some(rest) = template.strip_prefix("::z") {
                            (rest, "+00")
                        } else if let Some(rest) = template.strip_prefix(":z") {
                            (rest, "+00:00:00")
                        } else {
                            (template.strip_prefix('z').ok_or(Error)?, "+00:00")
                        };
                        template = rest;
                        offset
                    }
                    '+' => {
                        let fraction = if millis == 0 {
                            String::new()
                        } else {
                            format!(".{millis:03}")
                        };
                        output.push_str(&date.rfc3339(&fraction, "+00:00"));
                        continue;
                    }
                    '.' | '3' | '6' | '9' => {
                        let mut chars = template.chars();
                        let precision = if code == '.' {
                            chars.next().ok_or(Error)?
                        } else {
                            code
                        };
                        if precision == 'f' {
                            if millis != 0 {
                                write!(output, ".{millis:03}")?;
                            }
                        } else {
                            let value = match precision {
                                '3' => format!("{millis:03}"),
                                '6' => format!("{millis:03}000"),
                                '9' => format!("{millis:03}000000"),
                                _ => return Err(Error),
                            };
                            if chars.next() != Some('f') {
                                return Err(Error);
                            }
                            if code == '.' {
                                output.push('.');
                            }
                            output.push_str(&value);
                        }
                        template = chars.as_str();
                        continue;
                    }
                    _ => {
                        let pattern = match code {
                            'c' => "%a %b %e %T %Y",
                            'D' | 'x' => "%m/%d/%y",
                            'F' => "%Y-%m-%d",
                            'r' => "%I:%M:%S %p",
                            'R' => "%H:%M",
                            'T' | 'X' => "%H:%M:%S",
                            'v' => "%e-%b-%Y",
                            _ => return Err(Error),
                        };
                        write_template(output, pattern, date)?;
                        continue;
                    }
                };
                output.push_str(text);
                continue;
            }
        };
        match pad.unwrap_or(default_pad) {
            '_' => write!(output, "{number:width$}")?,
            '0' => write!(output, "{number:0width$}")?,
            _ => write!(output, "{number}")?,
        }
    }
    output.push_str(template);
    Ok(())
}
