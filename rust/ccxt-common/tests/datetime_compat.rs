// Compile the private implementation into this test without exposing it in CCXT's API.
#[path = "../src/datetime_compat.rs"]
mod datetime_compat;

use ccxt_common::pro::order_book::OrderBook;
use ccxt_common::runtime::{ROUND_DOWN, ROUND_UP};
use ccxt_common::{get_value, Exchange, Value};
use datetime_compat::{
    add_months_clamped, format_rfc3339_millis, format_ymdhms, format_yymmdd, format_yyyymmdd,
    parse_date_millis, parse_iso8601_millis, round_calendar,
};

const DAY_MS: i64 = 86_400_000;

#[test]
fn formats_epoch_boundaries_and_extended_years() {
    for (millis, expected) in [
        (-86_400_001, "1969-12-30T23:59:59.999Z"),
        (-86_400_000, "1969-12-31T00:00:00.000Z"),
        (-1001, "1969-12-31T23:59:58.999Z"),
        (-1000, "1969-12-31T23:59:59.000Z"),
        (-1, "1969-12-31T23:59:59.999Z"),
        (0, "1970-01-01T00:00:00.000Z"),
        (1001, "1970-01-01T00:00:01.001Z"),
        (-62_167_219_200_000, "0000-01-01T00:00:00.000Z"),
        (-62_167_219_200_001, "-0001-12-31T23:59:59.999Z"),
        (253_402_300_800_000, "+10000-01-01T00:00:00.000Z"),
        (-8_334_601_228_800_000, "-262143-01-01T00:00:00.000Z"),
        (8_210_266_876_799_999, "+262142-12-31T23:59:59.999Z"),
    ] {
        assert_eq!(format_rfc3339_millis(millis).as_deref(), Some(expected));
    }
    for millis in [
        i64::MIN,
        -8_334_601_228_800_001,
        8_210_266_876_800_000,
        i64::MAX,
    ] {
        assert_eq!(format_rfc3339_millis(millis), None);
    }
}

#[test]
fn parses_timezones_and_crosses_day_boundaries() {
    for (text, expected) in [
        ("1970-01-01T08:00:00+08:00", 0),
        ("1969-12-31T18:30:00-05:30", 0),
        ("1970-01-01 00:00:00Z", 0),
        ("1970-01-01t00:00:00z", 0),
        ("1970-01-01T00:59:00+01:00", -60_000),
        ("1970-01-01T00:00:00−00:01", 60_000),
        ("1970-01-01T23:59:00+23:59", 0),
    ] {
        assert_eq!(parse_iso8601_millis(text), Some(expected), "{text}");
        assert_eq!(parse_date_millis(text), Some(expected), "{text}");
    }
    for (text, expected) in [
        ("2024-03-13T10:59:59+0000", 1_710_327_599_000),
        ("1970-01-01 08:00:00.012345678+0800", 12),
        (" 1970- 1- 1T 0: 00: 1.2 +00: : 00", 1200),
        ("1970-01-01T00:00:00−0001", 60_000),
    ] {
        assert_eq!(parse_iso8601_millis(text), Some(expected), "{text}");
        assert_eq!(parse_date_millis(text), None, "{text}");
    }
}

#[test]
fn preserves_the_two_parsers_naive_fallbacks() {
    for text in [
        "1970-01-01 00:00:00.001",
        "1970-01-01T00:00:00.001",
        " 1970- 1- 1\u{2003}0: 0: 0.001",
        "1970-1-1T00:0:0.001",
        "1970-1-010:0:0.001",
    ] {
        assert_eq!(parse_iso8601_millis(text), Some(1), "{text}");
        assert_eq!(parse_date_millis(text), Some(1), "{text}");
    }
    for (text, expected) in [
        ("1970-01-01", 0),
        ("1969-12-31", -DAY_MS),
        ("1970-01-01T00:01", 60_000),
        ("1970-01-01 00:01", 60_000),
        ("+10000-01-01T00:00:00+00:00", 253_402_300_800_000),
    ] {
        assert_eq!(parse_iso8601_millis(text), Some(expected), "{text}");
        assert_eq!(parse_date_millis(text), None, "{text}");
    }
    assert_eq!(
        parse_date_millis("-0001-12-31T23:59:59.999"),
        Some(-62_167_219_200_001),
    );
}

#[test]
fn truncates_fractional_seconds_and_preserves_leap_second_encoding() {
    let digits = "123456789";
    for (index, expected) in [100, 120, 123, 123, 123, 123, 123, 123, 123]
        .into_iter()
        .enumerate()
    {
        let fraction = &digits[..=index];
        let rfc = format!("1969-12-31T23:59:59.{fraction}Z");
        let naive = format!("1969-12-31 23:59:59.{fraction}");
        assert_eq!(parse_iso8601_millis(&rfc), Some(expected - 1000));
        assert_eq!(parse_date_millis(&rfc), Some(expected - 1000));
        assert_eq!(parse_iso8601_millis(&naive), Some(expected - 1000));
        assert_eq!(parse_date_millis(&naive), Some(expected - 1000));
    }
    for (text, expected) in [
        ("1970-01-01T00:00:00.123456789000000Z", 123),
        ("1969-12-31T23:59:60.500Z", 500),
        ("1970-01-01T08:00:60.500+08:00", 60_500),
        ("1969-12-31 23:59:60", 0),
    ] {
        assert_eq!(parse_iso8601_millis(text), Some(expected), "{text}");
        assert_eq!(parse_date_millis(text), Some(expected), "{text}");
    }
}

#[test]
fn validates_gregorian_dates_and_rejects_invalid_inputs() {
    for (text, expected) in [
        ("1900-02-28T00:00:00Z", -2_203_977_600_000),
        ("2000-02-29T00:00:00Z", 951_782_400_000),
        ("2024-02-29T00:00:00Z", 1_709_164_800_000),
        ("2100-03-01T00:00:00Z", 4_107_542_400_000),
    ] {
        assert_eq!(parse_iso8601_millis(text), Some(expected), "{text}");
        assert_eq!(parse_date_millis(text), Some(expected), "{text}");
    }
    for text in [
        "",
        "  ",
        "1900-02-29T12:00:00Z",
        "2100-02-29T12:00:00Z",
        "2023-02-29T12:00:00",
        "2024-02-30T12:00:00+0000",
        "2024-04-31",
        "1970-00-01T00:00:00Z",
        "1970-13-01T00:00:00Z",
        "1970-01-00T00:00:00Z",
        "1970-01-01T24:00:00Z",
        "1970-01-01T00:60:00Z",
        "1970-01-01T00:00:61Z",
        "1970-01-01T00:00:00+24:00",
        "1970-01-01T00:00:00-00:60",
        "1970-01-01T00:00:00+08",
        "1970-01-01T00:00+0800",
        "1970-01-01T00:00.01",
        "1970-01-01T00:00:00.Z",
        "1970-01-01T00:00:00,001Z",
        "1970-01-01T00:00:00Z ",
        "1970-01-01T00:00:00 ",
        "1970-01-01T00:00:00\n",
        "1970-01-01t00:00:00+0000",
        "1970-01-01T00:00:00💡",
        "+99999999999999999999-01-01T00:00:00",
        "-262144-01-01T00:00:00",
        "-262143-01-01T00:00:00+0001",
        "+262142-12-31T23:59:59-0001",
    ] {
        assert_eq!(parse_iso8601_millis(text), None, "{text}");
        assert_eq!(parse_date_millis(text), None, "{text}");
    }
}

#[test]
fn clamps_month_ends_and_checks_range() {
    for (year, month, day, amount, expected) in [
        (2024, 1, 31, 1, (2024, 2, 29)),
        (2023, 1, 31, 1, (2023, 2, 28)),
        (2024, 2, 29, 12, (2025, 2, 28)),
        (2024, 3, 31, 1, (2024, 4, 30)),
        (2023, 12, 31, 2, (2024, 2, 29)),
        (-1, 12, 31, 2, (0, 2, 29)),
        (0, 2, 29, 0, (0, 2, 29)),
    ] {
        assert_eq!(add_months_clamped(year, month, day, amount), Some(expected));
    }
    assert_eq!(add_months_clamped(2023, 2, 29, 1), None);
    assert_eq!(add_months_clamped(2024, 0, 1, 1), None);
    assert_eq!(add_months_clamped(262_142, 12, 31, 1), None);
    assert_eq!(add_months_clamped(2024, 1, 31, u32::MAX), None);
}

#[test]
fn rounds_weeks_relative_to_the_epoch_monday() {
    for monday in [-10 * DAY_MS, -3 * DAY_MS, 4 * DAY_MS, 11 * DAY_MS] {
        for day in 0..7 {
            let timestamp = monday + day * DAY_MS;
            assert_eq!(round_calendar(timestamp, 'w', 1, false), Some(monday));
            assert_eq!(
                round_calendar(timestamp, 'w', 1, true),
                Some(monday + 7 * DAY_MS)
            );
            assert_eq!(
                round_calendar(timestamp + DAY_MS - 1, 'w', 1, true),
                Some(monday + 7 * DAY_MS)
            );
        }
    }
    assert_eq!(round_calendar(0, 'w', 2, false), Some(-10 * DAY_MS));
    assert_eq!(round_calendar(0, 'w', 2, true), Some(4 * DAY_MS));
    assert_eq!(round_calendar(11 * DAY_MS, 'w', 2, true), Some(18 * DAY_MS));
}

#[test]
fn rounds_months_and_years_and_checks_overflow() {
    for (input, unit, amount, floor, next) in [
        ("2024-02-29", 'M', 1, "2024-02-01", "2024-03-01"),
        ("2024-01-01", 'M', 1, "2024-01-01", "2024-02-01"),
        ("2024-02-29", 'M', 3, "2024-01-01", "2024-04-01"),
        ("1969-12-31", 'y', 2, "1968-01-01", "1970-01-01"),
        ("-0001-12-31", 'y', 5, "-0005-01-01", "0000-01-01"),
        ("-0001-12-31", 'M', 3, "-0001-10-01", "0000-01-01"),
        ("2000-01-01", 'y', 1, "2000-01-01", "2001-01-01"),
    ] {
        let timestamp = parse_iso8601_millis(input).unwrap();
        assert_eq!(
            round_calendar(timestamp, unit, amount, false),
            parse_iso8601_millis(floor)
        );
        assert_eq!(
            round_calendar(timestamp, unit, amount, true),
            parse_iso8601_millis(next)
        );
    }
    for unit in ['w', 'M', 'y'] {
        assert_eq!(round_calendar(i64::MIN, unit, 1, false), None);
        assert_eq!(round_calendar(i64::MAX, unit, 1, true), None);
        assert_eq!(round_calendar(4 * DAY_MS, unit, i64::MAX, true), None);
        assert_eq!(round_calendar(0, unit, 0, false), None);
    }
}

#[test]
fn formats_legacy_date_and_time_with_custom_infixes() {
    assert_eq!(format_yymmdd(-1, "").as_deref(), Some("691231"));
    assert_eq!(format_yyyymmdd(-1, "-").as_deref(), Some("1969-12-31"));
    assert_eq!(
        format_ymdhms(-1, " ").as_deref(),
        Some("1969-12-31 23:59:59")
    );
    assert_eq!(format_yyyymmdd(0, "年").as_deref(), Some("1970年01年01"));
    assert_eq!(
        format_ymdhms(0, "[%% %Z %:z] ").as_deref(),
        Some("1970-01-01[% UTC +00:00] 00:00:00")
    );
    assert_eq!(
        format_ymdhms(-1, " [%G-W%V-%u %a %b %r %.3f %s] ").as_deref(),
        Some("1969-12-31 [1970-W01-3 Wed Dec 11:59:59 PM .999 -1] 23:59:59")
    );
    assert_eq!(format_yymmdd(i64::MAX, ""), None);
    assert_eq!(format_yyyymmdd(i64::MAX, "-"), None);
    assert_eq!(format_ymdhms(i64::MIN, " "), None);
}

#[test]
fn rejects_malformed_format_infixes() {
    let exchange = Exchange::new(None);
    let timestamp = Value::Int(0);
    for infix in ["%Q", "%", "文字%"] {
        assert_eq!(format_ymdhms(0, infix), None, "{infix}");
        assert_eq!(format_yyyymmdd(0, infix), None, "{infix}");
        assert_eq!(format_yymmdd(0, infix), None, "{infix}");
        let args = [Value::from(infix)];
        assert_eq!(exchange.ymd(timestamp.clone(), &args), Value::Null);
        assert_eq!(exchange.ymdhms(timestamp.clone(), &args), Value::Null);
        assert_eq!(exchange.yyyymmdd(timestamp.clone(), &args), Value::Null);
        assert_eq!(exchange.yymmdd(timestamp.clone(), &args), Value::Null);
    }
}

#[test]
fn public_date_helpers_preserve_format_and_parser_fallbacks() {
    let exchange = Exchange::new(None);
    let timestamp = Value::Int(-1);
    let rfc3339 = Value::from("1970-01-01T00:59:59.999+01:00");
    assert_eq!(exchange.parse8601(rfc3339.clone()), Some(-1));
    assert_eq!(exchange.parse_date(rfc3339, &[]), timestamp);
    let date_only = Value::from("1969-12-31");
    assert_eq!(exchange.parse8601(date_only.clone()), Some(-DAY_MS));
    assert_eq!(exchange.parse_date(date_only, &[]), Value::Null);
    let invalid = Value::from("2023-02-29T12:00:00💡");
    assert_eq!(exchange.parse8601(invalid.clone()), None);
    assert_eq!(exchange.parse_date(invalid, &[]), Value::Null);

    let iso = Value::from("1970-01-01T00:00:01.001Z");
    assert_eq!(exchange.iso8601(1001_i64), iso);
    assert_eq!(exchange.parse8601(iso), Some(1001));
    for out_of_range in [i64::MIN, -1, i64::MAX] {
        assert_eq!(exchange.iso8601(out_of_range), Value::Null);
    }
    assert_eq!(
        exchange.ymd(timestamp.clone(), &[]),
        Value::from("19691231")
    );
    assert_eq!(
        exchange.ymdhms(timestamp.clone(), &[]),
        Value::from("1969-12-31 23:59:59")
    );
    assert_eq!(
        exchange.yyyymmdd(timestamp.clone(), &[]),
        Value::from("1969-12-31")
    );
    assert_eq!(exchange.yymmdd(timestamp, &[]), Value::from("691231"));
}

#[test]
fn public_timeframe_rounding_handles_fixed_and_calendar_boundaries() {
    let exchange = Exchange::new(None);
    for (timeframe, seconds, boundary, next_boundary, previous, next) in [
        ("1s", 1, 0, 1000, -1000, 0),
        ("1m", 60, 0, 60_000, -60_000, 0),
        ("1h", 3600, 0, 3_600_000, -3_600_000, 0),
        ("1d", 86_400, 0, DAY_MS, -DAY_MS, 0),
        (
            "1w",
            604_800,
            4 * DAY_MS,
            11 * DAY_MS,
            -3 * DAY_MS,
            4 * DAY_MS,
        ),
        ("1M", 2_592_000, 31 * DAY_MS, 59 * DAY_MS, -31 * DAY_MS, 0),
        (
            "1y",
            31_536_000,
            365 * DAY_MS,
            730 * DAY_MS,
            -365 * DAY_MS,
            0,
        ),
    ] {
        assert_eq!(exchange.parse_timeframe(Value::from(timeframe)), seconds);
        for (timestamp, floor, up) in [(-1, previous, next), (boundary, boundary, next_boundary)] {
            assert_timeframe_rounding(&exchange, timeframe, timestamp, floor, up);
        }
    }
    assert_timeframe_rounding(&exchange, "1s", -1000, -1000, 0);
    assert_timeframe_rounding(&exchange, "1s", -1001, -2000, -1000);
    assert_timeframe_rounding(&exchange, "1d", -86_400_001, -2 * DAY_MS, -DAY_MS);
}

#[test]
fn public_timeframe_rounding_handles_extreme_timestamps() {
    let exchange = Exchange::new(None);
    let last_whole_second = 9_223_372_036_854_775_000;
    assert_timeframe_rounding(&exchange, "1s", i64::MIN, i64::MIN, -last_whole_second);
    assert_timeframe_rounding(&exchange, "1s", i64::MAX, last_whole_second, i64::MAX);
    for timeframe in ["1w", "1M", "1y"] {
        for timestamp in [i64::MIN, i64::MAX] {
            assert_timeframe_rounding(&exchange, timeframe, timestamp, timestamp, timestamp);
        }
    }
}

#[test]
fn public_timeframe_parsing_and_rounding_reject_invalid_periods() {
    let exchange = Exchange::new(None);
    for timeframe in ["1月", "1秒", "💡", "", "0s", "-1m", "9223372036854775807m"] {
        assert_eq!(
            exchange.parse_timeframe(Value::from(timeframe)),
            0,
            "{timeframe}"
        );
        assert_timeframe_rounding(&exchange, timeframe, 1234, 1234, 1234);
    }
    // The seconds fit in i64, but converting to milliseconds would overflow.
    let huge_seconds = "9223372036854775807s";
    assert_eq!(
        exchange.parse_timeframe(Value::from(huge_seconds)),
        i64::MAX
    );
    assert_timeframe_rounding(&exchange, huge_seconds, 1234, 1234, 1234);
}

fn assert_timeframe_rounding(
    exchange: &Exchange,
    timeframe: &str,
    timestamp: i64,
    floor: i64,
    up: i64,
) {
    for (direction, expected) in [(ROUND_DOWN, floor), (ROUND_UP, up)] {
        assert_eq!(
            exchange.round_timeframe(
                Value::from(timeframe),
                Value::Int(timestamp),
                Value::Int(direction)
            ),
            Value::Int(expected),
            "{timeframe}, timestamp {timestamp}, direction {direction}"
        );
    }
}

#[test]
fn order_book_constructor_keeps_its_negative_timestamp_rule() {
    for (timestamp, datetime) in [
        (-1, None),
        (0, Some("1970-01-01T00:00:00.000Z")),
        (i64::MAX, None),
    ] {
        let snapshot = Value::Map(
            [("timestamp".into(), Value::Int(timestamp))]
                .into_iter()
                .collect(),
        );
        let book = OrderBook::new(snapshot, Value::Null);
        let actual = get_value(&book, &Value::Str("datetime".into()));
        let expected = datetime.map_or(Value::Null, |s| Value::Str(s.into()));
        assert_eq!(actual, expected);
    }
}

#[test]
fn order_book_reset_formats_a_negative_timestamp() {
    let mut book = OrderBook::new(Value::Null, Value::Null);
    let snapshot = Value::Map([("timestamp".into(), Value::Int(-1))].into_iter().collect());
    book.reset(snapshot);
    assert_eq!(book.book_field("timestamp"), Value::Int(-1));
    assert_eq!(
        book.book_field("datetime"),
        Value::from("1969-12-31T23:59:59.999Z")
    );
}
