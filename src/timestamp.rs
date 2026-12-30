//! The timestamps the server sends, read as supabase-swift's `String.date`
//! reads them, and the times a filter compares, written as its `Date` writes
//! them, with no date dependency.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The time `text` names, in the forms supabase-swift's `String.date`
/// accepts: `YYYY-MM-DDTHH:MM:SS`, with an optional fraction of a second and
/// an optional UTC offset `Z`, `±HH:MM`, `±HHMM` or `±HH`, or a day
/// `YYYY-MM-DD` alone, read as midnight UTC. A time without an offset is in
/// UTC. A fraction keeps its first nine digits. `None` for any other text,
/// a date or time out of range, or a time this platform cannot hold.
pub(crate) fn parse(text: &str) -> Option<SystemTime> {
    let bytes = text.as_bytes();
    let (date, rest) = bytes.split_at_checked(10)?;
    let days = days(date)?;
    let (seconds, nanos, offset) = match rest {
        [] => (0, 0, 0),
        [b'T', time @ ..] => time_of_day(time)?,
        _ => return None,
    };
    let total = (i128::from(days) * 86_400 + i128::from(seconds) - i128::from(offset))
        * 1_000_000_000
        + i128::from(nanos);
    let since_epoch = |nanos: i128| {
        let nanos = u128::try_from(nanos).ok()?;
        Some(Duration::new(
            u64::try_from(nanos / 1_000_000_000).ok()?,
            u32::try_from(nanos % 1_000_000_000).ok()?,
        ))
    };
    if total >= 0 {
        UNIX_EPOCH.checked_add(since_epoch(total)?)
    } else {
        UNIX_EPOCH.checked_sub(since_epoch(-total)?)
    }
}

/// The number of days from the Unix epoch to the day `date`, written
/// `YYYY-MM-DD`. `None` when it is not a day of the calendar.
fn days(date: &[u8]) -> Option<i64> {
    let [y1, y2, y3, y4, b'-', m1, m2, b'-', d1, d2] = *date else {
        return None;
    };
    let year = i64::from(number(&[y1, y2, y3, y4])?);
    let month = number(&[m1, m2])?;
    let day = number(&[d1, d2])?;
    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return None;
    }
    Some(days_from_civil(year, month, day))
}

/// The seconds since midnight, the nanoseconds and the UTC offset in
/// seconds of `time`, written `HH:MM:SS`, then an optional fraction and an
/// optional offset. `None` when it is not a time of day.
fn time_of_day(time: &[u8]) -> Option<(u32, u32, i32)> {
    let [h1, h2, b':', mi1, mi2, b':', s1, s2, ref rest @ ..] = *time else {
        return None;
    };
    let hour = number(&[h1, h2])?;
    let minute = number(&[mi1, mi2])?;
    let second = number(&[s1, s2])?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let (nanos, rest) = match rest {
        [b'.', fraction @ ..] => {
            let digits = fraction
                .iter()
                .take_while(|byte| byte.is_ascii_digit())
                .count();
            if digits == 0 {
                return None;
            }
            let (fraction, rest) = fraction.split_at(digits);
            (nanoseconds(fraction), rest)
        }
        rest => (0, rest),
    };
    Some((hour * 3600 + minute * 60 + second, nanos, offset(rest)?))
}

/// The nanoseconds of the fraction digits `fraction`, from its first nine
/// digits.
fn nanoseconds(fraction: &[u8]) -> u32 {
    (0..9).fold(0, |nanos, index| {
        nanos * 10
            + fraction
                .get(index)
                .map_or(0, |digit| u32::from(digit - b'0'))
    })
}

/// The UTC offset in seconds that `offset` writes: none, `Z`, `±HH:MM`,
/// `±HHMM` or `±HH`. `None` for any other text.
fn offset(offset: &[u8]) -> Option<i32> {
    let (sign, digits) = match offset {
        [] | [b'Z'] => return Some(0),
        [b'+', digits @ ..] => (1, digits),
        [b'-', digits @ ..] => (-1, digits),
        _ => return None,
    };
    let (hours, minutes) = match *digits {
        [h1, h2] => (number(&[h1, h2])?, 0),
        [h1, h2, m1, m2] | [h1, h2, b':', m1, m2] => (number(&[h1, h2])?, number(&[m1, m2])?),
        _ => return None,
    };
    if hours > 23 || minutes > 59 {
        return None;
    }
    let seconds = i32::try_from(hours * 3600 + minutes * 60).ok()?;
    Some(sign * seconds)
}

/// The number that the ASCII digits `digits` write. `None` when one is not
/// a digit.
fn number(digits: &[u8]) -> Option<u32> {
    digits.iter().try_fold(0, |number, digit| {
        digit
            .is_ascii_digit()
            .then(|| number * 10 + u32::from(digit - b'0'))
    })
}

/// The number of days of `month` in `year`.
fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// The number of days from the Unix epoch to the day `day` of `month` in
/// `year`, in the proleptic Gregorian calendar, by Howard Hinnant's
/// `days_from_civil`.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month_from_march = i64::from((month + 9) % 12);
    let day_of_year = (153 * month_from_march + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// `time` in UTC with milliseconds, such as `2025-01-21T13:26:25.000Z`, as
/// supabase-swift's `ISO8601DateFormatter` with fractional seconds writes it.
/// The digits below a millisecond are dropped toward the past, so a time
/// before the epoch keeps its second: half a second before it is
/// `1969-12-31T23:59:59.500Z`.
pub(crate) fn format(time: SystemTime) -> String {
    let nanos = match time.duration_since(UNIX_EPOCH) {
        Ok(after) => nanos_of(after),
        Err(before) => -nanos_of(before.duration()),
    };
    let millis = nanos.div_euclid(1_000_000);
    let seconds = millis.div_euclid(1000);
    let days = i64::try_from(seconds.div_euclid(86_400))
        .expect("the days of a duration in seconds fit in an i64");
    let second_of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        second_of_day / 3600,
        second_of_day / 60 % 60,
        second_of_day % 60,
        millis.rem_euclid(1000)
    )
}

/// The nanoseconds of `duration`.
fn nanos_of(duration: Duration) -> i128 {
    i128::try_from(duration.as_nanos()).expect("the nanoseconds of a duration fit in an i128")
}

/// The year, month and day of `days` after 1970-01-01 in the proleptic
/// Gregorian calendar, the inverse of [`days_from_civil`], after Howard
/// Hinnant's `civil_from_days`.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = u32::try_from(day_of_year - (153 * month_from_march + 2) / 5 + 1)
        .expect("a day of the month is between 1 and 31");
    let month = u32::try_from(if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    })
    .expect("a month is between 1 and 12");
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use super::*;

    /// The time `seconds` and `nanos` after the Unix epoch.
    fn at(seconds: u64, nanos: u32) -> Option<SystemTime> {
        Some(UNIX_EPOCH + Duration::new(seconds, nanos))
    }

    #[test]
    fn reads_the_forms_supabase_swift_reads() {
        let times = [
            "2024-01-02T03:04:05.123456+00:00",
            "2024-01-02T03:04:05+02:00",
            "2024-01-02T03:04:05+0200",
            "2024-01-02T03:04:05+02",
            "2024-01-02T03:04:05Z",
            "2024-01-02T03:04:05.123456",
            "2024-01-02T03:04:05",
            "2024-01-02",
        ]
        .map(parse);
        assert_eq!(
            times,
            [
                at(1_704_164_645, 123_456_000),
                at(1_704_157_445, 0),
                at(1_704_157_445, 0),
                at(1_704_157_445, 0),
                at(1_704_164_645, 0),
                at(1_704_164_645, 123_456_000),
                at(1_704_164_645, 0),
                at(1_704_153_600, 0),
            ],
            "{times:?}"
        );
    }

    #[test]
    fn reads_the_commit_timestamp_the_server_sends() {
        let time = parse("2024-08-25T17:00:19.009Z");
        assert_eq!(time, at(1_724_605_219, 9_000_000), "{time:?}");
    }

    #[test]
    fn reads_a_negative_offset_and_one_with_minutes() {
        let times = ["2024-01-02T03:04:05-05:30", "2024-01-02T03:04:05-0530"].map(parse);
        let expected = at(1_704_164_645 + 5 * 3600 + 30 * 60, 0);
        assert_eq!(times, [expected, expected], "{times:?}");
    }

    #[test]
    fn reads_the_largest_offset() {
        let time = parse("2024-01-02T03:04:05+23:59");
        assert_eq!(time, at(1_704_164_645 - 23 * 3600 - 59 * 60, 0), "{time:?}");
    }

    #[test]
    fn reads_a_fraction_to_the_nanosecond_and_drops_the_digits_after() {
        let times = [
            "2024-01-02T03:04:05.1Z",
            "2024-01-02T03:04:05.123456789Z",
            "2024-01-02T03:04:05.1234567891Z",
        ]
        .map(parse);
        assert_eq!(
            times,
            [
                at(1_704_164_645, 100_000_000),
                at(1_704_164_645, 123_456_789),
                at(1_704_164_645, 123_456_789),
            ],
            "{times:?}"
        );
    }

    #[test]
    fn reads_the_epoch_and_the_last_second_of_a_year() {
        let times = ["1970-01-01T00:00:00Z", "2024-12-31T23:59:59Z"].map(parse);
        assert_eq!(times, [at(0, 0), at(1_735_689_599, 0)], "{times:?}");
    }

    #[test]
    fn reads_the_last_day_of_each_month() {
        let days = [
            "2023-01-31",
            "2023-02-28",
            "2024-02-29",
            "2000-02-29",
            "2023-03-31",
            "2023-04-30",
            "2023-05-31",
            "2023-06-30",
            "2023-07-31",
            "2023-08-31",
            "2023-09-30",
            "2023-10-31",
            "2023-11-30",
            "2023-12-31",
        ]
        .map(|day| parse(day).is_some());
        assert_eq!(days, [true; 14], "{days:?}");
    }

    #[test]
    fn rejects_a_day_past_the_end_of_its_month() {
        let days = [
            "2023-01-32",
            "2023-02-29",
            "1900-02-29",
            "2024-02-30",
            "2023-04-31",
            "2023-06-31",
            "2023-09-31",
            "2023-11-31",
            "2023-12-32",
        ]
        .map(parse);
        assert_eq!(days, [None; 9], "{days:?}");
    }

    #[test]
    fn rejects_a_text_that_is_not_a_time() {
        let times = [
            "",
            "not a date",
            "2024-13-45",
            "2024-00-10",
            "2024-01-00",
            "2024/01/15",
            "15-01-2024",
            "2024-1-15",
            "2024-01-15 10:30:45",
            "2024-01-02 03:04:05.123456+00",
            "2024-01-15T",
            "2024-01-15T10:30",
            "2024-01-15T24:00:00",
            "2024-01-15T10:60:00",
            "2024-01-15T10:30:60",
            "2024-01-15T10:30:45.",
            "2024-01-15T10:30:45.5x",
            "2024-01-15T10:30:45z",
            "2024-01-15T10:30:45+2",
            "2024-01-15T10:30:45+020",
            "2024-01-15T10:30:45+02:0",
            "2024-01-15T10:30:45+24:00",
            "2024-01-15T10:30:45+02:60",
            "2024-01-15T10:30:45+0a",
            "2024-01-15T10:30:45Z ",
            "2024-01-15x",
            "２０２４-01-15",
        ]
        .map(parse);
        assert_eq!(times, [None; 27], "{times:?}");
    }

    #[test]
    fn rejects_a_day_with_a_letter_in_its_digits() {
        let days = ["2a24-01-15", "2024-0a-15", "2024-01-1a"].map(parse);
        assert_eq!(days, [None; 3], "{days:?}");
    }

    // On wasm32 a `SystemTime` cannot be before the Unix epoch.
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn reads_a_time_before_the_epoch() {
        let time = parse("1969-12-31T23:59:59.5Z");
        assert_eq!(
            time,
            Some(UNIX_EPOCH - Duration::from_millis(500)),
            "{time:?}"
        );
    }

    // On wasm32 a `SystemTime` cannot be before the Unix epoch.
    #[cfg(target_arch = "wasm32")]
    #[test]
    fn does_not_read_a_time_before_the_epoch() {
        let time = parse("1969-12-31T23:59:59.5Z");
        assert_eq!(time, None, "{time:?}");
    }

    #[test]
    fn writes_the_times_supabase_swift_writes() {
        let times = [
            format(UNIX_EPOCH + Duration::from_secs(1_737_465_985)),
            format(UNIX_EPOCH),
        ];
        assert_eq!(
            times,
            ["2025-01-21T13:26:25.000Z", "1970-01-01T00:00:00.000Z"],
            "{times:?}"
        );
    }

    #[test]
    fn drops_the_digits_below_a_millisecond() {
        let time = format(UNIX_EPOCH + Duration::new(1_737_465_985, 123_999_999));
        assert_eq!(time, "2025-01-21T13:26:25.123Z", "{time:?}");
    }

    #[test]
    fn writes_the_last_moment_of_a_leap_day_and_of_a_year() {
        let times = [
            "2024-02-29T23:59:59.999Z",
            "2000-02-29T12:00:00.000Z",
            "1999-12-31T23:59:59.999Z",
            "2100-03-01T00:00:00.001Z",
            "9999-12-31T23:59:59.999Z",
        ];
        let written = times.map(|time| format(parse(time).unwrap()));
        assert_eq!(written, times, "{written:?}");
    }

    #[test]
    fn writes_the_first_day_of_every_month_as_it_reads_it() {
        let times = (1..=12)
            .map(|month| std::format!("2023-{month:02}-01T00:00:00.000Z"))
            .collect::<Vec<_>>();
        let written = times
            .iter()
            .map(|time| format(parse(time).unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(written, times, "{written:?}");
    }

    // On wasm32 a `SystemTime` cannot be before the Unix epoch.
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn writes_a_time_before_the_epoch_toward_the_past() {
        let times = [
            format(UNIX_EPOCH - Duration::from_millis(500)),
            format(UNIX_EPOCH - Duration::from_nanos(1)),
            format(UNIX_EPOCH - Duration::from_secs(86_400 * 365)),
        ];
        assert_eq!(
            times,
            [
                "1969-12-31T23:59:59.500Z",
                "1969-12-31T23:59:59.999Z",
                "1969-01-01T00:00:00.000Z",
            ],
            "{times:?}"
        );
    }
}
