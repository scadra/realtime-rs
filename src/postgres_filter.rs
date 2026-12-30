//! The typed filter of a `postgres_changes` stream, as supabase-swift's
//! `RealtimePostgresFilter.swift` and `RealtimePostgresFilterValue.swift`.

use std::{collections::HashSet, time::SystemTime};

use crate::timestamp;

/// A filter of the rows whose changes a
/// [`PostgresChanges`](crate::PostgresChanges) stream receives, as
/// supabase-swift's `RealtimePostgresFilter`.
///
/// A filter is a `column=operator.value` condition that the server
/// evaluates, such as `id=eq.1`. A value that holds `,`, `(`, `)`, `"` or
/// `\`, or has whitespace at either end, is double-quoted and escaped as
/// PostgREST does, so that the server's filter parser reads it whole. A
/// filter turns into the string that
/// [`PostgresChangesOptions::filter`](crate::PostgresChangesOptions::filter)
/// takes.
///
/// [`RealtimePostgresFilter::not`] negates one condition with the `not.`
/// prefix: `RealtimePostgresFilter::not(RealtimePostgresFilter::eq("id", 1))`
/// is `id=not.eq.1`.
///
/// # Example
///
/// ```
/// use supabase_realtime::{PostgresChangesOptions, RealtimePostgresFilter};
///
/// let filter = RealtimePostgresFilter::eq("id", "1");
/// assert_eq!(String::from(filter.clone()), "id=eq.1");
/// let options = PostgresChangesOptions::new().table("todos").filter(filter);
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RealtimePostgresFilter {
    repr: Repr,
}

/// The shape of a [`RealtimePostgresFilter`].
#[derive(Clone, Debug, PartialEq, Eq)]
enum Repr {
    /// One condition: `column`, then `=`, then `expr`, such as `eq.1`.
    Condition { column: String, expr: String },
    /// A negated condition: `column`, then `=not.`, then `expr`.
    Not { column: String, expr: String },
    /// Filters that all hold, joined by `,`.
    And(Vec<RealtimePostgresFilter>),
}

impl RealtimePostgresFilter {
    /// Matches the rows whose `column` equals `value`: `column=eq.value`.
    pub fn eq<C, V>(column: C, value: V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter::condition(column, "eq", &value)
    }

    /// Matches the rows whose `column` does not equal `value`:
    /// `column=neq.value`.
    pub fn neq<C, V>(column: C, value: V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter::condition(column, "neq", &value)
    }

    /// Matches the rows whose `column` is greater than `value`:
    /// `column=gt.value`.
    pub fn gt<C, V>(column: C, value: V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter::condition(column, "gt", &value)
    }

    /// Matches the rows whose `column` is greater than or equal to `value`:
    /// `column=gte.value`.
    pub fn gte<C, V>(column: C, value: V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter::condition(column, "gte", &value)
    }

    /// Matches the rows whose `column` is less than `value`:
    /// `column=lt.value`.
    pub fn lt<C, V>(column: C, value: V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter::condition(column, "lt", &value)
    }

    /// Matches the rows whose `column` is less than or equal to `value`:
    /// `column=lte.value`.
    pub fn lte<C, V>(column: C, value: V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter::condition(column, "lte", &value)
    }

    /// Matches the rows whose `column` is distinct from `value`, an
    /// inequality that treats null as a value: `column=isdistinct.value`.
    pub fn is_distinct<C, V>(column: C, value: V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter::condition(column, "isdistinct", &value)
    }

    /// Matches the rows whose `column` matches the case-sensitive pattern
    /// `value`: `column=like.value`.
    pub fn like<C, V>(column: C, value: V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter::condition(column, "like", &value)
    }

    /// Matches the rows whose `column` matches the case-insensitive pattern
    /// `value`: `column=ilike.value`.
    pub fn ilike<C, V>(column: C, value: V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter::condition(column, "ilike", &value)
    }

    /// Matches the rows whose `column` matches the POSIX regular expression
    /// `value`: `column=match.value`. The name ends in `_` because `match` is
    /// a keyword, as `in_` does in postgrest-rs.
    pub fn match_<C, V>(column: C, value: V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter::condition(column, "match", &value)
    }

    /// Matches the rows whose `column` matches the case-insensitive POSIX
    /// regular expression `value`: `column=imatch.value`.
    pub fn imatch<C, V>(column: C, value: V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter::condition(column, "imatch", &value)
    }

    /// Matches the rows whose `column` is one of `values`:
    /// `column=in.(a,b)`. A value that comes again is left out, so each
    /// one is in the list once, in the order of its first time.
    pub fn in_<C, I, V>(column: C, values: I) -> RealtimePostgresFilter
    where
        C: Into<String>,
        I: IntoIterator<Item = V>,
        V: RealtimePostgresFilterValue,
    {
        let mut seen = HashSet::new();
        let items = values
            .into_iter()
            .map(|value| value.realtime_filter_value())
            .filter(|value| seen.insert(value.clone()))
            .map(|value| escape_in_list_element(&value))
            .collect::<Vec<_>>();
        RealtimePostgresFilter {
            repr: Repr::Condition {
                column: column.into(),
                expr: format!("in.({})", items.join(",")),
            },
        }
    }

    /// Matches the rows whose `column` `IS` `value`, as the SQL check:
    /// `column=is.null`. The value is never quoted.
    pub fn is<C>(column: C, value: RealtimePostgresIsValue) -> RealtimePostgresFilter
    where
        C: Into<String>,
    {
        RealtimePostgresFilter {
            repr: Repr::Condition {
                column: column.into(),
                expr: format!("is.{}", value.as_str()),
            },
        }
    }

    /// Negates the condition `filter` with the `not.` prefix:
    /// `column=not.operator.value`. Only one condition can be negated: the
    /// negation of a negated condition, or of a
    /// [`RealtimePostgresFilter::and`], logs a warning and is that filter
    /// itself, as in supabase-swift.
    #[expect(
        clippy::should_implement_trait,
        reason = "supabase-swift's RealtimePostgresFilter.not"
    )]
    pub fn not(filter: RealtimePostgresFilter) -> RealtimePostgresFilter {
        match filter.repr {
            Repr::Condition { column, expr } => RealtimePostgresFilter {
                repr: Repr::Not { column, expr },
            },
            Repr::Not { .. } | Repr::And(_) => {
                tracing::warn!(
                    "RealtimePostgresFilter::not can only negate a single condition, not \
                     `not`/`and`."
                );
                filter
            }
        }
    }

    /// Matches the rows that every one of `filters` matches, as a logical
    /// `AND`: the conditions joined by `,`, such as
    /// `amount=gt.100,status=in.(open,pending)`. The server reads them as
    /// one filter of the stream. An `and` of no filter renders nothing,
    /// which the server reads as no filter, as in supabase-swift.
    pub fn and<I>(filters: I) -> RealtimePostgresFilter
    where
        I: IntoIterator<Item = RealtimePostgresFilter>,
    {
        RealtimePostgresFilter {
            repr: Repr::And(filters.into_iter().collect()),
        }
    }

    /// The condition `column=operator.value`.
    fn condition<C, V>(column: C, operator: &str, value: &V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter {
            repr: Repr::Condition {
                column: column.into(),
                expr: format!(
                    "{operator}.{}",
                    escape_filter_value(&value.realtime_filter_value())
                ),
            },
        }
    }
}

impl From<RealtimePostgresFilter> for String {
    /// Renders the filter in the server's grammar, as supabase-swift's
    /// `RealtimePostgresFilter.value`.
    fn from(filter: RealtimePostgresFilter) -> String {
        match filter.repr {
            Repr::Condition { column, expr } => format!("{column}={expr}"),
            Repr::Not { column, expr } => format!("{column}=not.{expr}"),
            Repr::And(filters) => filters
                .into_iter()
                .map(String::from)
                .collect::<Vec<_>>()
                .join(","),
        }
    }
}

/// The characters that make a filter value need quotes, as supabase-swift's
/// `postgrestReservedCharacters`.
const RESERVED_CHARACTERS: [char; 5] = [',', '(', ')', '"', '\\'];

/// Escapes `raw` for the server's filter parser, as supabase-swift's
/// `escapePostgRESTFilterValue`: a value that holds a reserved character or
/// has whitespace at either end is double-quoted, with `\` and `"` escaped by
/// a backslash.
fn escape_filter_value(raw: &str) -> String {
    if needs_filter_quotes(raw) {
        quoted(raw)
    } else {
        raw.to_owned()
    }
}

/// Whether `raw` needs quotes as a filter value: it holds a reserved
/// character or has whitespace at either end, as supabase-swift's
/// `postgrestFilterValueNeedsQuoting`.
fn needs_filter_quotes(raw: &str) -> bool {
    raw.contains(RESERVED_CHARACTERS) || raw.trim() != raw
}

/// The characters that make an element of an array literal need quotes, as
/// supabase-swift's `postgrestArrayLiteralReservedCharacters`.
const ARRAY_LITERAL_RESERVED_CHARACTERS: [char; 5] = [',', '{', '}', '"', '\\'];

/// Escapes `raw` as an element of an `in` list, as supabase-swift's
/// `escapePostgRESTInListElement`. The server turns the list into a
/// Postgres array literal as it is, so an element is quoted when it needs
/// quotes as a filter value or as an element of an array literal: when it
/// is empty, is `NULL` in any case, or holds `{` or `}`.
fn escape_in_list_element(raw: &str) -> String {
    let unsafe_in_an_array = raw.is_empty()
        || raw.eq_ignore_ascii_case("NULL")
        || raw.contains(ARRAY_LITERAL_RESERVED_CHARACTERS)
        || raw.trim() != raw;
    if needs_filter_quotes(raw) || unsafe_in_an_array {
        quoted(raw)
    } else {
        raw.to_owned()
    }
}

/// `raw` in double quotes, with `\` and `"` escaped by a backslash, as
/// supabase-swift's `postgrestQuoted`. A filter value and an element of a
/// Postgres array literal read these escapes the same way.
fn quoted(raw: &str) -> String {
    let escaped = raw.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

/// The value of a [`RealtimePostgresFilter::is`] condition, as
/// supabase-swift's `RealtimePostgresIsValue`: the SQL check
/// `column IS NULL`, `TRUE`, `FALSE` or `UNKNOWN`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RealtimePostgresIsValue {
    /// `IS NULL`.
    Null,
    /// `IS TRUE`.
    True,
    /// `IS FALSE`.
    False,
    /// `IS UNKNOWN`.
    Unknown,
}

impl RealtimePostgresIsValue {
    /// The value as the filter writes it, such as `"null"`.
    fn as_str(self) -> &'static str {
        match self {
            RealtimePostgresIsValue::Null => "null",
            RealtimePostgresIsValue::True => "true",
            RealtimePostgresIsValue::False => "false",
            RealtimePostgresIsValue::Unknown => "unknown",
        }
    }
}

/// A value that a [`RealtimePostgresFilter`] compares a column with, as
/// supabase-swift's `RealtimePostgresFilterValue`.
///
/// Implement it for a type of the app by returning the value's text.
pub trait RealtimePostgresFilterValue {
    /// The value as it appears in the filter, before the filter quotes and
    /// escapes it.
    fn realtime_filter_value(&self) -> String;
}

impl RealtimePostgresFilterValue for str {
    /// The string itself.
    fn realtime_filter_value(&self) -> String {
        self.to_owned()
    }
}

impl RealtimePostgresFilterValue for String {
    /// The string itself.
    fn realtime_filter_value(&self) -> String {
        self.clone()
    }
}

/// Implements [`RealtimePostgresFilterValue`] for integer types, as
/// supabase-swift's `Int`.
macro_rules! decimal_filter_value {
    ($($integer:ty),*) => {
        $(
            impl RealtimePostgresFilterValue for $integer {
                /// The decimal representation.
                fn realtime_filter_value(&self) -> String {
                    self.to_string()
                }
            }
        )*
    };
}

decimal_filter_value!(
    i8, i16, i32, i64, i128, isize, u8, u16, u32, u64, u128, usize
);

impl RealtimePostgresFilterValue for f64 {
    /// The shortest decimal that reads back as the same number, as `Debug`
    /// writes it: `1.5`, `100.0`, `1e16`.
    fn realtime_filter_value(&self) -> String {
        format!("{self:?}")
    }
}

impl RealtimePostgresFilterValue for f32 {
    /// The shortest decimal that reads back as the same number, as `Debug`
    /// writes it: `1.5`, `100.0`, `1e16`.
    fn realtime_filter_value(&self) -> String {
        format!("{self:?}")
    }
}

impl RealtimePostgresFilterValue for SystemTime {
    /// The time in UTC with milliseconds, such as
    /// `2024-01-15T12:00:00.000Z`, as supabase-swift's `Date`, for a
    /// `timestamptz` column. The digits below a millisecond are dropped.
    fn realtime_filter_value(&self) -> String {
        timestamp::format(*self)
    }
}

impl RealtimePostgresFilterValue for bool {
    /// `"true"` or `"false"`.
    fn realtime_filter_value(&self) -> String {
        self.to_string()
    }
}

impl<T> RealtimePostgresFilterValue for &T
where
    T: RealtimePostgresFilterValue + ?Sized,
{
    /// The value of what the reference points to.
    fn realtime_filter_value(&self) -> String {
        (**self).realtime_filter_value()
    }
}

#[cfg(test)]
mod tests {
    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use super::*;

    /// The string `filter` renders.
    fn rendered(filter: RealtimePostgresFilter) -> String {
        String::from(filter)
    }

    #[test]
    fn renders_an_eq_condition() {
        let filter = rendered(RealtimePostgresFilter::eq("column", "value"));
        assert_eq!(filter, "column=eq.value", "{filter:?}");
    }

    #[test]
    fn takes_an_owned_string_as_its_value() {
        let filter = rendered(RealtimePostgresFilter::eq("column", String::from("value")));
        assert_eq!(filter, "column=eq.value", "{filter:?}");
    }

    #[test]
    fn renders_a_neq_condition() {
        let filter = rendered(RealtimePostgresFilter::neq("column", "value"));
        assert_eq!(filter, "column=neq.value", "{filter:?}");
    }

    #[test]
    fn renders_a_gt_condition() {
        let filter = rendered(RealtimePostgresFilter::gt("column", "value"));
        assert_eq!(filter, "column=gt.value", "{filter:?}");
    }

    #[test]
    fn renders_a_gte_condition() {
        let filter = rendered(RealtimePostgresFilter::gte("column", "value"));
        assert_eq!(filter, "column=gte.value", "{filter:?}");
    }

    #[test]
    fn renders_an_lt_condition() {
        let filter = rendered(RealtimePostgresFilter::lt("column", "value"));
        assert_eq!(filter, "column=lt.value", "{filter:?}");
    }

    #[test]
    fn renders_an_lte_condition() {
        let filter = rendered(RealtimePostgresFilter::lte("column", "value"));
        assert_eq!(filter, "column=lte.value", "{filter:?}");
    }

    #[test]
    fn renders_an_isdistinct_condition() {
        let filter = rendered(RealtimePostgresFilter::is_distinct("value", 1));
        assert_eq!(filter, "value=isdistinct.1", "{filter:?}");
    }

    #[test]
    fn renders_a_like_condition() {
        let filter = rendered(RealtimePostgresFilter::like("title", "%foo%"));
        assert_eq!(filter, "title=like.%foo%", "{filter:?}");
    }

    #[test]
    fn renders_an_ilike_condition() {
        let filter = rendered(RealtimePostgresFilter::ilike("title", "%foo%"));
        assert_eq!(filter, "title=ilike.%foo%", "{filter:?}");
    }

    #[test]
    fn renders_a_match_condition() {
        let filter = rendered(RealtimePostgresFilter::match_("title", "^foo"));
        assert_eq!(filter, "title=match.^foo", "{filter:?}");
    }

    #[test]
    fn renders_an_imatch_condition() {
        let filter = rendered(RealtimePostgresFilter::imatch("title", "^foo"));
        assert_eq!(filter, "title=imatch.^foo", "{filter:?}");
    }

    #[test]
    fn writes_the_values_of_the_standard_types_as_supabase_swift() {
        let values = [
            42.realtime_filter_value(),
            1.5.realtime_filter_value(),
            true.realtime_filter_value(),
            "a".realtime_filter_value(),
        ];
        assert_eq!(values, ["42", "1.5", "true", "a"], "{values:?}");
    }

    #[test]
    fn writes_every_integer_type_in_decimal() {
        let values = [
            (-8_i8).realtime_filter_value(),
            (-16_i16).realtime_filter_value(),
            (-32_i32).realtime_filter_value(),
            i64::MIN.realtime_filter_value(),
            i128::MAX.realtime_filter_value(),
            (-1_isize).realtime_filter_value(),
            u8::MAX.realtime_filter_value(),
            16_u16.realtime_filter_value(),
            32_u32.realtime_filter_value(),
            u64::MAX.realtime_filter_value(),
            128_u128.realtime_filter_value(),
            7_usize.realtime_filter_value(),
        ];
        assert_eq!(
            values,
            [
                "-8",
                "-16",
                "-32",
                "-9223372036854775808",
                "170141183460469231731687303715884105727",
                "-1",
                "255",
                "16",
                "32",
                "18446744073709551615",
                "128",
                "7",
            ],
            "{values:?}"
        );
    }

    #[test]
    fn writes_a_whole_float_with_its_fraction() {
        let values = [
            100.0_f64.realtime_filter_value(),
            (-0.25_f64).realtime_filter_value(),
            2.0_f32.realtime_filter_value(),
            1.5_f32.realtime_filter_value(),
        ];
        assert_eq!(values, ["100.0", "-0.25", "2.0", "1.5"], "{values:?}");
    }

    #[test]
    fn writes_false_as_false() {
        let value = false.realtime_filter_value();
        assert_eq!(value, "false", "{value:?}");
    }

    #[test]
    fn renders_each_is_condition() {
        let filters = [
            rendered(RealtimePostgresFilter::is(
                "deleted_at",
                RealtimePostgresIsValue::Null,
            )),
            rendered(RealtimePostgresFilter::is(
                "active",
                RealtimePostgresIsValue::True,
            )),
            rendered(RealtimePostgresFilter::is(
                "active",
                RealtimePostgresIsValue::False,
            )),
            rendered(RealtimePostgresFilter::is(
                "state",
                RealtimePostgresIsValue::Unknown,
            )),
        ];
        assert_eq!(
            filters,
            [
                "deleted_at=is.null",
                "active=is.true",
                "active=is.false",
                "state=is.unknown",
            ],
            "{filters:?}"
        );
    }

    #[test]
    fn quotes_a_value_that_holds_a_reserved_character_or_edge_whitespace() {
        let filters = [
            rendered(RealtimePostgresFilter::eq("name", "a,b")),
            rendered(RealtimePostgresFilter::eq("name", "a(b)")),
            rendered(RealtimePostgresFilter::eq("name", " a")),
            rendered(RealtimePostgresFilter::eq("name", "a\n")),
        ];
        assert_eq!(
            filters,
            [
                r#"name=eq."a,b""#,
                r#"name=eq."a(b)""#,
                r#"name=eq." a""#,
                "name=eq.\"a\n\"",
            ],
            "{filters:?}"
        );
    }

    #[test]
    fn escapes_the_quotes_and_backslashes_of_a_quoted_value() {
        let filter = rendered(RealtimePostgresFilter::eq("name", r#"a"b\c"#));
        assert_eq!(filter, r#"name=eq."a\"b\\c""#, "{filter:?}");
    }

    #[test]
    fn quotes_a_value_that_holds_a_single_reserved_character() {
        let filters = [
            rendered(RealtimePostgresFilter::eq("name", "a(b")),
            rendered(RealtimePostgresFilter::eq("name", "a)")),
            rendered(RealtimePostgresFilter::eq("name", r#"a"b"#)),
            rendered(RealtimePostgresFilter::eq("name", r"a\b")),
            rendered(RealtimePostgresFilter::eq("name", "a ")),
        ];
        assert_eq!(
            filters,
            [
                r#"name=eq."a(b""#,
                r#"name=eq."a)""#,
                r#"name=eq."a\"b""#,
                r#"name=eq."a\\b""#,
                r#"name=eq."a ""#,
            ],
            "{filters:?}"
        );
    }

    #[test]
    fn leaves_a_value_with_inner_whitespace_unquoted() {
        let filter = rendered(RealtimePostgresFilter::eq("name", "a b"));
        assert_eq!(filter, "name=eq.a b", "{filter:?}");
    }

    #[test]
    fn renders_an_in_condition() {
        let filter = rendered(RealtimePostgresFilter::in_("column", ["value1", "value2"]));
        assert_eq!(filter, "column=in.(value1,value2)", "{filter:?}");
    }

    #[test]
    fn leaves_out_the_values_of_an_in_condition_that_come_again() {
        let filter = rendered(RealtimePostgresFilter::in_("status", ["a", "b", "a"]));
        assert_eq!(filter, "status=in.(a,b)", "{filter:?}");
    }

    #[test]
    fn quotes_an_element_of_an_in_condition_that_holds_a_reserved_character() {
        let filter = rendered(RealtimePostgresFilter::in_("tag", ["a,b", "c"]));
        assert_eq!(filter, r#"tag=in.("a,b",c)"#, "{filter:?}");
    }

    #[test]
    fn quotes_an_element_of_an_in_condition_that_an_array_literal_cannot_hold_bare() {
        let filters = ["", "NULL", "null", "a{b", "a}b", "a(b", "a)b"]
            .map(|element| rendered(RealtimePostgresFilter::in_("tag", [element, "c"])));
        assert_eq!(
            filters,
            [
                r#"tag=in.("",c)"#,
                r#"tag=in.("NULL",c)"#,
                r#"tag=in.("null",c)"#,
                r#"tag=in.("a{b",c)"#,
                r#"tag=in.("a}b",c)"#,
                r#"tag=in.("a(b",c)"#,
                r#"tag=in.("a)b",c)"#,
            ],
            "{filters:?}"
        );
    }

    #[test]
    fn quotes_an_in_element_with_edge_whitespace_or_several_unsafe_characters() {
        let filter = rendered(RealtimePostgresFilter::in_(
            "tag",
            [" a ", r#"a,{"b"#, "plain"],
        ));
        assert_eq!(filter, r#"tag=in.(" a ","a,{\"b",plain)"#, "{filter:?}");
    }

    #[test]
    fn leaves_out_a_repeated_in_element_before_quoting_it() {
        let filter = rendered(RealtimePostgresFilter::in_("tag", ["", "", "a"]));
        assert_eq!(filter, r#"tag=in.("",a)"#, "{filter:?}");
    }

    #[test]
    fn escapes_the_quotes_and_backslashes_of_an_in_element() {
        let filter = rendered(RealtimePostgresFilter::in_(
            "tag",
            [r#"a"b"#, r"a\b", "NuLl"],
        ));
        assert_eq!(filter, r#"tag=in.("a\"b","a\\b","NuLl")"#, "{filter:?}");
    }

    #[test]
    fn leaves_a_safe_in_element_bare() {
        let filter = rendered(RealtimePostgresFilter::in_("tag", ["a b", "nul", "nulls"]));
        assert_eq!(filter, "tag=in.(a b,nul,nulls)", "{filter:?}");
    }

    #[test]
    fn renders_a_negated_condition() {
        let filter = rendered(RealtimePostgresFilter::not(RealtimePostgresFilter::eq(
            "id", 1,
        )));
        assert_eq!(filter, "id=not.eq.1", "{filter:?}");
    }

    #[test]
    fn renders_a_negated_in_condition() {
        let filter = rendered(RealtimePostgresFilter::not(RealtimePostgresFilter::in_(
            "status",
            ["draft", "archived"],
        )));
        assert_eq!(filter, "status=not.in.(draft,archived)", "{filter:?}");
    }

    #[test]
    fn quotes_the_unsafe_elements_of_a_negated_in_condition() {
        let filter = rendered(RealtimePostgresFilter::not(RealtimePostgresFilter::in_(
            "tag",
            ["NULL", "a"],
        )));
        assert_eq!(filter, r#"tag=not.in.("NULL",a)"#, "{filter:?}");
    }

    #[test]
    fn renders_the_negation_of_a_negated_condition_as_that_negated_condition() {
        let negated = RealtimePostgresFilter::not(RealtimePostgresFilter::eq("id", 1));
        let filter = rendered(RealtimePostgresFilter::not(negated));
        assert_eq!(filter, "id=not.eq.1", "{filter:?}");
    }

    #[test]
    fn renders_an_and_of_conditions_joined_by_commas() {
        let filter = rendered(RealtimePostgresFilter::and([
            RealtimePostgresFilter::gt("amount", 100),
            RealtimePostgresFilter::in_("status", ["open", "pending"]),
        ]));
        assert_eq!(
            filter, "amount=gt.100,status=in.(open,pending)",
            "{filter:?}"
        );
    }

    #[test]
    fn renders_an_and_that_holds_a_negated_condition() {
        let filter = rendered(RealtimePostgresFilter::and([
            RealtimePostgresFilter::gt("amount", 100),
            RealtimePostgresFilter::not(RealtimePostgresFilter::in_(
                "status",
                ["draft", "archived"],
            )),
            RealtimePostgresFilter::like("title", "%foo%"),
        ]));
        assert_eq!(
            filter, "amount=gt.100,status=not.in.(draft,archived),title=like.%foo%",
            "{filter:?}"
        );
    }

    #[test]
    fn renders_an_and_of_no_filter_as_nothing() {
        let filter = rendered(RealtimePostgresFilter::and([]));
        assert_eq!(filter, "", "{filter:?}");
    }

    #[test]
    fn renders_an_and_inside_an_and_as_its_conditions() {
        let filter = rendered(RealtimePostgresFilter::and([
            RealtimePostgresFilter::eq("a", 1),
            RealtimePostgresFilter::and([
                RealtimePostgresFilter::eq("b", 2),
                RealtimePostgresFilter::eq("c", 3),
            ]),
        ]));
        assert_eq!(filter, "a=eq.1,b=eq.2,c=eq.3", "{filter:?}");
    }

    #[test]
    fn renders_the_negation_of_an_and_as_that_and() {
        let filter = rendered(RealtimePostgresFilter::not(RealtimePostgresFilter::and([
            RealtimePostgresFilter::eq("a", 1),
            RealtimePostgresFilter::eq("b", 2),
        ])));
        assert_eq!(filter, "a=eq.1,b=eq.2", "{filter:?}");
    }

    #[test]
    fn compares_a_column_with_a_time_in_utc_with_milliseconds() {
        let filter = rendered(RealtimePostgresFilter::gt(
            "created_at",
            std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_737_465_985),
        ));
        assert_eq!(
            filter, "created_at=gt.2025-01-21T13:26:25.000Z",
            "{filter:?}"
        );
    }
}
